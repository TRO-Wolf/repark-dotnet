using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static bool ShouldFilterDimension(Schema schema, int[] payload, JoinCost cost, EngineOptions options)
    {
        // Key-only scans may shrink after predicates. A wide dimension
        // that already fits is cheaper to build without buffering the probe.
        if (payload.Length == 0)
            return options.CompactKeyJoin && !cost.ExactRows && cost.Rows > options.MaxStateRows &&
                cost.Rows <= 6L * options.MaxStateRows;
        return cost.ExactRows && cost.Rows > options.MaxStateRows && cost.Rows <= 2L * options.MaxStateRows &&
            payload.Length >= 3 && payload.Any(i => schema[i].DataType is StringType) &&
            payload.All(i => schema[i].DataType is Int32Type or Int64Type or Date32Type or Decimal128Type or StringType);
    }

    // A filtered join can produce a small probe even when its upper bound
    // is large. Use its keys to narrow a wide dimension before hash admission.
    // Only a complete probe can exclude rows. The hash join still verifies
    // every survivor, including duplicate keys and Bloom false positives.
    private static IEnumerable<RecordBatch> FilterDimensionBuild(Relation probe, Relation build,
        int[] probeKeys, int[] buildKeys, int[] payload, Schema output, EngineOptions options,
        JoinBuildObserver built, CancellationToken ct)
    {
        using var memory = QueryResources.Current.MemoryAccount("Dimension probe prefix");
        long budget = Math.Min(16L << 20, memory.AvailableBytes / 8);
        var prefix = new Queue<(RecordBatch Batch, long Bytes)>();
        long rows = 0;
        using var reader = probe.Read(ct).GetEnumerator();
        RecordBatch? pending = null;
        try
        {
            while (reader.MoveNext())
            {
                pending = reader.Current;
                ct.ThrowIfCancellationRequested();
                long bytes = checked(128 + new RetainedSize.BatchTracker().Add(pending));
                if (pending.Length > options.MaxStateRows - rows || bytes > budget - memory.HeldBytes ||
                    bytes > memory.AvailableBytes / 4 || !memory.TryReserve(bytes)) break;
                prefix.Enqueue((pending, bytes));
                rows += pending.Length;
                pending = null;
            }

            using var filter = pending is null && rows != 0 ? JoinRuntimeFilter.TryCreate(options, rows) : null;
            using var selection = new JoinChainFilter(buildKeys[0], 0, options.BatchSize);
            bool narrow = build.Schema[buildKeys[0]].DataType is Int32Type;
            if (filter is not null)
            {
                foreach (var (batch, _) in prefix)
                {
                    var keys = batch.Column(probeKeys[0]);
                    for (int i = 0; i < keys.Length; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if (IntegerKey(keys, i) is long key) filter.AddHash(key.GetHashCode());
                    }
                }
                if (narrow) selection.Activate<int>(value => filter.MayContainHash(((long)value).GetHashCode(), false));
                else selection.Activate<long>(value => filter.MayContainHash(value.GetHashCode(), false));
                build = selection.Apply(build);
            }

            // Never poll a partially consumed upstream join through a second
            // selection reader. Its live iterator owns the unbuffered suffix.
            var input = new Relation(probe.Schema, Replay);
            var join = narrow
                ? BufferedJoin<int>(input, build, probeKeys, buildKeys, payload, output, JoinMode.Inner, options, built)
                : BufferedJoin<long>(input, build, probeKeys, buildKeys, payload, output, JoinMode.Inner, options, built);
            foreach (var batch in join.Read(ct)) yield return batch;
        }
        finally
        {
            pending?.Dispose();
            foreach (var item in prefix) item.Batch.Dispose();
        }

        IEnumerable<RecordBatch> Replay(CancellationToken token)
        {
            while (prefix.Count > 0)
            {
                token.ThrowIfCancellationRequested();
                var (batch, bytes) = prefix.Dequeue();
                memory.Release(bytes);
                yield return batch;
            }
            if (pending is null) yield break;
            var next = pending;
            pending = null;
            yield return next;
            while (reader.MoveNext()) yield return reader.Current;
        }
    }
}
