using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // The smaller side of a grouped left join can hold the complete output
    // key set. Count each right match directly into its final group. Never
    // assume uniqueness, or rely on a footer estimate for actual admission.
    private static Relation BoundedLeftJoinCount(Relation input, LeftCountSource join, Metric[] metrics,
        Schema schema, EngineOptions options)
    {
        var ordinary = OrderedAggregate(input, [0], metrics, schema, options);
        return new Relation(schema, Read) { UniqueKey = 0, IsLeftJoinCount = true };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Left join count");
            long budget = memory.AvailableBytes / 8;
            long limit = Math.Min(options.MaxStateRows, budget / (GroupStateBytes(1) + 24));
            if (join.Left.Estimate?.Invoke(ct) is not { ExactRows: true, Source: "parquet-footer" } estimate ||
                limit == 0)
            {
                foreach (var batch in ordinary.Read(ct)) yield return batch;
                yield break;
            }

            if (estimate.Rows > limit)
            {
                // A verified consecutive key range can be reconstructed from two
                // integers. Limit the number of concurrent overflow writers.
                if (limit >= 128 && estimate.Rows <= Math.Min(int.MaxValue, 4 * limit) && budget >= 256 * 1024)
                {
                    foreach (var batch in RangeLeftJoinCount(join, metrics, schema, options, (int)limit, ct))
                        yield return batch;
                }
                else
                    foreach (var batch in ordinary.Read(ct)) yield return batch;
                yield break;
            }

            // Keep only the narrow left batches until we know every row
            // fits. A file replacement can invalidate even an exact estimate.
            using var source = join.Left.Read(ct).GetEnumerator();
            var prefix = new Queue<(RecordBatch Batch, long Bytes)>();
            RecordBatch? pending = null;
            try
            {
                long rows = 0;
                while (source.MoveNext())
                {
                    pending = source.Current;
                    ct.ThrowIfCancellationRequested();
                    rows += pending.Length;
                    long charge = checked(new RetainedSize.BatchTracker().Add(pending) + 96);
                    if (rows > limit || charge > budget - memory.HeldBytes || !memory.TryReserve(charge)) break;
                    prefix.Enqueue((pending, charge));
                    pending = null;
                }

                var states = new IntegerReductionStates(memory, options, 1, compact: true);
                if (pending is not null || !states.CanAddGroups((int)rows))
                {
                    foreach (var batch in ReplayLeftCount(join, Replay, metrics, schema, options, ct))
                        yield return batch;
                    yield break;
                }

                foreach (var batch in Replay(ct))
                {
                    using (batch)
                    {
                        var keys = batch.Column(0);
                        for (int i = 0; i < batch.Length; i++)
                        {
                            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                            long? key = IntegerKey(keys, i);
                            int slot = states.Find(key.GetValueOrDefault(), !key.HasValue);
                            // COUNT emits Rows. Its unused Sum stores the
                            // multiplicity of the left key during this probe.
                            states.Groups[slot].Sum++;
                        }
                    }
                }
                CountRightMatches(join, states, ct);
                foreach (var batch in EmitIntegerGroups(states, schema, metrics, options, ct))
                    yield return batch;
            }
            finally
            {
                pending?.Dispose();
                while (prefix.TryDequeue(out var item)) item.Batch.Dispose();
            }

            IEnumerable<RecordBatch> Replay(CancellationToken token)
            {
                while (prefix.Count > 0)
                {
                    token.ThrowIfCancellationRequested();
                    var item = prefix.Dequeue();
                    memory.Release(item.Bytes);
                    yield return item.Batch;
                }
                if (pending is null) yield break;
                var next = pending;
                pending = null;
                yield return next;
                while (source.MoveNext()) yield return source.Current;
            }
        }
    }

    private static IEnumerable<RecordBatch> ReplayLeftCount(LeftCountSource join,
        Func<CancellationToken, IEnumerable<RecordBatch>> replay, Metric[] metrics, Schema schema,
        EngineOptions options, CancellationToken ct)
    {
        var left = new Relation(join.Left.Schema, replay);
        var fallback = BoundJoin(left, join.Right, [0], [join.RightKey], JoinMode.Left, options, null);
        return OrderedAggregate(fallback, [0], metrics, schema, options).Read(ct);
    }

    private static void CountRightMatches(LeftCountSource join, IntegerReductionStates states, CancellationToken ct)
    {
        foreach (var batch in join.Right.Read(ct))
        {
            using (batch)
            {
                var keys = batch.Column(join.RightKey);
                var payload = batch.Column(1 - join.RightKey);
                bool nullable = payload.NullCount != 0;
                for (int i = 0; i < batch.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (IntegerKey(keys, i) is not long key || nullable && payload.IsNull(i) ||
                        !states.TryFind(key, out int slot)) continue;
                    ref var group = ref states.Groups[slot];
                    group.Rows = checked(group.Rows + group.Sum);
                }
            }
        }
    }
}
