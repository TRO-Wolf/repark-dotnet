using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // A left join always builds on the right. Keep an owned Arrow prefix only
    // while even a distinct key per input row fits the staging allowance. A
    // miss hands that prefix and the live iterator to ordinary partitioning.
    private static Relation BufferedLeftJoin<TKey>(Relation left, Relation right, int[] leftKeys,
        int[] rightKeys, int[] rightColumns, Schema schema, EngineOptions options)
        where TKey : struct, IEquatable<TKey>
    {
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Left join build prefix");
            var prefix = new LinkedList<(RecordBatch Batch, long Charge)>();
            IEnumerator<RecordBatch>? source = right.Read(ct).GetEnumerator();
            RecordBatch? pending = null;
            long rows = 0;
            try
            {
                while (source.MoveNext())
                {
                    pending = source.Current;
                    ct.ThrowIfCancellationRequested();
                    if (pending.Length == 0)
                    {
                        pending.Dispose();
                        pending = null;
                        continue;
                    }
                    if (pending.Length > options.MaxStateRows - rows) break;
                    // Count a shared owner again per batch so its reservation
                    // can move to the next operator independently on replay.
                    long charge = checked(new RetainedSize.BatchTracker().Add(pending) + 96);
                    // A narrow projection can keep a much wider parent alive.
                    // Do not pin more bytes than ordinary staging would own.
                    var key = pending.Column(rightKeys[0]);
                    long minimumRow = RetainedSize.ReferenceArray(2) + 2L * RetainedSize.BoxedPrimitiveBytes + 96;
                    if (charge > minimumRow * (pending.Length - key.NullCount)) break;
                    long budget = (memory.AvailableBytes + memory.HeldBytes) / 5;
                    if (32L * options.BatchSize + 48 > budget) break;
                    long index = checked((rows + pending.Length) * (JoinPlanner.KeyBytes + JoinPlanner.RowBytes));
                    if (index > budget - memory.HeldBytes - charge || !memory.TryReserve(charge)) break;
                    prefix.AddLast((pending, charge));
                    rows += pending.Length;
                    pending = null;
                }
                var input = new Relation(right.Schema, Replay);
                if (pending is null && rows != 0)
                {
                    resources.RecordBufferedLeftJoin(rows);
                    var resident = HashJoin<TKey>(left, input, leftKeys, rightKeys, rightColumns,
                        schema, JoinMode.Left, options, null, static _ => 0);
                    foreach (var output in resident.Read(ct)) yield return output;
                }
                else
                {
                    foreach (var output in PartitionedJoin(left, input, leftKeys, rightKeys,
                        rightColumns, schema, JoinMode.Left, options, ct)) yield return output;
                }
            }
            finally
            {
                try { CloseSource(); }
                finally
                {
                    pending?.Dispose();
                    foreach (var entry in prefix) entry.Batch.Dispose();
                }
            }

            void CloseSource()
            {
                var reader = source;
                source = null;
                reader?.Dispose();
            }

            IEnumerable<RecordBatch> Replay(CancellationToken token)
            {
                while (prefix.First is { } node)
                {
                    token.ThrowIfCancellationRequested();
                    var (batch, charge) = node.Value;
                    prefix.RemoveFirst();
                    memory.Release(charge);
                    yield return batch;
                }
                if (pending is { } next)
                {
                    token.ThrowIfCancellationRequested();
                    pending = null;
                    yield return next;
                    while (source!.MoveNext()) yield return source.Current;
                }
                CloseSource();
            }
        }
    }

    // Keep the spill path's output reservations. A narrow build says
    // nothing about the size of a selected row from the left input.
    private static IEnumerable<RecordBatch> ProbeBufferedLeft<TKey>(Relation left, int[] keys,
        Dictionary<TKey, MatchBucket> lookup, int[] rightColumns, Schema schema, EngineOptions options,
        CancellationToken ct) where TKey : struct, IEquatable<TKey>
    {
        using var output = new JoinProbeOutput(schema, rightColumns, options, ct, arrowMatches: true);
        foreach (var batch in left.Read(ct))
        {
            using var owner = new BatchOwner(batch);
            var reader = new JoinKeyBatch<TKey>(batch, keys, null);
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (!reader.TryRead(i, out var key) || !lookup.TryGetValue(key, out var matches))
                {
                    if (output.AppendReference(owner, i, null) is { } miss) yield return miss;
                    continue;
                }
                if (output.AppendReference(owner, i, matches.First) is { } first) yield return first;
                if (matches.More is { } more)
                    foreach (var match in more)
                        if (output.AppendReference(owner, i, match) is { } next) yield return next;
            }
            if (output.Drain(owner) is { } last) yield return last;
        }
    }
}
