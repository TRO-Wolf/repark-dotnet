using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    // With a single proven-unique key and no right payload, an inner join
    // is an exact membership test. Keep the left schema and column order.
    private static IEnumerable<RecordBatch> ProbeUniqueKeys(Relation left, int key, CompactJoinKeySet keys,
        CancellationToken ct)
    {
        if (keys.Count == 0) yield break;
        foreach (var batch in left.Read(ct))
        {
            using var owner = new BatchOwner(batch);
            ct.ThrowIfCancellationRequested();
            if (QueryEngine.SelectRows(owner, Select, ct) is { } selected) yield return selected;
        }

        int Select(RecordBatch batch, int[] positions, CancellationToken token)
        {
            var column = batch.Column(key);
            int count = 0;
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (IntegerKey(column, i) is long value && keys.Contains(value)) positions[count++] = i;
            }
            QueryResources.Current.RecordCompactKeyProbe(batch.Length);
            return count;
        }
    }

    private static long? IntegerKey(IArrowArray array, int index) =>
        array is Int64Array longs ? longs.GetValue(index) : ((Int32Array)array).GetValue(index);

    private sealed partial class JoinPartitions
    {
        // Stage consumes this iterator once. If the set fills, seed the normal
        // Arrow partitions with the retained keys, then resume at the first
        // rejected key in the current batch. Never reopen a mutable source.
        internal void StageUniqueKeys(Relation right, CompactJoinKeySet keys, CancellationToken ct)
        {
            Stage(new Relation(schema, Overflow), [0], keepNulls: false, ct);

            IEnumerable<RecordBatch> Overflow(CancellationToken token)
            {
                foreach (var batch in right.Read(token))
                {
                    if (Spilled)
                    {
                        yield return batch;
                        continue;
                    }
                    using var owner = new BatchOwner(batch);
                    var column = batch.Column(0);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        if (IntegerKey(column, i) is not long value || keys.TryAdd(value, token)) continue;

                        Spilled = true;
                        filterAttempted = true;
                        if (createFilter) Filter = JoinRuntimeFilter.TryCreate(options, keys.Count);
                        foreach (var page in KeyPages(keys, token)) yield return page;
                        keys.Dispose();
                        yield return owner.Slice(i, batch.Length - i);
                        break;
                    }
                }
            }
        }

        private IEnumerable<RecordBatch> KeyPages(CompactJoinKeySet keys, CancellationToken token)
        {
            if (keys.Count == 0) yield break;
            bool wide = schema[0].DataType is Int64Type;
            int width = wide ? sizeof(long) : sizeof(int);
            int capacity = (int)Math.Min(Math.Min(options.BatchSize, keys.Count),
                Math.Clamp(memory.AvailableBytes / 32 / width, 1, 8192));
            long bytes = 128L + capacity * width;
            memory.Reserve(bytes);
            try
            {
                using var source = keys.Keys(token).GetEnumerator();
                for (int offset = 0; offset < keys.Count;)
                {
                    int count = Math.Min(capacity, keys.Count - offset);
                    var data = new byte[count * width];
                    for (int i = 0; i < count; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        if (!source.MoveNext()) throw new InvalidOperationException("Incomplete compact key set.");
                        if (wide) MemoryMarshal.Cast<byte, long>(data.AsSpan())[i] = source.Current;
                        else MemoryMarshal.Cast<byte, int>(data.AsSpan())[i] = checked((int)source.Current);
                    }
                    IArrowArray column = wide
                        ? new Int64Array(new ArrowBuffer(data), ArrowBuffer.Empty, count, 0, 0)
                        : new Int32Array(new ArrowBuffer(data), ArrowBuffer.Empty, count, 0, 0);
                    yield return new RecordBatch(schema, [column], count);
                    offset += count;
                }
            }
            finally { memory.Release(bytes); }
        }
    }
}
