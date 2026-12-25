using System.Buffers;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    // A payload-free inner build with a proven unique key has the same
    // probe semantics as a semi join. Charge the selected rows and frames
    // for all three modes, even if the key set never spilled.
    private static IEnumerable<RecordBatch> ProbeCompactKeys(Relation left, int key, CompactJoinKeySet keys,
        JoinMode mode, EngineOptions options, CancellationToken ct)
    {
        bool keepMatches = mode != JoinMode.Anti;
        if (keepMatches && keys.Count == 0) yield break;
        using var output = new JoinProbeOutput(left.Schema, [], options, ct);
        foreach (var batch in left.Read(ct))
        {
            using var owner = new BatchOwner(batch);
            var matched = ArrayPool<int>.Shared.Rent(batch.Length);
            try
            {
                int count = keys.ProbeMatches(batch.Column(key), keepMatches, matched, ct);
                for (int i = 0; i < count; i++)
                    if (output.Append(owner, matched[i], null) is { } ready) yield return ready;
            }
            finally { ArrayPool<int>.Shared.Return(matched); }
            QueryResources.Current.RecordCompactKeyProbe(batch.Length);
            if (output.Drain(owner) is { } last) yield return last;
        }
    }

    private static long? IntegerKey(IArrowArray array, int index) =>
        array is Int64Array longs ? longs.GetValue(index) : ((Int32Array)array).GetValue(index);

    private sealed partial class JoinPartitions
    {
        // Stage consumes this iterator once. If the set fills, seed the normal
        // Arrow partitions with the retained keys, then resume at the first
        // rejected key in the current batch. Never reopen a mutable source.
        internal void StageCompactKeys(Relation right, CompactJoinKeySet keys, CancellationToken ct)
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
