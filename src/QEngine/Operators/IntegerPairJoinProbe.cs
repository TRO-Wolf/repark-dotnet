using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    private readonly record struct IntegerJoinPair(long First, long Second);

    // Cache Arrow types once per batch. Values and validity retain their own
    // slice offsets, and either null component excludes the complete key.
    private readonly struct IntegerJoinPairColumns
    {
        private readonly Int32Array? first32, second32;
        private readonly Int64Array? first64, second64;
        private readonly IArrowArray first, second;
        private readonly bool nullable;

        internal IntegerJoinPairColumns(RecordBatch batch, int[] keys)
        {
            first = batch.Column(keys[0]);
            second = batch.Column(keys[1]);
            first32 = first as Int32Array;
            second32 = second as Int32Array;
            first64 = first as Int64Array;
            second64 = second as Int64Array;
            nullable = first.NullCount != 0 || second.NullCount != 0;
        }

        internal bool TryRead(int row, out IntegerJoinPair key)
        {
            if (nullable && (first.IsNull(row) || second.IsNull(row))) { key = default; return false; }
            key = new(first32 is { } a ? a.Values[row] : first64!.Values[row],
                second32 is { } b ? b.Values[row] : second64!.Values[row]);
            return true;
        }
    }

    private static JoinBatchProbe<TMatch>? CreatePairJoinBatchProbe<TMatch>(Dictionary<IntegerJoinPair, TMatch> lookup,
        int[] keys, CancellationToken token)
    {
        const int blockSize = 256;
        var memory = QueryResources.Current.MemoryAccount("Integer pair join probe");
        long bytes = 256L + blockSize * (System.Runtime.CompilerServices.Unsafe.SizeOf<TMatch>() + 1L);
        if (bytes > memory.AvailableBytes / 16 || !memory.TryReserve(bytes)) { memory.Dispose(); return null; }
        try { return new IntegerPairJoinBatchProbe<TMatch>(lookup, keys, memory, blockSize, token); }
        catch { memory.Dispose(); throw; }
    }

    private sealed class IntegerPairJoinBatchProbe<TMatch>(Dictionary<IntegerJoinPair, TMatch> lookup,
        int[] keys, ResourceAccount memory, int blockSize, CancellationToken token) : JoinBatchProbe<TMatch>
    {
        private readonly TMatch[] matches = new TMatch[blockSize];
        private readonly bool[] found = new bool[blockSize];
        private int first, end;
        private bool allMisses;
        internal override int End => end;
        internal override bool AllMisses => allMisses;

        internal override void Read(RecordBatch batch, int column, int first)
        {
            token.ThrowIfCancellationRequested();
            this.first = first;
            int count = Math.Min(blockSize, batch.Length - first);
            end = first + count;
            allMisses = true;
            var reader = new IntegerJoinPairColumns(batch, keys);
            for (int i = 0; i < count; i++)
            {
                found[i] = reader.TryRead(first + i, out var key) && lookup.TryGetValue(key, out matches[i]!);
                if (found[i]) allMisses = false;
                else matches[i] = default!;
            }
            QueryResources.Current.RecordBatchJoinProbe(count);
        }

        internal override bool TryGetValue(int row, out TMatch match)
        {
            int slot = row - first;
            match = matches[slot];
            return found[slot];
        }

        public override void Dispose() => memory.Dispose();
    }
}
