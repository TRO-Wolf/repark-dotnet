using System.Buffers;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    private readonly struct IntegerJoinPair(long first, long second) : IEquatable<IntegerJoinPair>
    {
        internal readonly long First = first;
        internal readonly long Second = second;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals(IntegerJoinPair other) => First == other.First && Second == other.Second;

        public static bool operator ==(IntegerJoinPair left, IntegerJoinPair right) => left.Equals(right);
        public static bool operator !=(IntegerJoinPair left, IntegerJoinPair right) => !left.Equals(right);

        public override bool Equals(object? obj) => obj is IntegerJoinPair other && Equals(other);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public override int GetHashCode()
        {
            ulong h = unchecked((ulong)First * 0x9E3779B97F4A7C15UL) ^ unchecked((ulong)Second * 0xBF58476D1CE4E5B9UL);
            h ^= h >> 33;
            return (int)h;
        }
    }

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

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryRead(int row, out IntegerJoinPair key)
        {
            if (nullable && (first.IsNull(row) || second.IsNull(row))) { key = default; return false; }
            key = new(first32 is { } a ? a.Values[row] : first64!.Values[row],
                second32 is { } b ? b.Values[row] : second64!.Values[row]);
            return true;
        }
    }

    // Pooled direct range-bucketed probe for ordered distinct (first, second)
    // integer pairs where DistinctJoinPage already proved monotonic non-decreasing
    // first keys, <= 8 distinct second keys per first group, and zero nulls.
    private static DirectOrderedPairJoinProbe? TryCreateDirectOrderedPairProbe(List<RecordBatch> batches,
        int[] buildKeys, PooledPages<BuildRowEntry> buildEntries, long minFirst, long maxFirst, int orderedRows,
        EngineOptions options, CancellationToken ct)
    {
        if (!options.BatchJoinProbe || orderedRows <= 0) return null;
        ulong range = unchecked((ulong)maxFirst - (ulong)minFirst);
        if (range >= 2_000_000 || range >= 4UL * (ulong)orderedRows) return null;
        int denseLen = (int)range + 1;
        long bytes = 256L + (long)denseLen * (sizeof(int) + 1L) + (long)orderedRows * sizeof(long);
        var memory = QueryResources.Current.MemoryAccount("Integer pair join probe");
        if (bytes > memory.AvailableBytes / 16 || !memory.TryReserve(bytes))
        {
            memory.Dispose();
            return null;
        }
        int[]? groupStart = null;
        byte[]? groupLen = null;
        long[]? secondKeys = null;
        try
        {
            groupStart = ArrayPool<int>.Shared.Rent(denseLen);
            groupLen = ArrayPool<byte>.Shared.Rent(denseLen);
            secondKeys = ArrayPool<long>.Shared.Rent(orderedRows);
            groupLen.AsSpan(0, denseLen).Clear();
            int indexed = 0;
            for (int b = 0; b < batches.Count && indexed < orderedRows; b++)
            {
                var page = batches[b];
                var firstCol = page.Column(buildKeys[0]);
                var secondCol = page.Column(buildKeys[1]);
                var f32 = firstCol as Int32Array;
                var f64 = firstCol as Int64Array;
                var s32 = secondCol as Int32Array;
                var s64 = secondCol as Int64Array;
                int limit = Math.Min(page.Length, orderedRows - indexed);
                if (f32 is not null && s32 is not null)
                {
                    var fv = f32.Values;
                    var sv = s32.Values;
                    for (int row = 0; row < limit; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        int id = buildEntries.Append(new BuildRowEntry(b, row, -1));
                        secondKeys[id] = sv[row];
                        int slot = (int)((long)fv[row] - minFirst);
                        if (groupLen[slot] == 0) groupStart[slot] = id;
                        groupLen[slot]++;
                        indexed++;
                    }
                }
                else
                {
                    for (int row = 0; row < limit; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        int id = buildEntries.Append(new BuildRowEntry(b, row, -1));
                        long firstVal = f32 is not null ? f32.Values[row] : f64!.Values[row];
                        long secondVal = s32 is not null ? s32.Values[row] : s64!.Values[row];
                        secondKeys[id] = secondVal;
                        int slot = (int)(firstVal - minFirst);
                        if (groupLen[slot] == 0) groupStart[slot] = id;
                        groupLen[slot]++;
                        indexed++;
                    }
                }
            }
            return new DirectOrderedPairJoinProbe(groupStart, groupLen, secondKeys, denseLen, minFirst, memory);
        }
        catch
        {
            if (groupStart is not null) ArrayPool<int>.Shared.Return(groupStart, clearArray: false);
            if (groupLen is not null) ArrayPool<byte>.Shared.Return(groupLen, clearArray: false);
            if (secondKeys is not null) ArrayPool<long>.Shared.Return(secondKeys, clearArray: false);
            memory.Dispose();
            throw;
        }
    }

    private sealed class DirectOrderedPairJoinProbe : JoinBatchProbe<int>
    {
        private int[]? groupStart;
        private byte[]? groupLen;
        private long[]? secondKeys;
        private readonly int denseLength;
        private readonly long minFirst;
        private readonly ResourceAccount memory;
        private readonly int[] matches = new int[256];
        private readonly bool[] found = new bool[256];
        private int first, end;
        private bool allMisses;
        private int[]? boundProbeKeys;

        internal DirectOrderedPairJoinProbe(int[] groupStart, byte[] groupLen, long[] secondKeys,
            int denseLength, long minFirst, ResourceAccount memory)
        {
            this.groupStart = groupStart;
            this.groupLen = groupLen;
            this.secondKeys = secondKeys;
            this.denseLength = denseLength;
            this.minFirst = minFirst;
            this.memory = memory;
        }

        internal void BindProbeKeys(int[] probeKeys) => boundProbeKeys = probeKeys;

        internal override int End => end;
        internal override bool AllMisses => allMisses;

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int ProbeDirect(RecordBatch batch, int[] probeKeys, int start, int maxOutput,
            List<int> probeRows, List<int> buildMatchIds, ref bool contiguous, ResourceAccount matchMemory, CancellationToken ct)
        {
            var starts = groupStart!;
            var lens = groupLen!;
            var seconds = secondKeys!;
            long min = minFirst;
            ulong dlen = (ulong)denseLength;
            int total = batch.Length;

            var firstCol = batch.Column(probeKeys[0]);
            var secondCol = batch.Column(probeKeys[1]);
            bool nullable = firstCol.NullCount != 0 || secondCol.NullCount != 0;
            int i = start;

            if (firstCol is Int32Array f32 && secondCol is Int32Array s32 && !nullable)
            {
                var fv = f32.Values;
                var sv = s32.Values;
                for (; i < total; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    ulong slot = unchecked((ulong)(long)fv[i] - (ulong)min);
                    if (slot >= dlen) continue;
                    int gl = lens[(int)slot];
                    if (gl == 0) continue;
                    int gs = starts[(int)slot];
                    long target = sv[i];
                    for (int k = 0; k < gl; k++)
                    {
                        if (seconds[gs + k] == target)
                        {
                            if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                            if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != i) contiguous = false;
                            probeRows.Add(i);
                            buildMatchIds.Add(gs + k);
                            if (probeRows.Count == maxOutput)
                            {
                                QueryResources.Current.RecordBatchJoinProbe(i + 1 - start);
                                return i + 1;
                            }
                            break;
                        }
                    }
                }
                QueryResources.Current.RecordBatchJoinProbe(total - start);
                return total;
            }

            var f32Gen = firstCol as Int32Array;
            var f64Gen = firstCol as Int64Array;
            var s32Gen = secondCol as Int32Array;
            var s64Gen = secondCol as Int64Array;
            for (; i < total; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (nullable && (firstCol.IsNull(i) || secondCol.IsNull(i))) continue;
                long fVal = f32Gen is not null ? f32Gen.Values[i] : f64Gen!.Values[i];
                ulong slot = unchecked((ulong)fVal - (ulong)min);
                if (slot >= dlen) continue;
                int gl = lens[(int)slot];
                if (gl == 0) continue;
                int gs = starts[(int)slot];
                long target = s32Gen is not null ? s32Gen.Values[i] : s64Gen!.Values[i];
                for (int k = 0; k < gl; k++)
                {
                    if (seconds[gs + k] == target)
                    {
                        if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                        if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != i) contiguous = false;
                        probeRows.Add(i);
                        buildMatchIds.Add(gs + k);
                        if (probeRows.Count == maxOutput)
                        {
                            QueryResources.Current.RecordBatchJoinProbe(i + 1 - start);
                            return i + 1;
                        }
                        break;
                    }
                }
            }
            QueryResources.Current.RecordBatchJoinProbe(total - start);
            return total;
        }

        internal override void Read(RecordBatch batch, int column, int first)
        {
            this.first = first;
            int count = Math.Min(matches.Length, batch.Length - first);
            end = first + count;
            allMisses = true;
            var starts = groupStart!;
            var lens = groupLen!;
            var seconds = secondKeys!;
            long min = minFirst;
            ulong dlen = (ulong)denseLength;
            var reader = new IntegerJoinPairColumns(batch, boundProbeKeys!);
            for (int i = 0; i < count; i++)
            {
                bool hit = false;
                if (reader.TryRead(first + i, out var key))
                {
                    ulong slot = unchecked((ulong)key.First - (ulong)min);
                    if (slot < dlen)
                    {
                        int gl = lens[(int)slot];
                        int gs = starts[(int)slot];
                        for (int k = 0; k < gl; k++)
                        {
                            if (seconds[gs + k] == key.Second)
                            {
                                matches[i] = gs + k;
                                hit = true;
                                break;
                            }
                        }
                    }
                }
                found[i] = hit;
                if (hit) allMisses = false;
                else matches[i] = 0;
            }
            QueryResources.Current.RecordBatchJoinProbe(count);
        }

        internal override bool TryGetValue(int row, out int match)
        {
            if (allMisses) { match = 0; return false; }
            int slot = row - first;
            match = matches[slot];
            return found[slot];
        }

        public override void Dispose()
        {
            if (groupStart is { } gs) { groupStart = null; ArrayPool<int>.Shared.Return(gs, clearArray: false); }
            if (groupLen is { } gl) { groupLen = null; ArrayPool<byte>.Shared.Return(gl, clearArray: false); }
            if (secondKeys is { } sk) { secondKeys = null; ArrayPool<long>.Shared.Return(sk, clearArray: false); }
            memory.Dispose();
        }
    }

    private static JoinBatchProbe<TMatch>? CreatePairJoinBatchProbe<TMatch>(Dictionary<IntegerJoinPair, TMatch> lookup,
        int[] keys, CancellationToken token)
    {
        const int blockSize = 256;
        var memory = QueryResources.Current.MemoryAccount("Integer pair join probe");
        long bytes = 256L + blockSize * (Unsafe.SizeOf<TMatch>() + 1L);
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
            var firstCol = batch.Column(keys[0]);
            var secondCol = batch.Column(keys[1]);
            if (firstCol is Int32Array f32 && secondCol is Int32Array s32 &&
                firstCol.NullCount == 0 && secondCol.NullCount == 0)
            {
                var fv = f32.Values.Slice(first, count);
                var sv = s32.Values.Slice(first, count);
                for (int i = 0; i < count; i++)
                {
                    bool hit = lookup.TryGetValue(new IntegerJoinPair(fv[i], sv[i]), out matches[i]!);
                    found[i] = hit;
                    if (hit) allMisses = false;
                    else matches[i] = default!;
                }
            }
            else
            {
                var reader = new IntegerJoinPairColumns(batch, keys);
                for (int i = 0; i < count; i++)
                {
                    found[i] = reader.TryRead(first + i, out var key) && lookup.TryGetValue(key, out matches[i]!);
                    if (found[i]) allMisses = false;
                    else matches[i] = default!;
                }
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
