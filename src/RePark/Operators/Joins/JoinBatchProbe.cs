using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // Resolve a small block before emitting matches. Payloads and duplicate
    // lists stay with the original index; this buffer owns only match handles.
    private abstract class JoinBatchProbe<TMatch> : IDisposable
    {
        internal virtual bool CanRead(RecordBatch batch) => true;
        internal abstract void Read(RecordBatch batch, int column, int first);
        internal abstract bool TryGetValue(int row, out TMatch match);
        internal abstract int End { get; }
        internal abstract bool AllMisses { get; }
        internal virtual bool TryGetNextValue(ref int row, out TMatch match) => TryGetValue(row, out match);
        public abstract void Dispose();
    }

    private static JoinBatchProbe<TMatch>? CreateBatchJoinProbe<TKey, TMatch>(Dictionary<TKey, TMatch> lookup,
        EngineOptions options, CancellationToken ct, bool requireAccelerated = false) where TKey : struct, IEquatable<TKey>
    {
        if (!options.BatchJoinProbe || (typeof(TKey) != typeof(int) && typeof(TKey) != typeof(long))) return null;
        var memory = QueryResources.Current.MemoryAccount("Join batch probe");
        const int blockSize = 256;
        long bytes = 256L + blockSize * (Unsafe.SizeOf<TMatch>() + 1L);
        // Optional acceleration must leave headroom for output and disk frames.
        if (bytes > memory.AvailableBytes / 16 || !memory.TryReserve(bytes))
        {
            memory.Dispose();
            return null;
        }
        try
        {
            var probe = new PrimitiveJoinBatchProbe<TKey, TMatch>(lookup, memory, blockSize, ct,
                options.VectorizedJoinProbe, options.SparseJoinProbe);
            // Spill frames are deliberately small; retain their serial typed
            // buffer rather than replacing it with an ineligible parallel probe.
            if (requireAccelerated && !probe.HasDirectIndex && options.ParallelJoinProbe && options.ExecutionParallelism > 1 &&
                options.BatchSize >= MinimumParallelJoinRows && lookup.Count >= MinimumParallelJoinKeys)
            {
                probe.Dispose();
                return new ParallelHashJoinBatchProbe<TKey, TMatch>(lookup, options.ExecutionParallelism, ct);
            }
            // Resident indexes already have unboxed keys. Buffering a sparse
            // dictionary serially adds work without removing its hash lookup.
            if (requireAccelerated && !probe.HasDirectIndex) { probe.Dispose(); return null; }
            probe.InitializeBuffers(blockSize);
            return probe;
        }
        catch { memory.Dispose(); throw; }
    }

    private static DirectIntJoinProbe<TKey>? TryCreateDirectOrderedIntProbe<TKey>(List<RecordBatch> batches,
        int[] buildKeys, PooledPages<BuildRowEntry> buildEntries, long minKey, long maxKey, int orderedRows,
        EngineOptions options, CancellationToken ct) where TKey : struct, IEquatable<TKey>
    {
        if (!options.BatchJoinProbe || orderedRows <= 0 ||
            (typeof(TKey) != typeof(int) && typeof(TKey) != typeof(long)))
            return null;
        ulong range = unchecked((ulong)maxKey - (ulong)minKey);
        if (range >= 2_000_000 || range >= 4UL * (ulong)orderedRows) return null;
        const int blockSize = 256;
        int denseLen = (int)range + 1;
        long bytes = 256L + blockSize * (sizeof(int) + 1L) + 128L + (long)denseLen * sizeof(int);
        var memory = QueryResources.Current.MemoryAccount("Join batch probe");
        if (bytes > memory.AvailableBytes / 16 || !memory.TryReserve(bytes))
        {
            memory.Dispose();
            return null;
        }
        int[]? dense = null;
        try
        {
            dense = ArrayPool<int>.Shared.Rent(denseLen);
            dense.AsSpan(0, denseLen).Clear();
            int indexed = 0;
            for (int b = 0; b < batches.Count && indexed < orderedRows; b++)
            {
                var page = batches[b];
                var array = (PrimitiveArray<TKey>)page.Column(buildKeys[0]);
                var values = array.Values;
                int limit = Math.Min(page.Length, orderedRows - indexed);
                for (int row = 0; row < limit; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int id = buildEntries.Append(new BuildRowEntry(b, row, -1));
                    long keyVal = typeof(TKey) == typeof(int)
                        ? Unsafe.As<TKey, int>(ref Unsafe.AsRef(in values[row]))
                        : Unsafe.As<TKey, long>(ref Unsafe.AsRef(in values[row]));
                    dense[(int)(keyVal - minKey)] = id + 1;
                    indexed++;
                }
            }
            return new DirectIntJoinProbe<TKey>(dense, denseLen, minKey, orderedRows, memory, blockSize,
                options.VectorizedJoinProbe);
        }
        catch
        {
            if (dense is not null) ArrayPool<int>.Shared.Return(dense, clearArray: false);
            memory.Dispose();
            throw;
        }
    }

    private static KeyBitsetFilter<TKey>? TryCreateKeyBitsetFilter<TKey>(Dictionary<TKey, int> lookup,
        EngineOptions options, CancellationToken ct) where TKey : struct, IEquatable<TKey>
    {
        if (!options.BatchJoinProbe || lookup.Count < 64 ||
            (typeof(TKey) != typeof(int) && typeof(TKey) != typeof(long)))
            return null;
        long min = long.MaxValue, max = long.MinValue;
        int checkedKeys = 0;
        foreach (var key in lookup.Keys)
        {
            if ((checkedKeys++ & 1023) == 0) ct.ThrowIfCancellationRequested();
            long val = typeof(TKey) == typeof(int)
                ? Unsafe.As<TKey, int>(ref Unsafe.AsRef(in key))
                : Unsafe.As<TKey, long>(ref Unsafe.AsRef(in key));
            if (val < min) min = val;
            if (val > max) max = val;
            if (unchecked((ulong)max - (ulong)min) >= 4_000_000UL) return null;
        }
        ulong range = unchecked((ulong)max - (ulong)min);
        if (range >= 4_000_000UL) return null;
        int wordCount = (int)(range >> 6) + 1;
        long bytes = 128L + (long)wordCount * sizeof(ulong);
        var memory = QueryResources.Current.MemoryAccount("Join bitset filter");
        if (bytes > memory.AvailableBytes / 16 || !memory.TryReserve(bytes))
        {
            memory.Dispose();
            return null;
        }
        ulong[]? words = null;
        try
        {
            words = ArrayPool<ulong>.Shared.Rent(wordCount);
            words.AsSpan(0, wordCount).Clear();
            int i = 0;
            foreach (var key in lookup.Keys)
            {
                if ((i++ & 1023) == 0) ct.ThrowIfCancellationRequested();
                long val = typeof(TKey) == typeof(int)
                    ? Unsafe.As<TKey, int>(ref Unsafe.AsRef(in key))
                    : Unsafe.As<TKey, long>(ref Unsafe.AsRef(in key));
                ulong slot = unchecked((ulong)val - (ulong)min);
                words[(int)(slot >> 6)] |= 1UL << (int)slot;
            }
            return new KeyBitsetFilter<TKey>(words, min, range + 1UL, memory);
        }
        catch
        {
            if (words is not null) ArrayPool<ulong>.Shared.Return(words, clearArray: false);
            memory.Dispose();
            throw;
        }
    }

    // Only borrow immutable membership. Upstream pulls can be interleaved
    // with probing, so the active block and its match handles must stay intact.
    private static JoinChainFilter? ActivateChainFilter<TKey, TMatch>(JoinChainFilter? filter,
        Dictionary<TKey, TMatch>? lookup, JoinBatchProbe<TMatch>? probe, KeyBitsetFilter<TKey>? bitset = null)
        where TKey : struct, IEquatable<TKey>
    {
        if (filter is null) return null;
        // The bitset is immutable and lives until probe enumeration
        // (including cancellation of all Parquet jobs) has finished.
        if (filter.PayloadLimit is long maximum && bitset is not null && lookup is { Count: > 0 } &&
            lookup.Count <= maximum)
            filter.ActivatePayload<TKey>(bitset.SelectMatches);
        if (filter.PayloadOnly) return filter;
        // Scan survivors still need the exact join. Only borrow cheap
        // membership from a complete, substantially reduced build.
        if (filter.SelectionKeyLimit is long limit)
        {
            if (lookup is null || lookup.Count > limit) return null;
            if (bitset is not null) return filter.ActivateSelection(bitset.SelectRows);
            return probe is PrimitiveJoinBatchProbe<TKey, TMatch> { HasSparseIndex: true } indexed
                ? filter.ActivateSelection(indexed.SelectSparseRows) : null;
        }
        if (probe is DirectIntJoinProbe<TKey> directInt)
            return filter.ActivateDirect<TKey>(directInt.SelectMatches,
                directInt.HasContiguousRange ? directInt.ContainsAll : null);
        if (probe is PrimitiveJoinBatchProbe<TKey, TMatch> { HasDirectIndex: true } direct)
        {
            if (filter.CanNarrowBuild && direct.HasSparseIndex)
                filter.ActivateSelection(direct.NarrowSparseRows);
            return filter.ActivateDirect<TKey>(direct.SelectMatches, direct.HasContiguousRange ? direct.ContainsAll : null);
        }
        if (bitset is not null)
            return filter.ActivateDirect<TKey>(bitset.SelectMatches);
        return filter.Activate<TKey>(lookup!.ContainsKey);
    }

    // Exact 1-bit presence filter for wide-but-bounded sparse integer domains
    // (e.g. filtered TPC-H o_orderkey in [1..600k]), fitting in L2 cache so
    // non-matching probe rows skip hash lookups completely.
    private sealed class KeyBitsetFilter<TKey>(ulong[] words, long minimum, ulong length, ResourceAccount memory) : IDisposable
        where TKey : struct, IEquatable<TKey>
    {
        private ulong[]? buffer = words;
        internal ulong[] Words => buffer!;
        internal long Minimum => minimum;
        internal ulong Length => length;

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int ProbeDirect(PrimitiveArray<TKey> col, Dictionary<TKey, int> lookup, int start, int maxOutput,
            List<int> probeRows, List<int> buildMatchIds, ref bool contiguous, ResourceAccount matchMemory, CancellationToken ct)
        {
            var vals = col.Values;
            bool colNull = col.NullCount != 0;
            ulong[] bits = buffer!;
            long min = minimum;
            ulong blen = length;
            bool hasPrev = false;
            long prevVal = 0;
            int prevMatch = -1;
            int total = col.Length;
            if (!colNull)
            {
                for (int i = start; i < total; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    TKey key = vals[i];
                    long v = typeof(TKey) == typeof(int)
                        ? Unsafe.As<TKey, int>(ref key) : Unsafe.As<TKey, long>(ref key);
                    int matchId;
                    if (hasPrev && v == prevVal)
                    {
                        matchId = prevMatch;
                        if (matchId < 0) continue;
                    }
                    else
                    {
                        hasPrev = true;
                        prevVal = v;
                        ulong slot = unchecked((ulong)v - (ulong)min);
                        if (slot >= blen || (bits[(int)(slot >> 6)] & (1UL << (int)slot)) == 0 ||
                            !lookup.TryGetValue(key, out matchId))
                        {
                            prevMatch = -1;
                            continue;
                        }
                        prevMatch = matchId;
                    }
                    if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                    if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != i) contiguous = false;
                    probeRows.Add(i);
                    buildMatchIds.Add(matchId);
                    if (probeRows.Count == maxOutput) return i + 1;
                }
            }
            else
            {
                for (int i = start; i < total; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (!col.IsValid(i)) continue;
                    TKey key = vals[i];
                    long v = typeof(TKey) == typeof(int)
                        ? Unsafe.As<TKey, int>(ref key) : Unsafe.As<TKey, long>(ref key);
                    int matchId;
                    if (hasPrev && v == prevVal)
                    {
                        matchId = prevMatch;
                        if (matchId < 0) continue;
                    }
                    else
                    {
                        hasPrev = true;
                        prevVal = v;
                        ulong slot = unchecked((ulong)v - (ulong)min);
                        if (slot >= blen || (bits[(int)(slot >> 6)] & (1UL << (int)slot)) == 0 ||
                            !lookup.TryGetValue(key, out matchId))
                        {
                            prevMatch = -1;
                            continue;
                        }
                        prevMatch = matchId;
                    }
                    if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                    if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != i) contiguous = false;
                    probeRows.Add(i);
                    buildMatchIds.Add(matchId);
                    if (probeRows.Count == maxOutput) return i + 1;
                }
            }
            return total;
        }

        // Skip misses in a tight typed loop. Only matching positions need
        // to resume the join iterator for lookup, duplicate expansion and output.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int NextCandidate(PrimitiveArray<TKey> keys, int start, CancellationToken ct)
        {
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            for (int i = start; i < values.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if ((!nullable || keys.IsValid(i)) && Contains(values[i])) return i;
            }
            return values.Length;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool Contains(TKey key)
        {
            long val = typeof(TKey) == typeof(int)
                ? Unsafe.As<TKey, int>(ref key) : Unsafe.As<TKey, long>(ref key);
            ulong slot = unchecked((ulong)val - (ulong)minimum);
            return slot < length && (buffer![(int)(slot >> 6)] & (1UL << (int)slot)) != 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int SelectRows(IArrowArray array, int[] rows, int count, CancellationToken ct)
        {
            var keys = (PrimitiveArray<TKey>)array;
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            int kept = 0;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                int row = rows[i];
                if ((!nullable || keys.IsValid(row)) && Contains(values[row])) rows[kept++] = row;
            }
            QueryResources.Current.RecordChainFilter(count, count - kept);
            return kept;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int SelectMatches(PrimitiveArray<TKey> keys, int[] rows, CancellationToken ct)
        {
            var values = keys.Values;
            var bits = buffer!;
            long min = minimum;
            ulong len = length;
            int selected = 0;
            if (keys.NullCount == 0)
            {
                for (int i = 0; i < values.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    long val = typeof(TKey) == typeof(int)
                        ? Unsafe.As<TKey, int>(ref Unsafe.AsRef(in values[i]))
                        : Unsafe.As<TKey, long>(ref Unsafe.AsRef(in values[i]));
                    ulong slot = unchecked((ulong)val - (ulong)min);
                    if (slot < len && (bits[(int)(slot >> 6)] & (1UL << (int)slot)) != 0) rows[selected++] = i;
                }
            }
            else
            {
                for (int i = 0; i < values.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (!keys.IsValid(i)) continue;
                    long val = typeof(TKey) == typeof(int)
                        ? Unsafe.As<TKey, int>(ref Unsafe.AsRef(in values[i]))
                        : Unsafe.As<TKey, long>(ref Unsafe.AsRef(in values[i]));
                    ulong slot = unchecked((ulong)val - (ulong)min);
                    if (slot < len && (bits[(int)(slot >> 6)] & (1UL << (int)slot)) != 0) rows[selected++] = i;
                }
            }
            return selected;
        }

        public void Dispose()
        {
            if (buffer is { } arr)
            {
                buffer = null;
                ArrayPool<ulong>.Shared.Return(arr, clearArray: false);
            }
            memory.Dispose();
        }
    }

    // Pooled dense direct-indexed probe built straight from a strictly ordered
    // distinct integer key stream without constructing a Dictionary<TKey, int>.
    // Encodes 0 = empty and (rowId + 1) = match handle, eliminating bool[] occupied.
    private sealed class DirectIntJoinProbe<TKey> : JoinBatchProbe<int>
        where TKey : struct, IEquatable<TKey>
    {
        private int[]? dense;
        private readonly int denseLength;
        private readonly long minimum;
        private readonly int distinctCount;
        private readonly ResourceAccount memory;
        private readonly bool vectorEnabled;
        private readonly int[] matches;
        private readonly bool[] found;
        private bool rejectRanges, allMisses;
        private int first, end;

        internal override int End => end;
        internal override bool AllMisses => allMisses;
        internal bool HasContiguousRange => vectorEnabled && denseLength == distinctCount;

        internal DirectIntJoinProbe(int[] dense, int denseLength, long minimum, int distinctCount,
            ResourceAccount memory, int blockSize, bool vectorize)
        {
            this.dense = dense;
            this.denseLength = denseLength;
            this.minimum = minimum;
            this.distinctCount = distinctCount;
            this.memory = memory;
            vectorEnabled = vectorize && Vector.IsHardwareAccelerated;
            matches = new int[blockSize];
            found = new bool[blockSize];
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static long Integer(TKey key) => typeof(TKey) == typeof(int)
            ? Unsafe.As<TKey, int>(ref key) : Unsafe.As<TKey, long>(ref key);

        private static TKey Key(long value)
        {
            if (typeof(TKey) == typeof(long)) return Unsafe.As<long, TKey>(ref value);
            int narrow = (int)value;
            return Unsafe.As<int, TKey>(ref narrow);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int SelectMatches(PrimitiveArray<TKey> keys, int[] rows, CancellationToken ct)
        {
            var values = keys.Values;
            var table = dense!;
            long min = minimum;
            ulong len = (ulong)denseLength;
            int selected = 0;
            if (keys.NullCount == 0)
            {
                for (int i = 0; i < values.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)min);
                    if (slot < len && table[(int)slot] != 0) rows[selected++] = i;
                }
            }
            else
            {
                for (int i = 0; i < values.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (!keys.IsValid(i)) continue;
                    ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)min);
                    if (slot < len && table[(int)slot] != 0) rows[selected++] = i;
                }
            }
            return selected;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal bool ContainsAll(PrimitiveArray<TKey> keys, CancellationToken ct)
        {
            if (keys.NullCount != 0) return false;
            var values = keys.Values;
            int width = Vector<TKey>.Count;
            var lower = new Vector<TKey>(Key(minimum));
            var upper = new Vector<TKey>(Key(minimum + (denseLength - 1L)));
            ref TKey start = ref MemoryMarshal.GetReference(values);
            int i = 0;
            for (; i <= values.Length - width; i += width)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                var lanes = Vector.LoadUnsafe(ref start, (nuint)i);
                var outside = Vector.LessThan(lanes, lower) | Vector.GreaterThan(lanes, upper);
                if (Vector.EqualsAll(outside, Vector<TKey>.Zero)) continue;
                QueryResources.Current.RecordVectorJoinProbe(i + width);
                return false;
            }
            QueryResources.Current.RecordVectorJoinProbe(i);
            var table = dense!;
            for (; i < values.Length; i++)
            {
                ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)minimum);
                if (slot >= (ulong)denseLength || table[(int)slot] == 0) return false;
            }
            return true;
        }

        internal override void Read(RecordBatch batch, int column, int first)
        {
            this.first = first;
            int count = Math.Min(matches.Length, batch.Length - first);
            end = first + count;
            var array = (PrimitiveArray<TKey>)batch.Column(column);
            var values = array.Values.Slice(first, count);
            allMisses = false;
            if (rejectRanges && RejectRange(values))
            {
                allMisses = true;
            }
            else
            {
                int outside = ResolveDense(array, values, first);
                rejectRanges = outside >= count * 7 / 8 && vectorEnabled && count >= 32;
            }
            QueryResources.Current.RecordBatchJoinProbe(count);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int ProbeDirect(PrimitiveArray<TKey> array, int start, int maxOutput,
            List<int> probeRows, List<int> buildMatchIds, ref bool contiguous, ResourceAccount matchMemory, CancellationToken ct)
        {
            var table = dense!;
            ulong dlen = (ulong)denseLength;
            long min = minimum;
            bool nullable = array.NullCount != 0;
            int total = array.Length;
            var allValues = array.Values;
            int pos = start;

            while (pos < total)
            {
                ct.ThrowIfCancellationRequested();
                int count = Math.Min(256, total - pos);
                var slice = allValues.Slice(pos, count);
                if (rejectRanges && RejectRange(slice))
                {
                    QueryResources.Current.RecordBatchJoinProbe(count);
                    pos += count;
                    continue;
                }
                int outside = 0;
                int endPos = pos + count;
                if (!nullable)
                {
                    for (int j = pos; j < endPos; j++)
                    {
                        ulong slot = unchecked((ulong)Integer(allValues[j]) - (ulong)min);
                        if (slot < dlen)
                        {
                            int entry = table[(int)slot];
                            if (entry != 0)
                            {
                                if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                                if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != j) contiguous = false;
                                probeRows.Add(j);
                                buildMatchIds.Add(entry - 1);
                                if (probeRows.Count == maxOutput)
                                {
                                    QueryResources.Current.RecordBatchJoinProbe(j + 1 - pos);
                                    return j + 1;
                                }
                            }
                        }
                        else outside++;
                    }
                }
                else
                {
                    for (int j = pos; j < endPos; j++)
                    {
                        ulong slot = unchecked((ulong)Integer(allValues[j]) - (ulong)min);
                        if (slot < dlen)
                        {
                            int entry = table[(int)slot];
                            if (entry != 0 && array.IsValid(j))
                            {
                                if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                                if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != j) contiguous = false;
                                probeRows.Add(j);
                                buildMatchIds.Add(entry - 1);
                                if (probeRows.Count == maxOutput)
                                {
                                    QueryResources.Current.RecordBatchJoinProbe(j + 1 - pos);
                                    return j + 1;
                                }
                            }
                        }
                        else outside++;
                    }
                }
                rejectRanges = outside >= count * 7 / 8 && vectorEnabled && count >= 32;
                QueryResources.Current.RecordBatchJoinProbe(count);
                pos = endPos;
            }
            return total;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private bool RejectRange(ReadOnlySpan<TKey> values)
        {
            int width = Vector<TKey>.Count;
            var lower = new Vector<TKey>(Key(minimum));
            var upper = new Vector<TKey>(Key(minimum + (denseLength - 1L)));
            int i = 0;
            ref TKey start = ref MemoryMarshal.GetReference(values);
            for (; i <= values.Length - width; i += width)
            {
                var value = Vector.LoadUnsafe(ref start, (nuint)i);
                var inside = Vector.GreaterThanOrEqual(value, lower) & Vector.LessThanOrEqual(value, upper);
                if (!Vector.EqualsAll(inside, Vector<TKey>.Zero))
                {
                    QueryResources.Current.RecordVectorJoinProbe(i + width);
                    return false;
                }
            }
            QueryResources.Current.RecordVectorJoinProbe(i);
            for (; i < values.Length; i++)
                if (unchecked((ulong)Integer(values[i]) - (ulong)minimum) < (ulong)denseLength)
                    return false;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int ResolveDense(PrimitiveArray<TKey> array, ReadOnlySpan<TKey> values, int first)
        {
            var table = dense!;
            ulong len = (ulong)denseLength;
            long min = minimum;
            bool nullable = array.NullCount != 0;
            int outside = 0;
            for (int i = 0; i < values.Length; i++)
            {
                ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)min);
                if (slot < len)
                {
                    int entry = table[(int)slot];
                    bool hit = entry != 0 && (!nullable || array.IsValid(first + i));
                    found[i] = hit;
                    matches[i] = hit ? entry - 1 : 0;
                }
                else
                {
                    outside++;
                    found[i] = false;
                    matches[i] = 0;
                }
            }
            return outside;
        }

        internal override bool TryGetNextValue(ref int row, out int match)
        {
            if (allMisses) { match = 0; return false; }
            int slot = row - first;
            match = matches[slot];
            return found[slot];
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
            if (dense is { } arr)
            {
                dense = null;
                ArrayPool<int>.Shared.Return(arr, clearArray: false);
            }
            memory.Dispose();
        }
    }

    private sealed class PrimitiveJoinBatchProbe<TKey, TMatch> : JoinBatchProbe<TMatch>
        where TKey : struct, IEquatable<TKey>
    {
        private readonly Dictionary<TKey, TMatch> lookup;
        private readonly ResourceAccount memory;
        private TMatch[] matches = [];
        private bool[] found = [];
        private TMatch[]? dense;
        private bool[]? occupied;
        private int denseLength;
        private bool densePooled;
        private ushort[]? sparse;
        private int sparseLength;
        private bool sparsePooled;
        private TMatch[]? sparseMatches;
        private ushort[]? sparseRows;
        private ulong hits0, hits1, hits2, hits3;
        private long minimum;
        private bool vectorEnabled;
        private bool rejectRanges;
        private bool allMisses;
        private int first;
        internal override int End => end;
        internal override bool AllMisses => allMisses;
        internal bool HasDirectIndex => dense is not null || sparse is not null;
        internal bool HasSparseIndex => sparse is not null;
        internal bool HasContiguousRange => vectorEnabled && dense is not null && denseLength == lookup.Count;

        internal PrimitiveJoinBatchProbe(Dictionary<TKey, TMatch> lookup, ResourceAccount memory,
            int blockSize, CancellationToken ct, bool vectorize, bool sparseProbe)
        {
            this.lookup = lookup;
            this.memory = memory;
            if (lookup.Count == 0) return;
            long maximum = long.MinValue;
            minimum = long.MaxValue;
            int checkedKeys = 0;
            foreach (var key in lookup.Keys)
            {
                if ((checkedKeys++ & 1023) == 0) ct.ThrowIfCancellationRequested();
                long value = Integer(key);
                minimum = Math.Min(minimum, value);
                maximum = Math.Max(maximum, value);
                // Once the observed range cannot fit either direct index,
                // later keys can only widen it. Wide hash domains should not
                // scan the whole dictionary just to select the hash probe.
                ulong observed = unchecked((ulong)maximum - (ulong)minimum);
                if (observed >= 2_000_000 || observed >= 4UL * (ulong)lookup.Count &&
                    (!sparseProbe || observed >= 65_536 || observed >= 64UL * (ulong)lookup.Count)) return;
            }
            // Unsigned subtraction also rejects ranges spanning Int64 limits.
            ulong range = unchecked((ulong)maximum - (ulong)minimum);
            if (range >= 2_000_000 || range >= 4UL * (ulong)lookup.Count)
            {
                // A compact ordinal map keeps small sparse domains cache
                // resident without duplicating payloads into every hole. The
                // dense cutoff above implies at most 16,384 occupied slots.
                if (!sparseProbe || range >= 65_536 || range >= 64UL * (ulong)lookup.Count) return;
                long sparseBytes = 96L + ((long)range + 1 + blockSize) * sizeof(ushort) +
                    lookup.Count * (long)Unsafe.SizeOf<TMatch>();
                if (sparseBytes > memory.AvailableBytes / 16 || !memory.TryReserve(sparseBytes)) return;
                sparseLength = (int)range + 1;
                sparsePooled = sparseLength >= 1024;
                try
                {
                    sparse = sparsePooled ? ArrayPool<ushort>.Shared.Rent(sparseLength) : new ushort[sparseLength];
                    if (sparsePooled) sparse.AsSpan(0, sparseLength).Clear();
                    sparseMatches = new TMatch[lookup.Count];
                    sparseRows = new ushort[blockSize];
                    checkedKeys = 0;
                    foreach (var pair in lookup)
                    {
                        if ((checkedKeys & 1023) == 0) ct.ThrowIfCancellationRequested();
                        sparseMatches[checkedKeys] = pair.Value;
                        sparse[(int)(Integer(pair.Key) - minimum)] = checked((ushort)++checkedKeys);
                    }
                    vectorEnabled = vectorize && Vector.IsHardwareAccelerated;
                }
                catch
                {
                    ReturnPooledArrays();
                    throw;
                }
                return;
            }
            long bytes = 128L + ((long)range + 1) * (Unsafe.SizeOf<TMatch>() + 1L);
            if (bytes > memory.AvailableBytes / 16 || !memory.TryReserve(bytes)) return;
            denseLength = (int)range + 1;
            densePooled = denseLength >= 1024 && !RuntimeHelpers.IsReferenceOrContainsReferences<TMatch>();
            try
            {
                if (densePooled)
                {
                    dense = ArrayPool<TMatch>.Shared.Rent(denseLength);
                    occupied = ArrayPool<bool>.Shared.Rent(denseLength);
                    occupied.AsSpan(0, denseLength).Clear();
                }
                else
                {
                    dense = new TMatch[denseLength];
                    occupied = new bool[denseLength];
                }
                checkedKeys = 0;
                foreach (var pair in lookup)
                {
                    if ((checkedKeys++ & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int slot = (int)(Integer(pair.Key) - minimum);
                    dense[slot] = pair.Value;
                    occupied[slot] = true;
                }
                vectorEnabled = vectorize && Vector.IsHardwareAccelerated;
            }
            catch
            {
                ReturnPooledArrays();
                throw;
            }
        }

        internal bool Contains(TKey key)
        {
            ulong slot = unchecked((ulong)Integer(key) - (ulong)minimum);
            if (occupied is { } bits) return slot < (ulong)denseLength && bits[(int)slot];
            return slot < (ulong)sparseLength && sparse![(int)slot] != 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int SelectMatches(PrimitiveArray<TKey> keys, int[] rows, CancellationToken ct)
        {
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            long min = minimum;
            int selected = 0;
            if (occupied is { } bits)
            {
                ulong len = (ulong)denseLength;
                if (!nullable)
                {
                    for (int i = 0; i < values.Length; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)min);
                        if (slot < len && bits[(int)slot]) rows[selected++] = i;
                    }
                }
                else
                {
                    for (int i = 0; i < values.Length; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if (!keys.IsValid(i)) continue;
                        ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)min);
                        if (slot < len && bits[(int)slot]) rows[selected++] = i;
                    }
                }
                return selected;
            }
            var slots = sparse!;
            ulong slen = (ulong)sparseLength;
            if (!nullable)
            {
                for (int i = 0; i < values.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)min);
                    if (slot < slen && slots[(int)slot] != 0) rows[selected++] = i;
                }
            }
            else
            {
                for (int i = 0; i < values.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (!keys.IsValid(i)) continue;
                    ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)min);
                    if (slot < slen && slots[(int)slot] != 0) rows[selected++] = i;
                }
            }
            return selected;
        }

        internal int SelectSparseRows(IArrowArray array, int[] rows, int count, CancellationToken ct) =>
            SelectSparseRows(array, rows, count, ct, recheck: false);

        internal int NarrowSparseRows(IArrowArray array, int[] rows, int count, CancellationToken ct)
        {
            // A contiguous predicate already produces a zero-copy slice.
            if (count == 0 || rows[count - 1] - rows[0] + 1 == count) return count;
            return SelectSparseRows(array, rows, count, ct, recheck: true);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int SelectSparseRows(IArrowArray array, int[] rows, int count, CancellationToken ct, bool recheck)
        {
            var keys = (PrimitiveArray<TKey>)array;
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            var slots = sparse!;
            long min = minimum;
            ulong length = (ulong)sparseLength;
            int kept = 0;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                int row = rows[i];
                if (nullable && !keys.IsValid(row)) continue;
                ulong slot = unchecked((ulong)Integer(values[row]) - (ulong)min);
                if (slot < length && slots[(int)slot] != 0) rows[kept++] = row;
            }
            // The mandatory build filter counts survivors during its check.
            QueryResources.Current.RecordChainFilter(recheck ? count - kept : count, count - kept);
            return kept;
        }

        // When every slot is occupied, signed bounds prove membership without
        // touching the index. Each incoming batch needs its own proof.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal bool ContainsAll(PrimitiveArray<TKey> keys, CancellationToken ct)
        {
            if (keys.NullCount != 0) return false;
            var values = keys.Values;
            int width = Vector<TKey>.Count;
            var lower = new Vector<TKey>(Key(minimum));
            var upper = new Vector<TKey>(Key(minimum + (denseLength - 1L)));
            ref TKey start = ref MemoryMarshal.GetReference(values);
            int i = 0;
            for (; i <= values.Length - width; i += width)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                var lanes = Vector.LoadUnsafe(ref start, (nuint)i);
                var outside = Vector.LessThan(lanes, lower) | Vector.GreaterThan(lanes, upper);
                if (Vector.EqualsAll(outside, Vector<TKey>.Zero)) continue;
                QueryResources.Current.RecordVectorJoinProbe(i + width);
                return false;
            }
            QueryResources.Current.RecordVectorJoinProbe(i);
            for (; i < values.Length; i++)
                if (!Contains(values[i])) return false;
            return true;
        }

        internal void InitializeBuffers(int blockSize)
        {
            matches = new TMatch[blockSize];
            found = new bool[blockSize];
        }

        private static long Integer(TKey key) => typeof(TKey) == typeof(int)
            ? Unsafe.As<TKey, int>(ref key) : Unsafe.As<TKey, long>(ref key);

        private static TKey Key(long value)
        {
            if (typeof(TKey) == typeof(long)) return Unsafe.As<long, TKey>(ref value);
            int narrow = (int)value;
            return Unsafe.As<int, TKey>(ref narrow);
        }

        // Spans are confined to this call and never cross a downstream yield.
        internal override void Read(RecordBatch batch, int column, int first)
        {
            this.first = first;
            int count = Math.Min(matches.Length, batch.Length - first);
            end = first + count;
            var array = (PrimitiveArray<TKey>)batch.Column(column);
            var values = array.Values.Slice(first, count);
            allMisses = false;
            if (sparse is not null)
            {
                hits0 = hits1 = hits2 = hits3 = 0;
                int hits = 0;
                if (!(rejectRanges && RejectRange(values)))
                {
                    int outside = ResolveSparse(array, values, first, out hits);
                    rejectRanges = outside >= count * 7 / 8 && vectorEnabled && count >= 32;
                }
                allMisses = hits == 0;
                QueryResources.Current.RecordSparseJoinProbe(count, count - hits);
            }
            else if (dense is not null)
            {
                if (rejectRanges && RejectRange(values))
                {
                    // Inner consumers can advance directly to End. The build
                    // already owns every cached handle, so no clearing or key
                    // copy is needed while this rejected block is active.
                    allMisses = true;
                }
                // Observe an existing scalar block before adding a range pass.
                // Sparse indexes and dense-hit streams avoid the extra pass.
                else rejectRanges = ResolveDense(array, values, first) >= count * 7 / 8 &&
                    vectorEnabled && count >= 32;
            }
            else if (array.NullCount == 0)
            {
                for (int i = 0; i < count; i++) found[i] = lookup.TryGetValue(values[i], out matches[i]!);
            }
            else
            {
                for (int i = 0; i < count; i++)
                {
                    found[i] = array.IsValid(first + i) && lookup.TryGetValue(values[i], out matches[i]!);
                    if (!found[i]) matches[i] = default!;
                }
            }
            QueryResources.Current.RecordBatchJoinProbe(count);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int ProbeDirectInt(PrimitiveArray<TKey> array, int start, int maxOutput,
            List<int> probeRows, List<int> buildMatchIds, ref bool contiguous, ResourceAccount matchMemory, CancellationToken ct)
        {
            long min = minimum;
            bool nullable = array.NullCount != 0;
            int total = array.Length;
            var allValues = array.Values;
            int pos = start;

            if (sparse is { } slots)
            {
                var sm = sparseMatches!;
                ulong slen = (ulong)sparseLength;
                while (pos < total)
                {
                    ct.ThrowIfCancellationRequested();
                    int count = Math.Min(256, total - pos);
                    var slice = allValues.Slice(pos, count);
                    if (rejectRanges && RejectRange(slice))
                    {
                        QueryResources.Current.RecordSparseJoinProbe(count, count);
                        QueryResources.Current.RecordBatchJoinProbe(count);
                        pos += count;
                        continue;
                    }
                    int outside = 0, hits = 0;
                    int endPos = pos + count;
                    if (!nullable)
                    {
                        for (int j = pos; j < endPos; j++)
                        {
                            ulong slot = unchecked((ulong)Integer(allValues[j]) - (ulong)min);
                            if (slot >= slen) { outside++; continue; }
                            ushort ordinal = slots[(int)slot];
                            if (ordinal == 0) continue;
                            hits++;
                            int matchId = Unsafe.As<TMatch, int>(ref sm[ordinal - 1]);
                            if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                            if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != j) contiguous = false;
                            probeRows.Add(j);
                            buildMatchIds.Add(matchId);
                            if (probeRows.Count == maxOutput)
                            {
                                int done = j + 1 - pos;
                                QueryResources.Current.RecordSparseJoinProbe(done, done - hits);
                                QueryResources.Current.RecordBatchJoinProbe(done);
                                return j + 1;
                            }
                        }
                    }
                    else
                    {
                        for (int j = pos; j < endPos; j++)
                        {
                            ulong slot = unchecked((ulong)Integer(allValues[j]) - (ulong)min);
                            if (slot >= slen) { outside++; continue; }
                            ushort ordinal = slots[(int)slot];
                            if (ordinal == 0 || !array.IsValid(j)) continue;
                            hits++;
                            int matchId = Unsafe.As<TMatch, int>(ref sm[ordinal - 1]);
                            if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                            if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != j) contiguous = false;
                            probeRows.Add(j);
                            buildMatchIds.Add(matchId);
                            if (probeRows.Count == maxOutput)
                            {
                                int done = j + 1 - pos;
                                QueryResources.Current.RecordSparseJoinProbe(done, done - hits);
                                QueryResources.Current.RecordBatchJoinProbe(done);
                                return j + 1;
                            }
                        }
                    }
                    rejectRanges = outside >= count * 7 / 8 && vectorEnabled && count >= 32;
                    QueryResources.Current.RecordSparseJoinProbe(count, count - hits);
                    QueryResources.Current.RecordBatchJoinProbe(count);
                    pos = endPos;
                }
                return total;
            }

            if (dense is { } table)
            {
                var occ = occupied!;
                ulong dlen = (ulong)denseLength;
                while (pos < total)
                {
                    ct.ThrowIfCancellationRequested();
                    int count = Math.Min(256, total - pos);
                    var slice = allValues.Slice(pos, count);
                    if (rejectRanges && RejectRange(slice))
                    {
                        QueryResources.Current.RecordBatchJoinProbe(count);
                        pos += count;
                        continue;
                    }
                    int outside = 0;
                    int endPos = pos + count;
                    for (int j = pos; j < endPos; j++)
                    {
                        ulong slot = unchecked((ulong)Integer(allValues[j]) - (ulong)min);
                        if (slot < dlen)
                        {
                            if (occ[(int)slot] && (!nullable || array.IsValid(j)))
                            {
                                int matchId = Unsafe.As<TMatch, int>(ref table[(int)slot]);
                                if (probeRows.Count == probeRows.Capacity) GrowJoinMatchIds(probeRows, buildMatchIds, maxOutput, matchMemory);
                                if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != j) contiguous = false;
                                probeRows.Add(j);
                                buildMatchIds.Add(matchId);
                                if (probeRows.Count == maxOutput)
                                {
                                    QueryResources.Current.RecordBatchJoinProbe(j + 1 - pos);
                                    return j + 1;
                                }
                            }
                        }
                        else outside++;
                    }
                    rejectRanges = outside >= count * 7 / 8 && vectorEnabled && count >= 32;
                    QueryResources.Current.RecordBatchJoinProbe(count);
                    pos = endPos;
                }
                return total;
            }

            return start;
        }

        private int end;

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private bool RejectRange(ReadOnlySpan<TKey> values)
        {
            int width = Vector<TKey>.Count;
            var lower = new Vector<TKey>(Key(minimum));
            int length = dense is not null ? denseLength : sparseLength;
            var upper = new Vector<TKey>(Key(minimum + (length - 1L)));
            int i = 0;
            ref TKey start = ref MemoryMarshal.GetReference(values);
            for (; i <= values.Length - width; i += width)
            {
                var value = Vector.LoadUnsafe(ref start, (nuint)i);
                // Signed bounds avoid overflow even beside Int64.Min/MaxValue.
                var inside = Vector.GreaterThanOrEqual(value, lower) & Vector.LessThanOrEqual(value, upper);
                if (!Vector.EqualsAll(inside, Vector<TKey>.Zero))
                {
                    QueryResources.Current.RecordVectorJoinProbe(i + width);
                    return false;
                }
            }
            QueryResources.Current.RecordVectorJoinProbe(i);
            for (; i < values.Length; i++)
                if (unchecked((ulong)Integer(values[i]) - (ulong)minimum) < (ulong)length)
                    return false;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int ResolveDense(PrimitiveArray<TKey> array, ReadOnlySpan<TKey> values, int first)
        {
            var table = dense!;
            var slots = occupied!;
            ulong len = (ulong)denseLength;
            bool nullable = array.NullCount != 0;
            int outside = 0;
            for (int i = 0; i < values.Length; i++)
            {
                ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)minimum);
                if (slot < len)
                {
                    found[i] = slots[(int)slot] && (!nullable || array.IsValid(first + i));
                    matches[i] = found[i] ? table[(int)slot] : default!;
                }
                else
                {
                    outside++;
                    found[i] = false;
                    matches[i] = default!;
                }
            }
            return outside;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int ResolveSparse(PrimitiveArray<TKey> array, ReadOnlySpan<TKey> values, int first, out int hits)
        {
            var slots = sparse!;
            var rows = sparseRows!;
            ulong len = (ulong)sparseLength;
            bool nullable = array.NullCount != 0;
            int outside = 0;
            hits = 0;
            for (int i = 0; i < values.Length; i++)
            {
                ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)minimum);
                if (slot >= len) { outside++; continue; }
                ushort ordinal = slots[(int)slot];
                if (ordinal == 0 || nullable && !array.IsValid(first + i)) continue;
                rows[i] = ordinal;
                ulong bit = 1UL << i;
                switch (i >> 6)
                {
                    case 0: hits0 |= bit; break;
                    case 1: hits1 |= bit; break;
                    case 2: hits2 |= bit; break;
                    default: hits3 |= bit; break;
                }
                hits++;
            }
            return outside;
        }

        // Sparse blocks emit only selected rows. Four words represent the
        // fixed 256-row block, so holes need neither payload copies nor a
        // downstream iterator turn. Dense streams retain their existing loop.
        private int NextMatch(int row)
        {
            int slot = row - first;
            int word = slot >> 6;
            ulong bits = HitWord(word) & (ulong.MaxValue << slot);
            while (bits == 0 && ++word < 4) bits = HitWord(word);
            return bits == 0 ? end : Math.Min(end, first + word * 64 + BitOperations.TrailingZeroCount(bits));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ulong HitWord(int word) => word switch
        {
            0 => hits0,
            1 => hits1,
            2 => hits2,
            _ => hits3
        };

        internal override bool TryGetNextValue(ref int row, out TMatch match)
        {
            if (sparse is not null)
            {
                row = NextMatch(row);
                if (row == end) { row--; match = default!; return false; }
                match = sparseMatches![sparseRows![row - first] - 1];
                return true;
            }
            // Keep the dense loop to one virtual call per row.
            if (allMisses) { match = default!; return false; }
            int slot = row - first;
            match = matches[slot];
            return found[slot];
        }

        internal override bool TryGetValue(int row, out TMatch match)
        {
            if (allMisses) { match = default!; return false; }
            int slot = row - first;
            if (sparse is not null)
            {
                if ((HitWord(slot >> 6) & (1UL << slot)) == 0) { match = default!; return false; }
                match = sparseMatches![sparseRows![slot] - 1];
                return true;
            }
            match = matches[slot];
            return found[slot];
        }

        private void ReturnPooledArrays()
        {
            if (densePooled)
            {
                if (dense is not null) ArrayPool<TMatch>.Shared.Return(dense, clearArray: false);
                if (occupied is not null) ArrayPool<bool>.Shared.Return(occupied, clearArray: false);
            }
            dense = null;
            occupied = null;
            if (sparsePooled && sparse is not null)
                ArrayPool<ushort>.Shared.Return(sparse, clearArray: false);
            sparse = null;
            sparseMatches = null;
            sparseRows = null;
        }

        public override void Dispose()
        {
            matches = [];
            found = [];
            ReturnPooledArrays();
            memory.Dispose();
        }
    }
}
