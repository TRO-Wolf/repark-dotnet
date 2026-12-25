using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace QEngine;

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

    // Only borrow immutable membership. Upstream pulls can be interleaved
    // with probing, so the active block and its match handles must stay intact.
    private static JoinChainFilter? ActivateChainFilter<TKey, TMatch>(JoinChainFilter? filter,
        Dictionary<TKey, TMatch> lookup, JoinBatchProbe<TMatch>? probe) where TKey : struct, IEquatable<TKey>
    {
        if (filter is null) return null;
        return probe is PrimitiveJoinBatchProbe<TKey, TMatch> { HasDirectIndex: true } direct
            ? filter.ActivateDirect<TKey>(direct.SelectMatches, direct.HasContiguousRange ? direct.ContainsAll : null)
            : filter.Activate<TKey>(lookup.ContainsKey);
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
        private ushort[]? sparse;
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
        internal bool HasContiguousRange => vectorEnabled && dense?.Length == lookup.Count;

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
                sparse = new ushort[(int)range + 1];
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
                return;
            }
            long bytes = 128L + ((long)range + 1) * (Unsafe.SizeOf<TMatch>() + 1L);
            if (bytes > memory.AvailableBytes / 16 || !memory.TryReserve(bytes)) return;
            dense = new TMatch[(int)range + 1];
            occupied = new bool[dense.Length];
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

        internal bool Contains(TKey key)
        {
            ulong slot = unchecked((ulong)Integer(key) - (ulong)minimum);
            if (occupied is { } bits) return slot < (ulong)bits.Length && bits[(int)slot];
            return slot < (ulong)sparse!.Length && sparse[(int)slot] != 0;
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
                ulong len = (ulong)bits.Length;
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
            ulong slen = (ulong)slots.Length;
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

        // When every slot is occupied, signed bounds prove membership without
        // touching the index. Each incoming batch needs its own proof.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal bool ContainsAll(PrimitiveArray<TKey> keys, CancellationToken ct)
        {
            if (keys.NullCount != 0) return false;
            var values = keys.Values;
            int width = Vector<TKey>.Count;
            var lower = new Vector<TKey>(Key(minimum));
            var upper = new Vector<TKey>(Key(minimum + (dense!.Length - 1L)));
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

        private int end;

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private bool RejectRange(ReadOnlySpan<TKey> values)
        {
            int width = Vector<TKey>.Count;
            var lower = new Vector<TKey>(Key(minimum));
            int length = dense?.Length ?? sparse!.Length;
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
            bool nullable = array.NullCount != 0;
            int outside = 0;
            for (int i = 0; i < values.Length; i++)
            {
                ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)minimum);
                if (slot < (ulong)table.Length)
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
            bool nullable = array.NullCount != 0;
            int outside = 0;
            hits = 0;
            for (int i = 0; i < values.Length; i++)
            {
                ulong slot = unchecked((ulong)Integer(values[i]) - (ulong)minimum);
                if (slot >= (ulong)slots.Length) { outside++; continue; }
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

        public override void Dispose()
        {
            matches = [];
            found = [];
            dense = null;
            occupied = null;
            sparse = null;
            sparseMatches = null;
            sparseRows = null;
            memory.Dispose();
        }
    }
}
