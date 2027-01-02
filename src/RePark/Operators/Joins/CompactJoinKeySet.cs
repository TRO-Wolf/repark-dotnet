using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace RePark;

// Zero stays separate in both representations. Dense unique builds can use
// the same charged array as a bitmap. Other builds retain the open-addressed set.
internal sealed class CompactJoinKeySet : IDisposable
{
    private const int InitialCapacity = 16;
    private const int MaximumCapacity = 1 << 30;
    private const int SampleCapacity = 1024;
    private const int OverheadBytes = 128;
    private const int ArrayHeaderBytes = 32;
    private readonly ResourceAccount memory;
    private readonly int maxRows;
    private readonly bool allowDuplicates;
    private readonly bool allowBitmap;
    private long[] keys = [];
    private bool hasZero, disposed, rented;
    private long minimum;
    internal bool IsBitmap { get; private set; }

    internal CompactJoinKeySet(EngineOptions options, bool allowDuplicates = false, bool allowBitmap = false)
    {
        memory = QueryResources.Current.MemoryAccount("Compact join keys");
        maxRows = options.MaxStateRows;
        this.allowDuplicates = allowDuplicates;
        this.allowBitmap = allowBitmap;
    }

    internal int Count { get; private set; }
    internal long HeldBytes => memory.HeldBytes;

    // A unique partition has at least rows - 1 nonzero keys. Keep the
    // usual 3/4 load factor. A declined hint or a zero-free partition at
    // the exact growth boundary can still take the incremental path.
    internal bool TryAddReplay(IArrowArray column, long rows, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        if (keys.Length == 0 && !allowDuplicates && !allowBitmap && rows > 1 && rows <= maxRows)
        {
            long required = ((rows - 1) * 4 + 2) / 3;
            if (required is > InitialCapacity and <= MaximumCapacity)
                Grow(0, token, (int)BitOperations.RoundUpToPowerOf2((uint)required));
        }
        // Prove the entire frame fits before skipping incremental row checks.
        // A hint alone does not guarantee capacity (including zero).
        if (!allowDuplicates && !allowBitmap && column.NullCount == 0 && column.Length <= maxRows - Count)
        {
            if (column is Int64Array longs) return AddReplayValues(longs, token);
            return AddReplayValues((Int32Array)column, token);
        }
        return AddPrefix(column, token) == column.Length;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private bool AddReplayValues<T>(PrimitiveArray<T> column, CancellationToken token)
        where T : unmanaged, IBinaryInteger<T>
    {
        // Only speculate with a large rented table. Check each frame before
        // writing any bits. A later outlier takes the accounted transition
        // back to hashing through TryAdd, with the prefix still intact.
        if (rented && keys.Length >= 16_384 && column.Length <= keys.Length &&
            (IsBitmap || Count == 0 && column.Length >= 64))
        {
            if (column.Values.IndexOfAnyExceptInRange(T.Zero, T.CreateChecked(keys.Length * 64 - 1)) < 0)
            {
                IsBitmap = true;
                AddReplayBits(column.Values, token);
                return true;
            }
        }
        if (IsBitmap || column.Length > keys.Length * 3L / 4 - Count + (hasZero ? 1 : 0))
            return AddValues(column, token) == column.Length;

        var table = keys;
        var values = column.Values;
        for (int row = 0; row < values.Length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            long key = long.CreateChecked(values[row]);
            if (key == 0)
            {
                if (hasZero) throw new InvalidOperationException("Compact join build keys must be unique.");
                hasZero = true;
            }
            else
            {
                int slot = FindSlot(table, key, token);
                if (table[slot] != 0) throw new InvalidOperationException("Compact join build keys must be unique.");
                table[slot] = key;
            }
            Count++;
        }
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private void AddReplayBits<T>(ReadOnlySpan<T> values, CancellationToken token)
        where T : unmanaged, IBinaryInteger<T>
    {
        var table = keys;
        for (int row = 0; row < values.Length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            int bit = int.CreateChecked(values[row]);
            if (bit == 0)
            {
                if (hasZero) throw new InvalidOperationException("Compact join build keys must be unique.");
                hasZero = true;
            }
            else
            {
                ref long word = ref table[bit >> 6];
                long mask = 1L << (bit & 63);
                if ((word & mask) != 0) throw new InvalidOperationException("Compact join build keys must be unique.");
                word |= mask;
            }
            Count++;
        }
    }

    // Include skipped nulls in the consumed prefix. The first refused
    // row belongs to the overflow stream and must be replayed exactly once.
    internal int AddPrefix(IArrowArray column, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        return column is Int64Array longs ? AddValues(longs, token) : AddValues((Int32Array)column, token);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private int AddValues<T>(PrimitiveArray<T> column, CancellationToken token)
        where T : unmanaged, IBinaryInteger<T>
    {
        var values = column.Values;
        bool nullable = column.NullCount != 0;
        for (int row = 0; row < values.Length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            if (nullable && !column.IsValid(row)) continue;
            if (!TryAdd(long.CreateChecked(values[row]), token)) return row;
        }
        return values.Length;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    internal bool TryAdd(long key, CancellationToken token = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        // An existence test needs only one copy. A duplicate in an inner
        // join still breaks the uniqueness proof, even when the set is full.
        int slot = key != 0 && !IsBitmap && keys.Length != 0 ? FindSlot(keys, key, token) : -1;
        if (slot >= 0 ? keys[slot] != 0 : Contains(key))
        {
            if (allowDuplicates) return true;
            throw new InvalidOperationException("Compact join build keys must be unique.");
        }
        if (Count >= maxRows) return false;

        int occupied = Count - (hasZero ? 1 : 0);
        bool full = IsBitmap ? Offset(key) >= (ulong)keys.Length * 64 : occupied >= keys.Length * 3L / 4;
        if (keys.Length == 0 || key != 0 && full)
        {
            if (!Grow(key, token)) return false;
            slot = -1;
        }

        if (key == 0) hasZero = true;
        else if (IsBitmap) Mark(keys, Offset(key));
        else keys[slot >= 0 ? slot : FindSlot(keys, key, token)] = key;
        Count++;
        return true;
    }

    internal bool Contains(long key)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (key == 0) return hasZero;
        if (IsBitmap)
        {
            ulong bit = Offset(key);
            return bit < (ulong)keys.Length * 64 && (keys[bit >> 6] & (1L << (int)(bit & 63))) != 0;
        }
        if (keys.Length == 0) return false;
        int mask = keys.Length - 1;
        int slot = (int)(Hash(key) & (uint)mask);
        while (keys[slot] != 0)
        {
            if (keys[slot] == key) return true;
            slot = (slot + 1) & mask;
        }
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    internal int ProbeMatches(IArrowArray column, bool keepMatches, int[] matches, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (column is Int64Array longs) return ProbeValues(longs, keepMatches, matches, ct);
        return ProbeValues((Int32Array)column, keepMatches, matches, ct);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private int ProbeValues<T>(PrimitiveArray<T> column, bool keepMatches, int[] matches, CancellationToken ct)
        where T : unmanaged, IBinaryInteger<T>
    {
        var values = column.Values;
        bool nullable = column.NullCount != 0;
        var table = keys;
        bool zero = hasZero;
        int selected = 0;
        if (IsBitmap)
        {
            long min = minimum;
            ulong bitLimit = (ulong)table.Length * 64;
            for (int row = 0; row < values.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                bool matched = false;
                if (!nullable || column.IsValid(row))
                {
                    long v = long.CreateChecked(values[row]);
                    if (v == 0) matched = zero;
                    else if (v >= min)
                    {
                        ulong bit = unchecked((ulong)v - (ulong)min);
                        matched = bit < bitLimit && (table[bit >> 6] & (1L << (int)(bit & 63))) != 0;
                    }
                }
                if (matched == keepMatches) matches[selected++] = row;
            }
            return selected;
        }
        if (table.Length == 0)
        {
            for (int row = 0; row < values.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                bool matched = (!nullable || column.IsValid(row)) && zero && long.CreateChecked(values[row]) == 0;
                if (matched == keepMatches) matches[selected++] = row;
            }
            return selected;
        }
        int mask = table.Length - 1;
        for (int row = 0; row < values.Length; row++)
        {
            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
            bool matched = false;
            if (!nullable || column.IsValid(row))
            {
                long v = long.CreateChecked(values[row]);
                if (v == 0) matched = zero;
                else
                {
                    int slot = (int)(Hash(v) & (uint)mask);
                    while (table[slot] != 0)
                    {
                        if (table[slot] == v) { matched = true; break; }
                        slot = (slot + 1) & mask;
                    }
                }
            }
            if (matched == keepMatches) matches[selected++] = row;
        }
        return selected;
    }

    internal IEnumerable<long> Keys(CancellationToken token = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        if (hasZero) yield return 0;
        int checkMask = IsBitmap ? 15 : 1023;
        for (int slot = 0; slot < keys.Length; slot++)
        {
            if ((slot & checkMask) == 0) token.ThrowIfCancellationRequested();
            if (!IsBitmap)
            {
                if (keys[slot] != 0) yield return keys[slot];
                continue;
            }
            ulong bits = unchecked((ulong)keys[slot]);
            while (bits != 0)
            {
                yield return minimum + 64L * slot + BitOperations.TrailingZeroCount(bits);
                bits &= bits - 1;
            }
        }
    }

    private ulong Offset(long key) => key < minimum ? ulong.MaxValue : unchecked((ulong)key - (ulong)minimum);

    private static void Mark(long[] words, ulong bit) => words[bit >> 6] |= 1L << (int)(bit & 63);

    private bool Grow(long key, CancellationToken token, int initialCapacity = InitialCapacity)
    {
        if (keys.Length == MaximumCapacity) return false;
        int capacity = keys.Length == 0 ? initialCapacity : keys.Length * 2;
        long start = key;
        bool bitmap = false;
        if (IsBitmap)
        {
            // Grow only for a nearby upper edge and at most one word per
            // key. A lower key or a wide gap switches back to hashing once.
            start = minimum;
            bitmap = capacity <= Count && Offset(key) < (ulong)capacity * 64;
            if (!bitmap)
            {
                long required = ((Count + 1L) * 4 + 2) / 3;
                if (required > MaximumCapacity) return false;
                capacity = (int)BitOperations.RoundUpToPowerOf2((uint)required);
            }
        }
        else if (allowBitmap && keys.Length == SampleCapacity)
        {
            // Test the entire prefix and the incoming key at a single growth
            // boundary. A hash fallback already needs more than SampleCapacity.
            long end = key;
            foreach (long value in keys)
            {
                if (value == 0) continue;
                start = Math.Min(start, value);
                end = Math.Max(end, value);
            }
            bitmap = unchecked((ulong)end - (ulong)start) < SampleCapacity / 2 * 64;
            if (bitmap) capacity = SampleCapacity / 2;
        }
        long nextArrayBytes = ArrayHeaderBytes + capacity * (long)sizeof(long);
        long nextHeldBytes = OverheadBytes + nextArrayBytes;
        // Recompute from currently live accounts, allowing other operators to
        // reserve memory between insertions. Keep two thirds for their state.
        if (nextHeldBytes > (memory.HeldBytes + memory.AvailableBytes) / 3) return false;
        long reservation = nextArrayBytes + (keys.Length == 0 ? OverheadBytes : 0);
        if (!memory.TryReserve(reservation)) return false;
        long[]? borrowed = null;
        try
        {
            // Only a replay hint supplies a larger initial capacity. Keep the
            // hash mask and reservation exact even if the pool returns more.
            if (initialCapacity is >= 4096 and <= 32768)
            {
                var candidate = ArrayPool<long>.Shared.Rent(capacity);
                if (candidate.Length == capacity)
                {
                    borrowed = candidate;
                    System.Array.Clear(borrowed);
                }
                else ArrayPool<long>.Shared.Return(candidate);
            }
            var next = borrowed ?? new long[capacity];
            if (!IsBitmap)
            {
                for (int slot = 0; slot < keys.Length; slot++)
                {
                    if ((slot & 1023) == 0) token.ThrowIfCancellationRequested();
                    long value = keys[slot];
                    if (value == 0) continue;
                    if (bitmap) Mark(next, unchecked((ulong)value - (ulong)start));
                    else Insert(next, value, token);
                }
            }
            else if (bitmap)
            {
                keys.CopyTo(next, 0);
            }
            else
            {
                int inserted = 0;
                foreach (long value in Keys(token))
                {
                    if (value == 0) continue;
                    if ((inserted++ & 1023) == 0) token.ThrowIfCancellationRequested();
                    Insert(next, value, token);
                }
            }
            token.ThrowIfCancellationRequested();
            long previousBytes = keys.Length == 0 ? 0 : ArrayHeaderBytes + keys.Length * (long)sizeof(long);
            if (rented) ArrayPool<long>.Shared.Return(keys, clearArray: true);
            keys = next;
            rented = borrowed is not null;
            borrowed = null;
            minimum = start;
            IsBitmap = bitmap;
            if (previousBytes != 0) memory.Release(previousBytes);
            reservation = 0;
            return true;
        }
        finally
        {
            // Allocation or cancellation leaves the original table usable.
            if (borrowed is not null) ArrayPool<long>.Shared.Return(borrowed, clearArray: true);
            if (reservation != 0) memory.Release(reservation);
        }
    }

    private static void Insert(long[] table, long key, CancellationToken token) =>
        table[FindSlot(table, key, token)] = key;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int FindSlot(long[] table, long key, CancellationToken token)
    {
        int mask = table.Length - 1;
        int slot = (int)(Hash(key) & (uint)mask);
        int probes = 0;
        while (table[slot] != 0 && table[slot] != key)
        {
            if ((++probes & 1023) == 0) token.ThrowIfCancellationRequested();
            slot = (slot + 1) & mask;
        }
        return slot;
    }

    private static ulong Hash(long key)
    {
        ulong value = unchecked((ulong)key);
        value = unchecked((value ^ (value >> 30)) * 0xbf58476d1ce4e5b9UL);
        value = unchecked((value ^ (value >> 27)) * 0x94d049bb133111ebUL);
        return value ^ (value >> 31);
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        if (rented) ArrayPool<long>.Shared.Return(keys, clearArray: true);
        keys = [];
        IsBitmap = false;
        hasZero = false;
        Count = 0;
        memory.Dispose();
    }
}
