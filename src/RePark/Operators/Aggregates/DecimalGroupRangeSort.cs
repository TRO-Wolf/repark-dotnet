using System.Buffers;
using System.Numerics;
using System.Runtime.InteropServices;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // The retained map shares the tail with unused rows. Keep a 16-bit
        // lane per bucket and add a high byte only for larger buffers. Even
        // at the generation limit (2^20 rows) a one-based slot fits in 24 bits.
        private readonly ref struct RefillPositions : IPositions
        {
            private readonly Span<ushort> low;
            private readonly Span<byte> high;

            internal static int Width(int rows) => rows <= ushort.MaxValue ? 2 : 3;

            internal RefillPositions(Span<GroupSum> rows, int capacity, int length)
            {
                var bytes = MemoryMarshal.AsBytes(rows[capacity..]);
                low = MemoryMarshal.Cast<byte, ushort>(bytes[..(length * 2)]);
                high = Width(rows.Length) == 2 ? default : bytes.Slice(length * 2, length);
            }

            public int Length => low.Length;
            public int this[int index]
            {
                get
                {
                    int value = low[index];
                    if (!high.IsEmpty) value |= high[index] << 16;
                    return value - 1;
                }
                set
                {
                    int encoded = value + 1; // Zero is an empty bucket.
                    low[index] = unchecked((ushort)encoded);
                    if (!high.IsEmpty) high[index] = (byte)(encoded >> 16);
                }
            }
        }

        // Once compaction frees enough rows, keep the position map in
        // their storage. No separate reservation survives the next input pull.
        private struct RefillIndex
        {
            private long minimum;
            private int capacity, length;

            internal readonly bool Active => length != 0;

            internal void Initialize(Span<GroupSum> rows, int refillLimit,
                long min, ReadOnlySpan<int> positions, CancellationToken token)
            {
                // Allow a few unseen keys at either edge of the sampled range.
                // Buckets past Int64.MaxValue remain empty.
                const int padding = 32;
                int size = positions.Length + 2 * padding;
                int bytes = size * RefillPositions.Width(rows.Length);
                int limit = rows.Length - (bytes + RowBytes - 1) / RowBytes;
                if (limit <= refillLimit) return;

                minimum = Math.Max(long.MinValue + padding, min) - padding;
                capacity = limit;
                length = size;
                var map = Positions(rows);
                MemoryMarshal.AsBytes(rows[capacity..])[..bytes].Clear();
                map[0] = positions[0];
                int offset = (int)(min - minimum);
                for (int i = 1; i < positions.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    map[offset + i] = positions[i];
                }
            }

            // Return an existing group, the next free slot, or -1 to fall
            // back to appending. Never write into the position map itself.
            internal readonly int Locate(Span<GroupSum> rows, DecimalPairKey key, int count)
            {
                int bucket = 0;
                if (key.First is long value)
                {
                    // Reject keys below the range before unsigned subtraction can wrap.
                    if (value < minimum) return -1;
                    ulong offset = unchecked((ulong)value - (ulong)minimum);
                    if (offset >= (ulong)(length - 1)) return -1;
                    bucket = (int)offset + 1;
                }
                var map = Positions(rows);
                int slot = map[bucket];
                if (slot >= 0) return slot;
                if (count == capacity) return -1;
                map[bucket] = count;
                return count;
            }

            internal readonly void Order(Span<GroupSum> rows, int count, CancellationToken token) =>
                OrderRange(rows[..count], Positions(rows), token);

            private readonly RefillPositions Positions(Span<GroupSum> rows) =>
                new(rows, capacity, length);
        }

        // A dense integer range needs only a position per possible key.
        // The actual sums stay in the existing row buffer throughout.
        private bool TryCompactRange(Span<GroupSum> rows, ResourceAccount memory, int refillLimit,
            ref RefillIndex refill, out int distinct)
        {
            distinct = 0;
            long min = long.MaxValue, max = long.MinValue;
            for (int i = 0; i < rows.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (rows[i].Key.First is not long key) continue;
                min = Math.Min(min, key);
                max = Math.Max(max, key);
            }
            // Unsigned distance also handles ranges crossing zero and both signed extrema.
            ulong distance = unchecked((ulong)max - (ulong)min);
            if (min > max || distance >= 524288 || distance >= 4UL * (ulong)rows.Length) return false;
            int length = (int)distance + 2; // Null sorts first, in slot zero.
            long bytes = 32L + sizeof(int) * (long)BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, length));
            if (!memory.TryReserve(bytes)) return false;
            int[]? rented = null;
            try
            {
                rented = ArrayPool<int>.Shared.Rent(length);
                var positions = rented.AsSpan(0, length);
                positions.Fill(-1);
                for (int i = 0; i < rows.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    ref int slot = ref positions[Bucket(rows[i].Key, min)];
                    if (slot >= 0) rows[slot].Combine(in rows[i]);
                    else
                    {
                        slot = distinct++;
                        if (slot != i) rows[slot] = rows[i];
                    }
                }

                if (distinct <= refillLimit) refill.Initialize(rows, refillLimit, min, positions, token);
                else OrderRange(rows[..distinct], new IntPositions(positions), token);
                return true;
            }
            finally
            {
                if (rented is not null) ArrayPool<int>.Shared.Return(rented);
                memory.Release(bytes);
            }
        }

        private static int Bucket(DecimalPairKey key, long min) =>
            key.First is long value ? (int)(value - min) + 1 : 0;

        // After the last refill, the bucket map is no longer needed. Compact
        // it forward into destination-to-source positions, then pull each
        // permutation cycle with one temporary and one write per moved group.
        private static void OrderRange<T>(Span<GroupSum> rows, T positions, CancellationToken token)
            where T : struct, IPositions, allows ref struct
        {
            int target = 0;
            for (int i = 0; i < positions.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                int source = positions[i];
                // target <= i. A gap writes only to the next unused slot,
                // which the next occupied bucket will overwrite.
                positions[target] = source;
                target += source >= 0 ? 1 : 0;
            }

            ApplyOrder(rows, positions, token);
        }
    }
}
