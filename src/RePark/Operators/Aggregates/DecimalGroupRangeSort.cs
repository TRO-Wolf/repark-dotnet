using System.Buffers;
using System.Numerics;
using System.Runtime.InteropServices;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // Once compaction frees enough rows, keep the position map in
        // their storage. No separate reservation survives the next input pull.
        private struct RefillIndex
        {
            private long minimum;
            private int capacity, length, remaining;

            internal readonly bool Active => length != 0;
            internal readonly bool Ready(int count) => count == capacity && remaining == 0;

            internal void Initialize(Span<GroupSum> rows, int distinct, int refillLimit,
                long min, ReadOnlySpan<int> positions)
            {
                // Allow a few unseen keys at either edge of the sampled range.
                // Buckets past Int64.MaxValue remain empty.
                const int padding = 32;
                int size = positions.Length + 2 * padding;
                int limit = rows.Length - (size * sizeof(int) + RowBytes - 1) / RowBytes;
                if (limit <= refillLimit) return;

                minimum = Math.Max(long.MinValue + padding, min) - padding;
                capacity = limit;
                length = size;
                remaining = rows.Length - distinct;
                var map = Positions(rows);
                map.Fill(-1);
                map[0] = positions[0];
                positions[1..].CopyTo(map[(1 + (int)(min - minimum))..]);
            }

            // Return an existing group, the next free slot, or -1 to fall
            // back to appending. Never write into the position map itself.
            internal int Locate(Span<GroupSum> rows, DecimalPairKey key, int count)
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
                ref int slot = ref Positions(rows)[bucket];
                if (slot < 0)
                {
                    if (count == capacity) return -1;
                    slot = count;
                }
                if (remaining > 0) remaining--;
                return slot;
            }

            internal readonly void Order(Span<GroupSum> rows, int count, CancellationToken token) =>
                OrderRange(rows[..count], Positions(rows), minimum, token);

            private readonly Span<int> Positions(Span<GroupSum> rows) =>
                MemoryMarshal.Cast<GroupSum, int>(rows[capacity..])[..length];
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
                        rows[slot] = rows[i];
                    }
                }

                if (distinct <= refillLimit) refill.Initialize(rows, distinct, refillLimit, min, positions);
                else OrderRange(rows[..distinct], positions, min, token);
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

        // Each swap fixes a final position and moves only one still-unplaced group.
        private static void OrderRange(Span<GroupSum> rows, Span<int> positions, long min, CancellationToken token)
        {
            int target = 0;
            for (int i = 0; i < positions.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                int source = positions[i];
                if (source < 0) continue;
                if (source != target)
                {
                    positions[Bucket(rows[target].Key, min)] = source;
                    (rows[target], rows[source]) = (rows[source], rows[target]);
                }
                target++;
            }
        }
    }
}
