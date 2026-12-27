using System.Buffers;
using System.Numerics;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // A dense integer range needs only a position per possible key.
        // The actual sums stay in the existing row buffer throughout.
        private bool TryCompactRange(Span<GroupSum> rows, ResourceAccount memory, int refillLimit,
            out int distinct)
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
                    ref int slot = ref positions[Bucket(rows[i].Key)];
                    if (slot >= 0) rows[slot].Combine(in rows[i]);
                    else
                    {
                        slot = distinct++;
                        rows[slot] = rows[i];
                    }
                }

                // A refill will combine this prefix with fresh rows. Delay
                // ordering until the actual spill or the end of the input.
                if (distinct <= refillLimit) return true;

                // The prefix now holds one total per key. Each swap fixes a
                // final position and moves only one still-unplaced group.
                int target = 0;
                for (int i = 0; i < positions.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    int source = positions[i];
                    if (source < 0) continue;
                    if (source != target)
                    {
                        positions[Bucket(rows[target].Key)] = source;
                        (rows[target], rows[source]) = (rows[source], rows[target]);
                    }
                    target++;
                }
                return true;
            }
            finally
            {
                if (rented is not null) ArrayPool<int>.Shared.Return(rented);
                memory.Release(bytes);
            }

            int Bucket(DecimalPairKey key) => key.First is long value ? (int)(value - min) + 1 : 0;
        }
    }
}
