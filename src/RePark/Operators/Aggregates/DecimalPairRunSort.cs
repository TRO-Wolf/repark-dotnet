using System.Buffers;
using System.Numerics;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // Sort a 24-bit offset per key and a 16-bit source index together.
        // Move the much larger exact subtotals only once, after sorting.
        private bool TrySortPairs(Span<GroupSum> rows, ResourceAccount memory)
        {
            if (rows.Length is < 1024 or > 65536) return false;
            long left = long.MaxValue, right = long.MaxValue;
            for (int i = 0; i < rows.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                ref readonly var key = ref rows[i].Key;
                if (key.Valid != 3) return false;
                left = Math.Min(left, key.Left);
                right = Math.Min(right, key.Right);
            }

            long bytes = 32L + sizeof(ulong) * (long)BitOperations.RoundUpToPowerOf2((uint)rows.Length);
            if (!memory.TryReserve(bytes)) return false;
            ulong[]? rented = null;
            try
            {
                rented = ArrayPool<ulong>.Shared.Rent(rows.Length);
                var order = rented.AsSpan(0, rows.Length);
                for (int i = 0; i < rows.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    ref readonly var key = ref rows[i].Key;
                    ulong a = unchecked((ulong)key.Left - (ulong)left);
                    ulong b = unchecked((ulong)key.Right - (ulong)right);
                    if ((a | b) >= 1UL << 24) return false;
                    order[i] = (a << 40) | (b << 16) | (uint)i;
                }

                order.Sort();
                // Each destination points to its source. Close each cycle
                // with the saved row and mark visited slots as fixed points.
                for (int i = 0; i < rows.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    if ((order[i] & ushort.MaxValue) == (uint)i) continue;
                    var saved = rows[i];
                    int target = i;
                    while (true)
                    {
                        int source = (int)(order[target] & ushort.MaxValue);
                        order[target] = (uint)target;
                        if (source == i) break;
                        rows[target] = rows[source];
                        target = source;
                    }
                    rows[target] = saved;
                }
                return true;
            }
            finally
            {
                if (rented is not null) ArrayPool<ulong>.Shared.Return(rented);
                memory.Release(bytes);
            }
        }
    }
}
