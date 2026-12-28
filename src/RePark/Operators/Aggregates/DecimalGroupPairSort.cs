using System.Buffers;
using System.Numerics;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // Stable counting passes order row indices by the secondary key, then
        // the primary key. Move the wide totals only after both passes finish.
        private bool TrySortPairs(Span<GroupSum> rows, ResourceAccount memory)
        {
            long minLeft = long.MaxValue, minRight = long.MaxValue;
            long maxLeft = long.MinValue, maxRight = long.MinValue;
            for (int i = 0; i < rows.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                ref readonly var key = ref rows[i].Key;
                if (key.Valid != 3) return false;
                minLeft = Math.Min(minLeft, key.Left);
                maxLeft = Math.Max(maxLeft, key.Left);
                minRight = Math.Min(minRight, key.Right);
                maxRight = Math.Max(maxRight, key.Right);
            }

            ulong left = unchecked((ulong)maxLeft - (ulong)minLeft);
            ulong right = unchecked((ulong)maxRight - (ulong)minRight);
            // Reject sparse ranges before narrowing either signed-key offset.
            ulong limit = Math.Min(524288UL, 2UL * (ulong)rows.Length);
            if (left >= limit || right >= limit) return false;
            int length = 2 * rows.Length + (int)left + (int)right + 2;
            long bytes = 32L + sizeof(int) * (long)BitOperations.RoundUpToPowerOf2((uint)length);
            if (!memory.TryReserve(bytes)) return false;
            int[]? rented = null;
            try
            {
                rented = ArrayPool<int>.Shared.Rent(length);
                var byRight = rented.AsSpan(0, rows.Length);
                var order = rented.AsSpan(rows.Length, rows.Length);
                var counts = rented.AsSpan(2 * rows.Length, length - 2 * rows.Length);
                counts.Clear();
                var leftOffsets = counts[..((int)left + 1)];
                var rightOffsets = counts[leftOffsets.Length..];
                for (int i = 0; i < rows.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    ref readonly var key = ref rows[i].Key;
                    leftOffsets[(int)(key.Left - minLeft)]++;
                    rightOffsets[(int)(key.Right - minRight)]++;
                }
                ToOffsets(rightOffsets);
                ToOffsets(leftOffsets);
                for (int i = 0; i < rows.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    byRight[rightOffsets[(int)(rows[i].Key.Right - minRight)]++] = i;
                }
                for (int i = 0; i < rows.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    int source = byRight[i];
                    order[leftOffsets[(int)(rows[source].Key.Left - minLeft)]++] = source;
                }
                ApplyOrder(rows, order, token);
                return true;
            }
            finally
            {
                if (rented is not null) ArrayPool<int>.Shared.Return(rented);
                memory.Release(bytes);
            }
        }

        private void ToOffsets(Span<int> counts)
        {
            int next = 0;
            for (int i = 0; i < counts.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                int count = counts[i];
                counts[i] = next;
                next += count;
            }
        }

        // order[destination] is a source index. Mark a slot fixed as we
        // walk its cycle so a displaced row is written exactly once.
        private static void ApplyOrder(Span<GroupSum> rows, Span<int> order, CancellationToken token)
        {
            int moves = 0;
            for (int i = 0; i < rows.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (order[i] == i) continue;
                var saved = rows[i];
                int target = i;
                while (true)
                {
                    if ((++moves & 1023) == 0) token.ThrowIfCancellationRequested();
                    int source = order[target];
                    order[target] = target;
                    if (source == i) break;
                    rows[target] = rows[source];
                    target = source;
                }
                rows[target] = saved;
            }
        }
    }
}
