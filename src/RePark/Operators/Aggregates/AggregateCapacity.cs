using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    private static int RepeatedGroupLimit(int rowLimit) => (int)Math.Min(65536, 3L * rowLimit / 4);

    private static bool HasRepeatedGroups(int rows, int width, int hits, int distinct) =>
        hits * 32 >= rows && distinct * 8 >= width;

    // A sample can justify a larger admission budget, never a domain proof.
    // Later keys can be anywhere, including null and both signed extremes.
    private static int SampleGroupCapacity(IArrowArray column, int rowLimit, int current, CancellationToken token)
    {
        int rows = Math.Min(4096, column.Length);
        int limit = RepeatedGroupLimit(rowLimit);
        if (rows < 1024 || limit <= current) return current;

        long min = long.MaxValue, max = long.MinValue;
        for (int i = 0; i < rows; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (IntegerGroup.Read(column, i).Value is not long key) continue;
            min = Math.Min(min, key);
            max = Math.Max(max, key);
        }
        // Use wide subtraction even for the sample. Include a separate null
        // slot and a little slack for unseen edges and uneven hash shards.
        Int128 width = (Int128)max - min + 1;
        if (width <= 0 || width >= limit) return current;
        int target = Math.Min(limit, (int)width + (int)width / 8 + 1);
        if (target <= current) return current;

        // A short span by itself can be a page of sequential unique keys.
        // Count only nonadjacent hits, ignoring runs handled by partial sums.
        // The transient bitmap is bounded by 8 KiB and never escapes the call.
        Span<ulong> seen = stackalloc ulong[((int)width + 63) / 64];
        seen.Clear();
        int previous = -1, hits = 0, distinct = 0;
        for (int i = 0; i < rows; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (IntegerGroup.Read(column, i).Value is not long key)
            {
                previous = -1;
                continue;
            }
            int slot = (int)(key - min);
            if (slot == previous) continue;
            previous = slot;
            ref ulong word = ref seen[slot >> 6];
            ulong bit = 1UL << (slot & 63);
            if ((word & bit) != 0) hits++;
            else
            {
                word |= bit;
                distinct++;
            }
            // Require both reuse and coverage. Two hot keys at opposite
            // edges of a large interval should keep the small table.
            if (HasRepeatedGroups(rows, (int)width, hits, distinct)) return target;
        }
        return current;
    }
}
