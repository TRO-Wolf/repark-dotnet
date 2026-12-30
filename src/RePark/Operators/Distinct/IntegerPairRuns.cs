using System.Runtime.CompilerServices;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private static void SortClustered(Pair[] values, int count, CancellationToken token)
        {
            // Detection happened before any sorting, while this buffer filled.
            // Keep equal-key groups together and order only their second field.
            // All scratch is bounded value state; no second pair array is needed.
            int start = 0;
            for (int end = 1; end <= count; end++)
            {
                if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
                if (end < count && values[end].SameKey(values[start])) continue;
                int length = end - start;
                if (length <= 7)
                {
                    // Q21's order groups have at most seven rows. Insertion sort
                    // avoids delegate setup and the general sort's partitioning.
                    for (int i = start + 1; i < end; i++)
                    {
                        var pair = values[i];
                        int j = i;
                        while (j > start && values[j - 1].ValueAfter(pair))
                        {
                            values[j] = values[j - 1];
                            j--;
                        }
                        values[j] = pair;
                    }
                }
                else SortValueRange(values, start, end, token);
                start = end;
            }
            token.ThrowIfCancellationRequested();
        }

        private static void SortValueRange(Pair[] values, int start, int end, CancellationToken token)
        {
            try { values.AsSpan(start, end - start).Sort(new PairValueComparer(token)); }
            catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
            {
                throw new OperationCanceledException(token);
            }
        }

        private struct PairValueComparer(CancellationToken token) : IComparer<Pair>
        {
            private int comparisons;

            public int Compare(Pair left, Pair right)
            {
                if ((++comparisons & 4095) == 0) token.ThrowIfCancellationRequested();
                return Nullable.Compare(left.Value, right.Value);
            }
        }
    }
}
