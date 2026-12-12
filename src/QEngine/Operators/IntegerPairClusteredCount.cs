using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        private IEnumerable<RecordBatch> ReduceClusteredPairs(Pair[] pairs, int count,
            IntegerDistinctCountReducer reducer)
        {
            var resources = QueryResources.Current;
            int start = 0;
            while (start < count)
            {
                token.ThrowIfCancellationRequested();
                int end = start + 1;
                while (end < count && pairs[end].Key == pairs[start].Key)
                {
                    if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
                    end++;
                }
                long unique = CountPrefix(pairs, start, end, token);
                while (!reducer.ReduceClusteredGroup(first, pairs[start].Key, unique))
                    yield return reducer.Flush(token);
                resources.RecordTypedDistinctCount(end - start);
                resources.RecordDirectPairReduction(end - start);
                resources.RecordClusteredDistinctCount(end - start);
                start = end;
            }
            if (reducer.Completed > 0) yield return reducer.Flush(token);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private static long CountPrefix(Pair[] pairs, int start, int end, CancellationToken token)
        {
            if (end - start <= 7)
            {
                // A tiny prefix fits in registers/cache. Equality alone avoids
                // moving nullable 32-byte pairs just to count their values.
                int unique = 0;
                for (int row = start; row < end; row++)
                {
                    int previous = start;
                    while (previous < row && pairs[previous].Value != pairs[row].Value) previous++;
                    if (previous == row) unique++;
                }
                return unique;
            }

            // A long prefix uses bounded in-place sorting, never a hash set
            // whose cardinality could exceed the query's state or byte budget.
            SortValueRange(pairs, start, end, token);
            long count = 1;
            for (int row = start + 1; row < end; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                if (pairs[row - 1].Value != pairs[row].Value) count++;
            }
            return count;
        }
    }
}
