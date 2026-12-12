using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        private IEnumerable<RecordBatch> ReducePairs(Pair[] pairs, int count, int pageRows,
            IntegerDistinctCountReducer reducer)
        {
            var resources = QueryResources.Current;
            // Keep the same bounded reduction windows as Arrow pages, without
            // constructing their data/validity buffers or decoding them again.
            for (int start = 0; start < count; start += pageRows)
            {
                token.ThrowIfCancellationRequested();
                int end = start + Math.Min(pageRows, count - start);
                resources.RecordTypedDistinctCount(end - start);
                resources.RecordDirectPairReduction(end - start);
                int row = start;
                while (row < end)
                {
                    row = ReducePairRange(pairs, row, end, reducer);
                    if (reducer.Full) yield return reducer.Flush(token);
                }
                if (reducer.Completed > 0) yield return reducer.Flush(token);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int ReducePairRange(Pair[] pairs, int start, int end, IntegerDistinctCountReducer reducer)
        {
            for (int row = start; row < end; row++)
            {
                if ((row & 1023) == 0 || row == start) token.ThrowIfCancellationRequested();
                var pair = pairs[row];
                if (!reducer.ReducePair(first == 0 ? pair.Key : pair.Value,
                    first == 0 ? pair.Value : pair.Key)) return row;
            }
            return end;
        }
    }
}
