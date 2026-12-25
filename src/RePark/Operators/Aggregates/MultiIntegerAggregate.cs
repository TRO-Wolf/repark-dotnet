using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // The scratch is bounded independently of batch length. Keep small budgets
    // on the original reducers, including enough headroom for boxed extrema so
    // the temporary reservation cannot introduce a new state-limit failure.
    private const int MaxFusedIntegerMetrics = 128;

    private struct IntegerAggregateGroup
    {
        internal int Input, Metrics;
        internal bool Sum, Average, Minimum, Maximum;
        internal long SumBasis;
        internal double AverageBasis;
        internal IntegerAggregateResult Result;
    }

    private static bool TryAddMultiIntegerAggregate(Accumulator[] state, Metric[] metrics, RecordBatch batch,
        int start, int end, bool global, CancellationToken ct, ResourceAccount memory)
    {
        if (metrics.Length is < 2 or > MaxFusedIntegerMetrics || end - start < 8) return false;
        // Restrict the whole set to types with bounded retained state. A string
        // or decimal metric can otherwise need arbitrary additional memory while
        // these summaries are live, changing the original error ordering.
        foreach (var metric in metrics)
            if (metric.Order >= 0 || metric.Kind is not (AggregateKind.Count or AggregateKind.Sum or
                AggregateKind.Avg or AggregateKind.Min or AggregateKind.Max) ||
                metric.Input >= 0 && batch.Column(metric.Input) is not (Int32Array or Int64Array))
                return false;

        long scratchBytes = 64L + (long)(Unsafe.SizeOf<IntegerAggregateGroup>() + sizeof(int)) * metrics.Length;
        if (memory.AvailableBytes < scratchBytes + metrics.Length * 32L || !memory.TryReserve(scratchBytes))
            return false;
        try
        {
            Span<int> indexes = stackalloc int[metrics.Length];
            indexes.Fill(-1);
            Span<IntegerAggregateGroup> groups = stackalloc IntegerAggregateGroup[metrics.Length];
            groups.Clear();
            int groupCount = 0;
            for (int i = 0; i < metrics.Length; i++)
            {
                var metric = metrics[i];
                if (metric.Input < 0) continue;
                int group = 0;
                while (group < groupCount && groups[group].Input != metric.Input) group++;
                if (group == groupCount)
                {
                    groups[group].Input = metric.Input;
                    groupCount++;
                }
                indexes[i] = group;
                ref var target = ref groups[group];
                target.Metrics++;
                switch (metric.Kind)
                {
                    case AggregateKind.Sum:
                        if (target.Sum && target.SumBasis != state[i].IntegerBasis) return false;
                        target.Sum = true;
                        target.SumBasis = state[i].IntegerBasis;
                        break;
                    case AggregateKind.Avg:
                        if (target.Average && BitConverter.DoubleToInt64Bits(target.AverageBasis) !=
                            BitConverter.DoubleToInt64Bits(state[i].AverageBasis)) return false;
                        target.Average = true;
                        target.AverageBasis = state[i].AverageBasis;
                        break;
                    case AggregateKind.Min: target.Minimum = true; break;
                    case AggregateKind.Max: target.Maximum = true; break;
                }
            }
            int fusedMetrics = 0;
            for (int i = 0; i < groupCount; i++)
            {
                ref var group = ref groups[i];
                // SUM/AVG already have efficient vector kernels; fusing those
                // alone can lose throughput. Extrema remove repeated scalar
                // scans and make the shared pass beneficial.
                if (group.Metrics < 2 || !(group.Minimum || group.Maximum))
                    continue;
                group.Result = batch.Column(group.Input) switch
                {
                    Int32Array a => ReduceIntegerMetrics(a, start, end, group, ct),
                    Int64Array a => ReduceIntegerMetrics(a, start, end, group, ct),
                    _ => throw new InvalidOperationException("Expected an integer aggregate input.")
                };
                // The original metric-major reductions must choose the first
                // overflow, even if another SUM overflows earlier in row order.
                // No state has changed: replay the complete original sequence.
                if (group.Result.Overflow) return false;
                fusedMetrics += group.Metrics;
            }
            if (fusedMetrics == 0) return false;
            for (int i = 0; i < metrics.Length; i++)
            {
                var metric = metrics[i];
                if (metric.Input < 0)
                {
                    state[i].AddSelectedCount(end - start);
                    fusedMetrics++;
                }
                else
                {
                    ref var group = ref groups[indexes[i]];
                    if (group.Metrics >= 2 && (group.Minimum || group.Maximum))
                        state[i].AddIntegerMetrics(metric, group.Result, batch.Column(metric.Input) is Int32Array, memory);
                    else if (global) state[i].AddBatch(metric, batch, ct, memory);
                    else state[i].AddRange(metric, batch, start, end, ct, memory);
                }
            }
            QueryResources.Current.RecordMultiAggregate(end - start, (long)(end - start) * fusedMetrics);
            return true;
        }
        finally { memory.Release(scratchBytes); }
    }

    private struct IntegerAggregateResult
    {
        internal int Count;
        internal long Sum, Minimum, Maximum;
        internal double Average;
        internal bool Overflow;
    }

    // Read the validity bit and input value once for all the same-column
    // metrics. AVG still converts and adds each integer in its original order,
    // including values beyond double's exact-integer range.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static IntegerAggregateResult ReduceIntegerMetrics<T>(PrimitiveArray<T> input, int start, int end,
        IntegerAggregateGroup group, CancellationToken ct) where T : unmanaged, IBinaryInteger<T>
    {
        var result = new IntegerAggregateResult
        {
            Sum = group.SumBasis, Average = group.AverageBasis,
            Minimum = long.MaxValue, Maximum = long.MinValue
        };
        if (input.NullCount == input.Length) return result;
        var values = input.Values;
        var bitmap = input.NullCount == 0 ? default : input.NullBitmapBuffer.Span;
        while (start < end)
        {
            ct.ThrowIfCancellationRequested();
            int chunkEnd = start + Math.Min(4096, end - start);
            for (int row = start; row < chunkEnd; row++)
            {
                if (!bitmap.IsEmpty && !BitUtility.GetBit(bitmap, input.Offset + row)) continue;
                T raw = values[row];
                long value = typeof(T) == typeof(int) ? Unsafe.As<T, int>(ref raw) : Unsafe.As<T, long>(ref raw);
                result.Count++;
                if (group.Sum)
                {
                    long next = unchecked(result.Sum + value);
                    result.Overflow |= ((result.Sum ^ next) & (value ^ next)) < 0;
                    result.Sum = next;
                }
                if (group.Average) result.Average += value;
                if (group.Minimum) result.Minimum = Math.Min(result.Minimum, value);
                if (group.Maximum) result.Maximum = Math.Max(result.Maximum, value);
            }
            start = chunkEnd;
        }
        return result;
    }
}
