using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    private struct DecimalAggregateGroup
    {
        internal int Input, Metrics, Reductions, Count;
        internal DecimalReduction.Total Total;
    }

    // Decimal SUM and AVG share the same exact coefficient total, including
    // values whose prefixes cross Int128. Different output scales are applied
    // only by Finish, after the shared total is added to each metric's state.
    private static bool TryAddMultiDecimalAggregate(Accumulator[] state, Metric[] metrics, RecordBatch batch,
        int start, int end, bool global, CancellationToken ct, ResourceAccount memory)
    {
        if (metrics.Length is < 2 or > 128 || end - start < 8) return false;
        foreach (var metric in metrics)
            if (metric.Order >= 0 || metric.Kind != AggregateKind.Count &&
                (metric.Kind is not (AggregateKind.Sum or AggregateKind.Avg) || metric.DecimalInput is null) ||
                metric.Input >= 0 && batch.Column(metric.Input) is not Decimal128Array)
                return false;

        long scratch = 64L + (Unsafe.SizeOf<DecimalAggregateGroup>() + sizeof(int)) * (long)metrics.Length;
        // Applying summaries still follows definition order. Leave room for
        // every total to widen while summaries are live, or use the original
        // reducers so the optimization cannot introduce a budget failure.
        if (memory.AvailableBytes < scratch + metrics.Length * (long)Accumulator.DecimalRetainedBytes ||
            !memory.TryReserve(scratch)) return false;
        try
        {
            Span<DecimalAggregateGroup> groups = stackalloc DecimalAggregateGroup[metrics.Length];
            groups.Clear();
            Span<int> indexes = stackalloc int[metrics.Length];
            indexes.Fill(-1);
            int groupCount = 0;
            for (int i = 0; i < metrics.Length; i++)
            {
                var metric = metrics[i];
                if (metric.Input < 0) continue;
                int group = 0;
                while (group < groupCount && groups[group].Input != metric.Input) group++;
                if (group == groupCount) groups[groupCount++].Input = metric.Input;
                indexes[i] = group;
                groups[group].Metrics++;
                if (metric.Kind != AggregateKind.Count) groups[group].Reductions++;
            }
            int fusedMetrics = 0;
            for (int i = 0; i < groupCount; i++)
            {
                ref var group = ref groups[i];
                // COUNT alone already uses Arrow's null count (or its compact
                // bitmap). One SUM plus COUNT still needs just one coefficient
                // reduction and cannot repay summary setup.
                if (group.Reductions < 2) continue;
                var input = (Decimal128Array)batch.Column(group.Input);
                group.Count = Accumulator.CountPresent(input, start, end, ct);
                group.Total = DecimalReduction.Sum(input, start, end, 0, 0, ct);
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
                    if (group.Reductions >= 2)
                    {
                        if (metric.Kind == AggregateKind.Count) state[i].AddSelectedCount(group.Count);
                        else state[i].AddDecimalReduction(group.Total, group.Count, memory);
                    }
                    else if (global) state[i].AddBatch(metric, batch, ct, memory);
                    else state[i].AddRange(metric, batch, start, end, ct, memory);
                }
            }
            QueryResources.Current.RecordMultiAggregate(end - start, (long)(end - start) * fusedMetrics);
            return true;
        }
        finally { memory.Release(scratch); }
    }
}
