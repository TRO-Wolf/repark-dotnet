using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private readonly record struct FinishedGroup(GroupKey Key, Accumulator[] Totals);

    private static Relation OrderedAggregate(Relation input, int[] keys, Metric[] metrics, Schema outputSchema,
        EngineOptions options)
    {
        // Spill only the grouping columns and metric arguments. COUNT(*) has no input column.
        var used = keys.Concat(metrics.SelectMany(m => new[] { m.Input, m.Order }).Where(i => i >= 0)).Distinct().ToArray();
        var projected = ProjectAggregateInput(input, used);
        var positions = used.Select((column, i) => (column, i)).ToDictionary(p => p.column, p => p.i);
        var groupKeys = keys.Select(i => positions[i]).ToArray();
        var sortKeys = groupKeys.Select(i => new SortKey(i, false)).ToArray();
        var arguments = metrics.Select(m => m with
        {
            Input = m.Input < 0 ? -1 : positions[m.Input],
            Order = m.Order < 0 ? -1 : positions[m.Order]
        }).ToArray();
        // A primitive single key supports contiguous Arrow runs for exact
        // numeric reductions. Other keys and metrics take the row-major path.
        bool IsExactReduction(Metric metric) =>
            metric.Kind is AggregateKind.Sum or AggregateKind.Avg &&
            projected.Schema[metric.Input].DataType is Int32Type or Int64Type or Decimal128Type;
        bool useRuns = groupKeys.Length == 1 &&
            projected.Schema[groupKeys[0]].DataType is Int32Type or Int64Type or Date32Type or TimestampType or FloatType or DoubleType &&
            arguments.Any(IsExactReduction) &&
            arguments.All(m => m.Kind == AggregateKind.Count || IsExactReduction(m));
        bool adaptiveStrings = options.AdaptiveAggregation && CanUseStringGroupAggregate(projected.Schema, groupKeys, arguments);
        bool adaptive = options.AdaptiveAggregation && arguments.Length > 0 &&
            arguments.All(m => m.Kind is AggregateKind.Count or AggregateKind.Sum or AggregateKind.Avg);
        return new Relation(outputSchema, ct => adaptiveStrings
            ? AdaptiveStringGroupAggregate(projected, groupKeys, arguments, outputSchema, options, Reduce, ct)
            : adaptive
                ? AdaptiveAggregate(projected, groupKeys, arguments, outputSchema, options, Reduce, ct)
                : Reduce(projected, options, ct));

        IEnumerable<RecordBatch> Reduce(Relation source, EngineOptions limits, CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Ordered aggregate");
            // ProjectAggregateInput places distinct keys first, followed by
            // the SUM argument. Repeated grouping columns keep the generic path.
            if (limits.BatchDecimalExpressions && limits.MaxStateRows >= 64 && memory.AvailableBytes >= 1 << 20 &&
                groupKeys is [0, 1] && arguments is [{ Kind: AggregateKind.Sum, Input: 2, DecimalInput: not null }] &&
                source.Schema[0].DataType is Int32Type or Int64Type &&
                source.Schema[1].DataType is Int32Type or Int64Type)
            {
                var runs = new DecimalGroupRuns(source, outputSchema, limits, ct);
                foreach (var batch in runs.Read()) yield return batch;
                yield break;
            }
            var reductions = arguments;
            var reductionKeys = groupKeys;
            var ordering = sortKeys;
            bool checkOrder = false;
            int partialCapacity = PartialAggregateCapacity(source, groupKeys, arguments, limits, memory.AvailableBytes);
            bool extremes = limits.BatchDecimalExpressions && limits.PartialAggregation &&
                limits.MaxStateRows >= 1024 && limits.BatchSize >= 256 && memory.AvailableBytes >= 4L << 20 &&
                groupKeys is [0] && source.Schema[0].DataType is Int32Type or Int64Type &&
                arguments is [{ Input: 1, Kind: AggregateKind.Min or AggregateKind.Max, DecimalInput: not null }];
            using var sample = partialCapacity > 0 || extremes ? new AggregateInputSample(source, ct) : null;
            if (sample is not null)
            {
                source = sample.Input;
                // Sampling can materialize upstream resident groups. Size the
                // buffer again after those reservations become live.
                partialCapacity = PartialAggregateCapacity(source, groupKeys, arguments, limits, memory.AvailableBytes);
                if (extremes && sample.First is { } page && memory.AvailableBytes >= 4L << 20 &&
                    StartsInOrder(page.Column(0), ct))
                {
                    int capacity = Math.Min(2048, Math.Min(limits.BatchSize, limits.MaxStateRows));
                    source = DecimalExtremeRuns(source, arguments[0].Kind == AggregateKind.Min, capacity);
                    checkOrder = true;
                }
                else if (partialCapacity > 0 && sample.First is { } first && HasPartialAggregateRuns(first, groupKeys[0], arguments, ct))
                {
                    source = PartialAggregateRuns(source, groupKeys, arguments, partialCapacity,
                        limits.BatchDecimalExpressions, out reductions);
                    checkOrder = partialCapacity >= 64 && limits.MaxStateRows >= 1024;
                    reductionKeys = Enumerable.Range(0, groupKeys.Length).ToArray();
                    ordering = reductionKeys.Select(i => new SortKey(i, false)).ToArray();
                }
            }
            // Preserve run-rich partial aggregation. For scattered keys, reduce
            // matching decimal SUM/COUNT directly in typed runs instead of
            // boxing every input row for the general external sort.
            if (limits.BatchDecimalExpressions && limits.PartialAggregation && limits.FuseMultiAggregate &&
                limits.MaxStateRows >= 64 && memory.AvailableBytes >= 1 << 20 &&
                groupKeys is [0] && source.Schema[0].DataType is Int32Type or Int64Type &&
                reductions is [{ Input: 1, Order: < 0 }, { Input: 1, Order: < 0 }] &&
                source.Schema[1].DataType is Decimal128Type)
            {
                int count = reductions[0].Kind == AggregateKind.Count ? 0 : 1;
                if (reductions[count].Kind == AggregateKind.Count && reductions[1 - count].Kind == AggregateKind.Sum)
                {
                    var runs = new DecimalGroupRuns(source, outputSchema, limits, ct, count + 1);
                    foreach (var batch in runs.Read()) yield return batch;
                    yield break;
                }
            }

            var completed = new List<FinishedGroup>();
            long completedBytes = 0;
            GroupKey current = default;
            Accumulator[]? totals = null;
            // Equal sort keys retain their input order through every spill/merge pass.
            bool countPartialFallback = arguments is [{ Kind: AggregateKind.Count }];
            // Projected grouping columns form a prefix unless a key was
            // repeated. Only share a complete, verified prefix with the sort.
            var sharedKeys = CanGroupAdjacent(source.Schema, reductionKeys, reductions, limits) &&
                reductionKeys.Select((key, index) => key == index).All(same => same) ? reductionKeys : null;
            var sorted = checkOrder ? OrderPartialRuns(source, ordering, limits, ct, countPartialFallback)
                : CanSortUncombinedCount(source, reductionKeys, reductions, ordering, limits)
                    ? new IntegerPairSort(source, reductionKeys[0], limits, ct).Read().Select(batch => new ReductionPage(batch, false))
                    : ExternalSort(source, ordering, limits, ct, sharedKeys: sharedKeys).Select(batch => new ReductionPage(batch, false));
            foreach (var page in sorted)
            {
                var batch = page.Batch;
                if (page.Final)
                {
                    yield return FinishPartialPage(batch, outputSchema, ct);
                    continue;
                }
                using (batch)
                {
                    var singleKey = useRuns ? batch.Column(reductionKeys[0]) : null;
                    for (int row = 0; row < batch.Length;)
                    {
                        if (useRuns || (row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        // Compare adjacent Arrow values directly. A hot group spanning
                        // many rows only decodes a managed key at a page boundary.
                        var key = default(GroupKey);
                        bool newGroup;
                        if (row == 0)
                        {
                            key = GroupKey.Read(batch, row, reductionKeys);
                            newGroup = totals is null || !key.Equals(current);
                        }
                        else
                        {
                            newGroup = CompareRows(new RowRef(batch, row - 1), new RowRef(batch, row), ordering) != 0;
                            if (newGroup) key = GroupKey.Read(batch, row, reductionKeys);
                        }
                        if (newGroup)
                        {
                            if (totals is not null)
                            {
                                completed.Add(new FinishedGroup(current, totals));
                                completedBytes = memory.HeldBytes;
                                current = default;
                                totals = null;
                            }

                            long nextBytes = GroupStateBytes(reductions.Length) + key.PayloadBytes;
                            // Hand off completed rows before they crowd out the reducer
                            // or the next sort page. maxStateRows also bounds pending groups.
                            long outputTarget = (memory.HeldBytes + memory.AvailableBytes) / 16;
                            if (completed.Count > 0 && (completed.Count >= options.BatchSize ||
                                completed.Count >= limits.MaxStateRows || completedBytes >= outputTarget ||
                                nextBytes > memory.AvailableBytes))
                                yield return Flush();
                            memory.Reserve(nextBytes);
                            current = key;
                            totals = new Accumulator[reductions.Length];
                        }
                        if (useRuns)
                        {
                            int end = GroupRunEnd(singleKey, row, ct);
                            AddGroupRun(totals!, reductions, batch, row, end, ct, memory);
                            row = end;
                        }
                        else
                        {
                            for (int i = 0; i < reductions.Length; i++)
                                totals![i].Add(reductions[i], batch, row, memory);
                            row++;
                        }
                    }
                }

                // Release output buffering before the sorter loads its next merge page.
                if (completed.Count > 0) yield return Flush();
            }

            if (totals is not null)
            {
                completed.Add(new FinishedGroup(current, totals));
                completedBytes = memory.HeldBytes;
                current = default;
                totals = null;
                yield return Flush();
            }

            RecordBatch Flush()
            {
                long releasedItems = 0;
                foreach (var group in completed)
                    for (int i = 0; i < group.Totals.Length; i++)
                        releasedItems += group.Totals[i].CollectionItemCount();
                var result = BuildBatch(outputSchema, completed.Count, (column, row) =>
                {
                    var group = completed[row];
                    if (column < reductionKeys.Length) return group.Key[column];
                    int metric = column - reductionKeys.Length;
                    return group.Totals[metric].Finish(reductions[metric]);
                });
                completed = [];
                memory.Release(completedBytes);
                completedBytes = 0;
                if (releasedItems > 0) QueryResources.Current.ReleaseCollectionItems(releasedItems);
                return result;
            }
        }
    }

    private static bool CanSortUncombinedCount(Relation source, int[] keys, Metric[] reductions,
        SortKey[] ordering, EngineOptions limits) =>
        keys is [0] &&
        reductions is [{ Kind: AggregateKind.Count, Input: 1 }] &&
        source.Schema.FieldsList.Count == 2 &&
        source.Schema[0].DataType is Int32Type or Int64Type &&
        source.Schema[1].DataType is Int32Type or Int64Type &&
        NaturalOrder(ordering) &&
        HasPairSortBudget(limits);

    private static Relation ProjectAggregateInput(Relation input, int[] used)
    {
        if (used.Length == input.Schema.FieldsList.Count && used.Select((column, i) => column == i).All(same => same))
            return input;
        var schema = new Schema(used.Select(i => input.Schema[i]), null);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            foreach (var batch in input.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                ct.ThrowIfCancellationRequested();
                yield return BatchViews.Build(schema, batch.Length,
                    i => ArrowArrayFactory.SliceShared(batch.Column(used[i]), 0, batch.Length), owner);
            }
        }
    }
}
