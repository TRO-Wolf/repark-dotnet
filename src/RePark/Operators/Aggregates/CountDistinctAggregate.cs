using Apache.Arrow;
using Array = System.Array;

namespace QEngine;

internal static partial class RelationalOps
{
    private sealed record DistinctAggregateState(Accumulator[] Totals, HashSet<object> Values);

    private static Relation CountDistinctAggregate(Relation input, int[] keys, Metric[] metrics, Schema output,
        EngineOptions options)
    {
        var distinct = metrics.Where(metric => metric.Kind == AggregateKind.CountDistinct).ToArray();
        if (distinct.Select(metric => metric.Input).Distinct().Count() != 1)
            throw new ArgumentException("count_distinct currently supports one distinct input column per aggregate.");
        int valueColumn = distinct[0].Input;
        return new Relation(output, options.SpillDirectory is null ? ReadHash : ReadSpilled);

        IEnumerable<RecordBatch> ReadHash(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            using var memory = QueryResources.Current.MemoryAccount("Count distinct aggregate");
            var groups = new Dictionary<GroupKey, DistinctAggregateState>();
            long entries = 0;
            long groupBytes = GroupStateBytes(metrics.Length) + 128;
            if (keys.Length == 0)
            {
                memory.Reserve(groupBytes);
                groups.Add(default, new(new Accumulator[metrics.Length], new HashSet<object>(ArrowScalarEqualityComparer.Instance)));
            }
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        var key = keys.Length == 0 ? default : GroupKey.Read(batch, row, keys);
                        if (!groups.TryGetValue(key, out var state))
                        {
                            GuardState("Count distinct aggregate", groups.Count + entries + 1, options);
                            memory.Reserve(groupBytes + key.PayloadBytes);
                            state = new(new Accumulator[metrics.Length], new HashSet<object>(ArrowScalarEqualityComparer.Instance));
                            groups.Add(key, state);
                        }
                        var value = StructColumns.ReadPayload(batch.Column(valueColumn), row);
                        if (value is not null && !state.Values.Contains(value))
                        {
                            GuardState("Count distinct aggregate", groups.Count + entries + 1, options);
                            // Entry, bucket and resize slack, plus the retained
                            // scalar. Repeated aliases share this one set.
                            memory.Reserve(64 + RetainedSize.Scalar(value));
                            state.Values.Add(value);
                            entries++;
                        }
                        for (int metric = 0; metric < metrics.Length; metric++)
                            if (metrics[metric].Kind != AggregateKind.CountDistinct)
                                state.Totals[metric].Add(metrics[metric], batch, row, memory);
                    }
                }
            }
            foreach (var chunk in groups.Chunk(options.BatchSize))
            {
                ct.ThrowIfCancellationRequested();
                yield return BuildBatch(output, chunk.Length, (column, row) => column < keys.Length
                    ? chunk[row].Key[column]
                    : metrics[column - keys.Length].Kind == AggregateKind.CountDistinct
                        ? (long)chunk[row].Value.Values.Count
                        : chunk[row].Value.Totals[column - keys.Length].Finish(metrics[column - keys.Length]));
            }
        }

        IEnumerable<RecordBatch> ReadSpilled(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            var ordinary = metrics.Where(metric => metric.Kind != AggregateKind.CountDistinct).ToArray();
            // A single count already has the requested schema and owns its output.
            if (metrics.Length == 1)
            {
                foreach (var batch in SortedCountDistinct(input, keys, valueColumn, output, options, ct))
                    yield return batch;
                yield break;
            }
            var countSchema = OutputSchema(keys.Select(key => input.Schema[key]).Append(distinct[0].Output));
            if (ordinary.Length == 0)
            {
                foreach (var batch in SortedCountDistinct(input, keys, valueColumn, countSchema, options, ct))
                {
                    using (batch)
                        yield return BuildBatch(output, batch.Length, (column, row) => StructColumns.ReadPayload(
                            batch.Column(column < keys.Length ? column : keys.Length), row));
                }
                yield break;
            }

            // Sorting by the distinct value would change floating additions,
            // checked integer prefixes and min_by/max_by ties. Replay a single
            // charged source snapshot for the two independent reductions.
            var used = keys.Concat(metrics.SelectMany(metric => new[] { metric.Input, metric.Order })
                .Where(column => column >= 0)).Distinct().ToArray();
            var projected = ProjectAggregateInput(input, used);
            var positions = used.Select((column, index) => (column, index))
                .ToDictionary(pair => pair.column, pair => pair.index);
            var groupKeys = keys.Select(key => positions[key]).ToArray();
            var arguments = ordinary.Select(metric => metric with
            {
                Input = metric.Input < 0 ? -1 : positions[metric.Input],
                Order = metric.Order < 0 ? -1 : positions[metric.Order]
            }).ToArray();
            using var memory = QueryResources.Current.MemoryAccount("Count distinct replay");
            using var files = new SpillWorkspace(options.SpillDirectory!, projected.Schema, QueryResources.Current,
                "count-distinct");
            var source = files.Write(DistinctReplayPages(projected, options, memory, ct), ct);
            var replay = new Relation(projected.Schema, token => ReadDistinctReplay(source, memory, token));
            var reduction = Aggregate(replay, groupKeys, arguments, options with { AdaptiveAggregation = false });
            var summaries = files.Write(DistinctReplayPages(reduction, options, memory, ct), ct, reduction.Schema);
            using var cursor = new SortCursor(summaries, memory);
            cursor.Load(ct);
            var grouping = Enumerable.Range(0, keys.Length).Select(key => new SortKey(key, false)).ToArray();
            var counts = SortedCountDistinct(replay, groupKeys, positions[valueColumn], countSchema, options, ct);
            int[] ordinaryColumns = new int[metrics.Length];
            int next = keys.Length;
            for (int i = 0; i < metrics.Length; i++)
                ordinaryColumns[i] = metrics[i].Kind == AggregateKind.CountDistinct ? -1 : next++;
            var pending = new List<object?[]>();
            long pendingBytes = 0;
            foreach (var batch in counts)
            {
                using (batch)
                {
                    for (int row = 0; row < batch.Length; row++)
                    {
                        ct.ThrowIfCancellationRequested();
                        if (cursor.Batch is null || CompareRows(cursor.Current, new RowRef(batch, row), grouping) != 0)
                            throw new InvalidOperationException("Distinct and ordinary aggregate groups did not align.");
                        var values = new object?[output.FieldsList.Count];
                        for (int column = 0; column < values.Length; column++)
                            values[column] = column < keys.Length ? StructColumns.ReadPayload(batch.Column(column), row)
                                : ordinaryColumns[column - keys.Length] < 0
                                    ? ArrowValues.Get(batch.Column(keys.Length), row)
                                    : cursor.Current.Get(ordinaryColumns[column - keys.Length]);
                        long bytes = RetainedSize.Row(values) + 64;
                        if (pending.Count > 0 && (pending.Count >= options.BatchSize ||
                            pending.Count >= options.MaxStateRows || bytes > memory.AvailableBytes ||
                            pendingBytes >= (memory.AvailableBytes + memory.HeldBytes) / 16))
                            yield return Flush();
                        memory.Reserve(bytes);
                        pendingBytes += bytes;
                        pending.Add(values);
                        if (++cursor.Index == cursor.Batch.Length) cursor.Load(ct);
                    }
                }
                if (pending.Count > 0) yield return Flush();
            }
            if (cursor.Batch is not null)
                throw new InvalidOperationException("Ordinary aggregate contained unmatched groups.");

            RecordBatch Flush()
            {
                var result = BuildBatch(output, pending.Count, (column, row) => pending[row][column]);
                pending.Clear();
                memory.Release(pendingBytes);
                pendingBytes = 0;
                return result;
            }
        }
    }

    private static IEnumerable<SortPage> DistinctReplayPages(Relation input, EngineOptions options,
        ResourceAccount memory, CancellationToken ct)
    {
        long header = 256L + 192L * input.Schema.FieldsList.Count;
        foreach (var batch in input.Read(ct))
        {
            using (batch)
                for (int start = 0; start < batch.Length;)
                {
                    ct.ThrowIfCancellationRequested();
                    long target = Math.Max(1, memory.AvailableBytes / 8);
                    long bytes = header;
                    int end = start;
                    while (end < batch.Length && end - start < options.BatchSize)
                    {
                        long next = FrameRowBytes(RetainedSize.Row(batch, end));
                        if (end > start && next > target - bytes) break;
                        bytes = checked(bytes + next);
                        end++;
                    }
                    memory.Reserve(bytes);
                    try
                    {
                        yield return new(BuildBatch(input.Schema, end - start,
                            (column, row) => StructColumns.ReadPayload(batch.Column(column), start + row)), bytes);
                    }
                    finally { memory.Release(bytes); }
                    start = end;
                }
        }
    }

    private static IEnumerable<RecordBatch> ReadDistinctReplay(SortRun run, ResourceAccount memory,
        CancellationToken ct)
    {
        memory.Reserve(run.MaxFrameBytes);
        try
        {
            using var reader = OpenRun(run);
            while (reader.ReadNextRecordBatch() is { } batch)
            {
                if (ct.IsCancellationRequested) { batch.Dispose(); ct.ThrowIfCancellationRequested(); }
                yield return batch;
            }
        }
        finally { memory.Release(run.MaxFrameBytes); }
    }

    private static IEnumerable<RecordBatch> SortedCountDistinct(Relation input, int[] keys, int value,
        Schema output, EngineOptions options, CancellationToken ct)
    {
        var used = keys.Append(value).Distinct().ToArray();
        var projected = ProjectAggregateInput(input, used);
        var groupKeys = keys.Select(key => Array.IndexOf(used, key)).ToArray();
        int argument = Array.IndexOf(used, value);
        var ordering = groupKeys.Append(argument).Distinct().Select(key => new SortKey(key, false)).ToArray();
        var grouping = groupKeys.Select(key => new SortKey(key, false)).ToArray();
        using var memory = QueryResources.Current.MemoryAccount("Sorted count distinct");
        var completed = new List<DistinctCountGroup>();
        long completedBytes = 0, currentBytes = 0, previousBytes = 0;
        GroupKey current = default;
        object? previous = null;
        bool haveGroup = false;
        long count = 0;
        foreach (var batch in ExternalSort(projected, ordering, options, ct))
        {
            using (batch)
            {
                for (int row = 0; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    // Within a sorted page only group boundaries need a managed key.
                    // Compare the first row with the key retained from the prior page.
                    var key = default(GroupKey);
                    bool newGroup = !haveGroup;
                    if (groupKeys.Length != 0)
                    {
                        if (row == 0)
                        {
                            key = GroupKey.Read(batch, row, groupKeys);
                            newGroup = !haveGroup || !key.Equals(current);
                        }
                        else
                        {
                            newGroup = CompareRows(new RowRef(batch, row - 1), new RowRef(batch, row), grouping) != 0;
                            if (newGroup) key = GroupKey.Read(batch, row, groupKeys);
                        }
                    }
                    if (newGroup)
                    {
                        if (haveGroup) Complete();
                        long bytes = GroupStateBytes(0) + 16 + key.PayloadBytes;
                        if (completed.Count > 0 && (completed.Count >= options.BatchSize ||
                            completed.Count >= options.MaxStateRows || bytes > memory.AvailableBytes ||
                            completedBytes >= (memory.HeldBytes + memory.AvailableBytes) / 16))
                            yield return Flush();
                        memory.Reserve(bytes);
                        currentBytes = bytes;
                        current = key;
                        haveGroup = true;
                    }
                    var candidate = StructColumns.ReadPayload(batch.Column(argument), row);
                    if (candidate is null || previous is not null && ArrowValues.Compare(previous, candidate) == 0)
                        continue;
                    memory.Replace(previousBytes, RetainedSize.Scalar(candidate));
                    previousBytes = RetainedSize.Scalar(candidate);
                    previous = candidate;
                    count = checked(count + 1);
                }
            }
            if (completed.Count > 0) yield return Flush();
        }
        if (haveGroup) Complete();
        else if (keys.Length == 0)
        {
            memory.Reserve(GroupStateBytes(0) + 16);
            currentBytes = GroupStateBytes(0) + 16;
            Complete();
        }
        if (completed.Count > 0) yield return Flush();

        void Complete()
        {
            completed.Add(new(current, count));
            completedBytes += currentBytes;
            currentBytes = 0;
            current = default;
            count = 0;
            haveGroup = false;
            previous = null;
            memory.Release(previousBytes);
            previousBytes = 0;
        }

        RecordBatch Flush()
        {
            var result = BuildBatch(output, completed.Count, (column, row) => column < keys.Length
                ? completed[row].Key[column] : completed[row].Count);
            completed.Clear();
            memory.Release(completedBytes);
            completedBytes = 0;
            return result;
        }
    }
}
