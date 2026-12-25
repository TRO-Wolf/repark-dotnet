using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private readonly record struct MaskedMetric(Metric Metric, bool? FlagValue, bool? SubsetValue);
    private readonly record struct MaskedState(int Members, Accumulator[] Totals);
    private readonly record struct FinishedMaskedState(int Key, MaskedState State);

    // A row selects any of up to 31 labeled groups by bit position. The optional
    // subset mask distinguishes out of those groups which see subsetValue=true;
    // the optional Boolean flag applies to all selected groups. Keys must arrive
    // in ascending order and the key, masks and flag cannot be null.
    private static Relation MaskedAggregate(JsonElement node, Relation input, EngineOptions options)
    {
        const string operation = "Masked aggregate";
        int key = Column("key");
        int mask = Column("mask");
        int subset = Column("subsetMask", optional: true);
        int flag = Column("flag", optional: true);
        if (input.Schema[key].DataType is not (Date32Type or Int32Type) ||
            input.Schema[mask].DataType is not Int32Type ||
            subset >= 0 && input.Schema[subset].DataType is not Int32Type ||
            flag >= 0 && input.Schema[flag].DataType is not BooleanType)
            throw new ArgumentException($"{operation} requires a Date32 or Int32 key, Int32 masks and a Boolean flag.");

        string[] labels = node.GetProperty("labels").EnumerateArray().Select(RequiredText).ToArray();
        if (labels.Length is < 1 or > 31 || labels.Distinct(StringComparer.Ordinal).Count() != labels.Length)
            throw new ArgumentException($"{operation} requires between 1 and 31 distinct group labels.");
        int allMembers = (int)((1U << labels.Length) - 1);
        var metrics = node.GetProperty("metrics").EnumerateArray().Select(definition =>
        {
            if (definition.TryGetProperty("expr", out _) || definition.TryGetProperty("orderExpr", out _))
                throw new ArgumentException($"{operation} aggregate arguments must be input column names.");
            bool? flagValue = Filter("flagValue", flag);
            bool? subsetValue = Filter("subsetValue", subset);
            int metricInput = Argument("column");
            int order = Argument("orderBy");
            var bound = BindMetric(definition, input.Schema, metricInput, order);
            if (bound.Kind is AggregateKind.CollectList or AggregateKind.CollectSet or
                AggregateKind.ApproxCountDistinct or AggregateKind.Median or AggregateKind.CountDistinct)
                throw new NotSupportedException($"{operation} does not support '{bound.Kind}' aggregates.");
            return new MaskedMetric(bound, flagValue, subsetValue);

            int Argument(string name) => definition.TryGetProperty(name, out var argument)
                ? Resolve(input.Schema, RequiredText(argument)) : -1;

            bool? Filter(string name, int column)
            {
                if (!definition.TryGetProperty(name, out var value)) return null;
                if (column < 0) throw new ArgumentException($"{operation} has a '{name}' filter without its input column.");
                return value.GetBoolean();
            }
        }).ToArray();
        var schema = OutputSchema(new[] { input.Schema[key],
            new Field(RequiredText(node.GetProperty("labelColumn")), StringType.Default, false) }
            .Concat(metrics.Select(metric => metric.Metric.Output)));
        long stateBytes = GroupStateBytes(metrics.Length);
        int completedStateTarget = options.MaxStateRows - Math.Min(labels.Length, options.MaxStateRows);
        return new Relation(schema, Read);

        int Column(string name, bool optional = false) => optional && !node.TryGetProperty(name, out _)
            ? -1 : Resolve(input.Schema, RequiredText(node.GetProperty(name)));

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount(operation);
            var states = new List<MaskedState>();
            var completed = new List<FinishedMaskedState>();
            long completedRows = 0, completedBytes = 0;
            int currentKey = 0, seenMembers = 0;
            bool started = false;

            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    int row = 0;
                    while (row < batch.Length)
                    {
                        row = Consume(batch, row);
                        if (row < batch.Length)
                            foreach (var result in Flush()) yield return result;
                    }
                }
            }
            FinishKey();
            foreach (var result in Flush()) yield return result;

            int Consume(RecordBatch batch, int row)
            {
                var keyArray = (PrimitiveArray<int>)batch.Column(key);
                var maskArray = (Int32Array)batch.Column(mask);
                var subsetArray = subset < 0 ? null : (Int32Array)batch.Column(subset);
                var flagArray = flag < 0 ? null : (BooleanArray)batch.Column(flag);
                if (keyArray.NullCount != 0 || maskArray.NullCount != 0 ||
                    subsetArray is { NullCount: not 0 } || flagArray is { NullCount: not 0 })
                    throw new ArgumentException($"{operation} key, masks and flag must be non-null.");
                var keys = keyArray.Values;
                var masks = maskArray.Values;
                var subsets = subsetArray is null ? default : subsetArray.Values;
                var flags = flagArray is null ? default : flagArray.ValueBuffer.Span;
                int flagOffset = flagArray?.Offset ?? 0;
                while (row < batch.Length)
                {
                    ct.ThrowIfCancellationRequested();
                    int group = keys[row];
                    if (started && group < currentKey)
                        throw new ArgumentException($"{operation} requires an ascending grouping key.");
                    if (!started || group != currentKey)
                    {
                        FinishKey();
                        // Bound the finished rows before retaining another key's state.
                        if (completed.Count > 0 && (completedRows >= options.BatchSize ||
                            completed.Count > completedStateTarget || completedBytes >= options.MaxMemoryBytes / 8 ||
                            stateBytes > memory.AvailableBytes))
                            return row;
                        currentKey = group;
                        started = true;
                    }
                    int included = masks[row];
                    int selected = subsets.IsEmpty ? 0 : subsets[row];
                    if ((included & ~allMembers) != 0 || (selected & ~included) != 0)
                        throw new ArgumentException($"{operation} masks contain bits outside their group membership.");
                    bool flagValue = !flags.IsEmpty && BitUtility.GetBit(flags, row + flagOffset);
                    int end = row + 1;
                    int limit = row + Math.Min(4096, batch.Length - row);
                    while (end < limit && keys[end] == group && masks[end] == included &&
                           (subsets.IsEmpty || subsets[end] == selected) &&
                           (flags.IsEmpty || BitUtility.GetBit(flags, end + flagOffset) == flagValue))
                        end++;

                    if (included != 0)
                    {
                        if (states.Count == 0) states.Add(NewState(allMembers));
                        // Start with one accumulator set per key. Copy only when
                        // different labeled groups need different updates.
                        for (int i = states.Count - 1; i >= 0; i--)
                        {
                            int stateIndex = i;
                            var state = states[i];
                            int active = state.Members & included;
                            if (active == 0) continue;
                            if (active != state.Members)
                            {
                                var next = NewState(active, state.Totals);
                                states[i] = state with { Members = state.Members & ~active };
                                state = next;
                                stateIndex = states.Count;
                                states.Add(state);
                            }
                            int present = active & selected;
                            if (present != 0 && present != active)
                            {
                                var next = NewState(present, state.Totals);
                                states[stateIndex] = state with { Members = active & ~present };
                                states.Add(next);
                                AddRun(next.Totals, subsetValue: true);
                            }
                            AddRun(state.Totals, present == active);
                        }
                        seenMembers |= included;
                    }
                    row = end;

                    void AddRun(Accumulator[] totals, bool subsetValue)
                    {
                        for (int i = 0; i < metrics.Length; i++)
                        {
                            var metric = metrics[i];
                            if ((metric.FlagValue is null || metric.FlagValue == flagValue) &&
                                (metric.SubsetValue is null || metric.SubsetValue == subsetValue))
                                totals[i].AddRange(metric.Metric, batch, row, end, ct, memory);
                        }
                    }
                }
                return row;
            }

            MaskedState NewState(int members, Accumulator[]? from = null)
            {
                GuardState(operation, (long)completed.Count + states.Count + 1, options);
                memory.Reserve(from is null ? stateBytes : StateSize(from));
                return new MaskedState(members, from is null ? new Accumulator[metrics.Length] : (Accumulator[])from.Clone());
            }

            long StateSize(Accumulator[] totals)
            {
                long size = stateBytes;
                for (int i = 0; i < metrics.Length; i++) size += totals[i].RetainedBytes(metrics[i].Metric);
                return size;
            }

            void FinishKey()
            {
                foreach (var state in states)
                {
                    int arrived = state.Members & seenMembers;
                    long size = StateSize(state.Totals);
                    if (arrived == 0) memory.Release(size);
                    else
                    {
                        completed.Add(new FinishedMaskedState(currentKey, state with { Members = arrived }));
                        completedRows += BitOperations.PopCount((uint)arrived);
                        completedBytes += size;
                    }
                }
                states.Clear();
                seenMembers = 0;
            }

            IEnumerable<RecordBatch> Flush()
            {
                foreach (var chunk in OutputRows().Chunk(options.BatchSize))
                {
                    ct.ThrowIfCancellationRequested();
                    yield return BuildBatch(schema, chunk.Length, (column, row) => column switch
                    {
                        0 => chunk[row].Key,
                        1 => labels[chunk[row].Label],
                        _ => chunk[row].Totals[column - 2].Finish(metrics[column - 2].Metric)
                    });
                }
                completed.Clear();
                memory.Release(completedBytes);
                completedRows = completedBytes = 0;
            }

            IEnumerable<(int Key, int Label, Accumulator[] Totals)> OutputRows()
            {
                foreach (var (group, state) in completed)
                    for (int remaining = state.Members; remaining != 0; remaining &= remaining - 1)
                        yield return (group, BitOperations.TrailingZeroCount((uint)remaining), state.Totals);
            }
        }
    }
}
