using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // DISTINCT applies to the complete source tuple even when a later projection
    // drops columns. Keep those columns in the sort so COUNT(*) retains that
    // multiplicity, including tuples with null components.
    internal static Relation? TryBindDistinctCount(JsonElement node, Func<JsonElement, Relation> bind,
        EngineOptions options)
    {
        if (!options.FuseDistinctCount) return null;
        var definitions = node.GetProperty("metrics").EnumerateArray().ToArray();
        if (node.GetProperty("keys").GetArrayLength() == 0 || definitions.Length == 0 ||
            definitions.Any(m => m.GetProperty("fn").GetString() != "count" ||
                m.TryGetProperty("column", out _) || m.TryGetProperty("expr", out _) ||
                m.TryGetProperty("orderBy", out _) || m.TryGetProperty("orderExpr", out _)))
            return null;

        var source = node.GetProperty("input");
        var projections = new Stack<JsonElement>();
        while (source.GetProperty("op").GetString() == "project")
        {
            var columns = source.GetProperty("columns");
            if (columns.EnumerateArray().Any(c => !c.TryGetProperty("expr", out var expression) ||
                expression.ValueKind != JsonValueKind.Object || !expression.TryGetProperty("col", out _) ||
                expression.EnumerateObject().Count() != 1))
                return null;
            projections.Push(columns);
            source = source.GetProperty("input");
        }
        if (source.GetProperty("op").GetString() != "distinct") return null;

        var input = bind(source.GetProperty("input"));
        var schema = input.Schema;
        var columnsToSource = Enumerable.Range(0, schema.FieldsList.Count).ToArray();
        foreach (var columns in projections)
        {
            var fields = new List<Field>();
            var mapped = new List<int>();
            foreach (var column in columns.EnumerateArray())
            {
                string name = column.GetProperty("name").GetString() ??
                    throw new ArgumentException("Expected a projection name.");
                int index = Resolve(schema, RequiredText(column.GetProperty("expr").GetProperty("col")));
                var field = schema[index];
                fields.Add(new Field(name, field.DataType, field.IsNullable, field.Metadata));
                mapped.Add(columnsToSource[index]);
            }
            schema = OutputSchema(fields);
            columnsToSource = mapped.ToArray();
        }
        var keys = KeyColumns(schema, node.GetProperty("keys"));
        if (input.Schema.FieldsList.Any(f => !ArrowValues.IsKeySupported(f.DataType)))
            throw new NotSupportedException("List/map key operations are not supported.");
        var groupKeys = keys.Select(i => columnsToSource[i]).ToArray();
        var output = OutputSchema(keys.Select(i => schema[i]).Concat(definitions.Select(m =>
            BindMetric(m, schema, -1, -1, grouped: true).Output)));
        bool integerPair = options.TypedDistinctCount && input.Schema.FieldsList.Count == 2 &&
            input.Schema.FieldsList.All(f => f.DataType is Int32Type or Int64Type);
        if (options.SpillDirectory is null && !integerPair)
        {
            // Binding the source can register scan reuse, deletes and join plans.
            // Preserve that binding exactly once on the generic fallback.
            var distinct = Distinct(input, options);
            foreach (var columns in projections) distinct = QueryEngine.Project(distinct, columns);
            return Aggregate(node, distinct, options);
        }
        var relation = options.SpillDirectory is null
            ? HashIntegerDistinctCount(input, groupKeys, output, options)
            : OrderedDistinctCount(input, groupKeys, output, options);
        return relation with
        {
            UniqueKey = keys.Length == 1 ? 0 : null,
            DistinctCount = integerPair && options.FilterDistinctCount
                ? new DistinctCountPlan(input, groupKeys, output, options) : null
        };
    }

    private readonly record struct DistinctCountGroup(GroupKey Key, long Count);

    private static Relation OrderedDistinctCount(Relation input, int[] groupKeys, Schema output,
        EngineOptions options)
    {
        if (input.Schema.FieldsList.Any(f => !ArrowValues.IsKeySupported(f.DataType)))
            throw new NotSupportedException("List/map key operations are not supported.");
        var tupleColumns = Enumerable.Range(0, input.Schema.FieldsList.Count).ToArray();
        var ordering = groupKeys.Distinct().Concat(tupleColumns.Except(groupKeys))
            .Select(i => new SortKey(i, false)).ToArray();
        if (options.TypedDistinctCount && input.Schema.FieldsList.Count == 2 &&
            input.Schema.FieldsList.All(f => f.DataType is Int32Type or Int64Type))
            return OrderedIntegerDistinctCount(input, groupKeys, output, ordering, options);
        var grouping = groupKeys.Select(i => new SortKey(i, false)).ToArray();
        return new Relation(output, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Distinct count");
            var completed = new List<DistinctCountGroup>();
            long completedBytes = 0, currentBytes = 0, previousBytes = 0;
            long inputRows = 0, uniqueRows = 0, count = 0;
            GroupKey current = default, previousTuple = default;
            bool haveGroup = false, havePrevious = false;
            var counted = new Relation(input.Schema, CountInput);
            try
            {
                foreach (var batch in SortDistinctTuples(counted, ordering, options, ct))
                {
                    using (batch)
                    {
                        for (int row = 0; row < batch.Length; row++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            bool newTuple = row == 0
                                ? !havePrevious || !GroupKey.Read(batch, row, tupleColumns).Equals(previousTuple)
                                : CompareRows(new RowRef(batch, row - 1), new RowRef(batch, row), ordering) != 0;
                            if (!newTuple) continue;
                            bool newGroup = !haveGroup || (row == 0
                                ? !GroupKey.Read(batch, row, groupKeys).Equals(current)
                                : CompareRows(new RowRef(batch, row - 1), new RowRef(batch, row), grouping) != 0);
                            if (newGroup)
                            {
                                if (haveGroup) Complete();
                                var key = GroupKey.Read(batch, row, groupKeys);
                                long nextBytes = checked(GroupStateBytes(0) + 16 + key.PayloadBytes);
                                long target = (memory.HeldBytes + memory.AvailableBytes) / 16;
                                if (completed.Count > 0 && (completed.Count >= options.BatchSize ||
                                    completed.Count >= options.MaxStateRows || completedBytes >= target ||
                                    nextBytes > memory.AvailableBytes))
                                    yield return Flush();
                                memory.Reserve(nextBytes);
                                currentBytes = nextBytes;
                                current = key;
                                haveGroup = true;
                                count = 0;
                            }
                            count = checked(count + 1);
                            uniqueRows = checked(uniqueRows + 1);
                        }
                        if (batch.Length > 0)
                        {
                            var last = GroupKey.Read(batch, batch.Length - 1, tupleColumns);
                            long nextBytes = checked(64 + last.PayloadBytes);
                            memory.Replace(previousBytes, nextBytes);
                            previousBytes = nextBytes;
                            previousTuple = last;
                            havePrevious = true;
                        }
                    }
                    // Do not retain completed groups while the sorter refills its pages.
                    if (completed.Count > 0) yield return Flush();
                }
                if (haveGroup)
                {
                    Complete();
                    yield return Flush();
                }
            }
            finally { resources.RecordDistinctCount(inputRows, uniqueRows); }

            IEnumerable<RecordBatch> CountInput(CancellationToken token)
            {
                foreach (var batch in input.Read(token))
                {
                    inputRows = checked(inputRows + batch.Length);
                    yield return batch;
                }
            }

            void Complete()
            {
                completed.Add(new DistinctCountGroup(current, count));
                completedBytes += currentBytes;
                currentBytes = 0;
                current = default;
                haveGroup = false;
            }

            RecordBatch Flush()
            {
                var result = BuildBatch(output, completed.Count, (column, row) =>
                    column < groupKeys.Length ? completed[row].Key[column] : completed[row].Count);
                completed.Clear();
                memory.Release(completedBytes);
                completedBytes = 0;
                return result;
            }
        }
    }
}
