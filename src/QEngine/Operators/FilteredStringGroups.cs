using System.Buffers;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    // Feed the string group reducer source positions instead of copying a
    // nearly complete batch, including all decimal inputs, through a filter.
    internal static Relation? TryFilteredStringGroups(JsonElement node, Relation source, SelectIndices select,
        SelectionOutput? output, EngineOptions options)
    {
        if (!options.FuseFilteredAggregate || !options.FuseMultiAggregate || !options.BatchDecimalExpressions ||
            !options.CompactStringGroups || options.SpillDirectory is not null ||
            node.GetProperty("keys").GetArrayLength() is not (1 or 2)) return null;
        var input = output?.Schema ?? source.Schema;
        var keys = KeyColumns(input, node.GetProperty("keys"));
        if (keys.Any(i => input[i].DataType is not StringType)) return null;
        var definitions = node.GetProperty("metrics").EnumerateArray().ToArray();
        if (!definitions.Any(m => m.TryGetProperty("expr", out _)) || definitions.Any(m =>
            RequiredText(m.GetProperty("fn")) is not ("count" or "avg" or "sum") ||
            m.TryGetProperty("orderExpr", out _) || m.TryGetProperty("orderBy", out _))) return null;

        var fields = input.FieldsList.ToList();
        var names = fields.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        var projections = new List<ProjectSelectedDecimal>();
        var computed = new Dictionary<string, int>(StringComparer.Ordinal);
        var columns = new int[definitions.Length];
        for (int i = 0; i < definitions.Length; i++)
        {
            var metric = definitions[i];
            bool named = metric.TryGetProperty("column", out var column);
            if (!metric.TryGetProperty("expr", out var expression))
            {
                columns[i] = named ? Resolve(input, RequiredText(column)) : -1;
                continue;
            }
            if (named) return null;
            var argument = ScalarExpression.Bind(expression, input);
            if (argument.TryCompileSelectedProjection(expression, input, computed) is not { } project) return null;
            computed.TryAdd(expression.GetRawText(), projections.Count);
            projections.Add(project);
            columns[i] = fields.Count;
            string name = $"__arg_{fields.Count}";
            while (!names.Add(name)) name += "_";
            fields.Add(new Field(name, argument.Type, argument.Nullable));
        }
        var arguments = new Schema(fields, null);
        var metrics = definitions.Select((m, i) => BindMetric(m, arguments, columns[i], -1, grouped: true)).ToArray();
        if (metrics.Any(m => m.Kind != AggregateKind.Count && m.DecimalInput is null)) return null;
        var schema = OutputSchema(keys.Select(i => input[i]).Concat(metrics.Select(m => m.Output)));
        // SUM and AVG over one decimal column need the same exact total
        // and non-null count. Apply the output type and rounding only at emit.
        var states = new List<Metric>();
        var ordinals = new Dictionary<(int Input, bool Count), int>();
        var indexes = new int[metrics.Length];
        for (int i = 0; i < metrics.Length; i++)
        {
            var key = (metrics[i].Input, metrics[i].Kind == AggregateKind.Count);
            if (ordinals.TryAdd(key, states.Count)) states.Add(metrics[i]);
            indexes[i] = ordinals[key];
        }
        var reductions = states.ToArray();
        return new Relation(schema, Read) { UniqueKey = keys.Length == 1 ? 0 : null };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            var groups = new Dictionary<GroupKey, Accumulator[]>();
            foreach (var batch in source.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                ct.ThrowIfCancellationRequested();
                int[]? rows = ArrayPool<int>.Shared.Rent(batch.Length);
                try
                {
                    int count = select(batch, rows, ct);
                    QueryResources.Current.RecordFusedAggregate(batch.Length, count);
                    if (count == 0) continue;
                    long bytes = rows.LongLength * sizeof(int);
                    bool dense = count > batch.Length / 2 && rows[count - 1] - rows[0] + 1 != count &&
                        CanKeepPositions(batch, count, bytes, memory) && memory.TryReserve(bytes);
                    using var values = dense
                        ? output?.Slice(owner, 0, batch.Length) ?? owner.Slice(0, batch.Length)
                        : QueryEngine.MaterializeSelection(owner, rows, count, ct, output);
                    if (output is not null)
                        QueryResources.Current.RecordFilterNarrowing(batch.ColumnCount - values.ColumnCount,
                            values is ISourceView ? 0 : count);
                    if (dense) QueryResources.Current.RecordDenseSelection(count);
                    else
                    {
                        ArrayPool<int>.Shared.Return(rows);
                        rows = null;
                    }
                    var positions = rows.AsMemory(0, dense ? count : 0);
                    // Finish each argument in definition order before mutating
                    // any group. The aligned batch never leaves this scope.
                    var computedColumns = new Decimal128Array[projections.Count];
                    using var projected = BatchViews.Build(arguments, values.Length, i =>
                    {
                        if (i < values.ColumnCount) return ArrowArrayFactory.SliceShared(values.Column(i), 0, values.Length);
                        int slot = i - values.ColumnCount;
                        return computedColumns[slot] = projections[slot](values, ct, positions.Span, computedColumns.AsSpan(0, slot));
                    });
                    GroupStrings(projected, keys, reductions, groups, options, memory, ct, positions.Span);
                    if (dense) memory.Release(bytes);
                }
                finally
                {
                    if (rows is not null) ArrayPool<int>.Shared.Return(rows);
                }
            }
            foreach (var batch in EmitGroups(groups, keys.Length, metrics, schema, options.BatchSize, ct, indexes))
                yield return batch;
        }

        bool CanKeepPositions(RecordBatch batch, int count, long bytes, ResourceAccount memory)
        {
            // Allow for a new group and decimal widening on every row, both
            // string headers, alignment and the second key's reference array.
            // Each UTF-8 byte can produce at most one UTF-16 code unit.
            long worst = count * (GroupStateBytes(reductions.Length) + 128 + Accumulator.DecimalRetainedBytes * (long)reductions.Length);
            foreach (int key in keys)
                worst += 2L * ((StringArray)batch.Column(output?.SourceOrdinal(key) ?? key)).ValueBuffer.Length;
            return worst <= memory.AvailableBytes - bytes;
        }
    }
}
