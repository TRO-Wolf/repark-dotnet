using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

public static partial class QueryEngine
{
    internal static Relation Project(Relation input, JsonElement columns) =>
        TryProjectColumns(input, columns) ?? ProjectExpressions(input, columns);

    private static Relation ProjectExpressions(Relation input, JsonElement columns) =>
        Project(input, columns.EnumerateArray().Select(column => (
            column.GetProperty("name").GetString() ?? throw new ArgumentException("Expected a projection name."),
            ScalarExpression.BindCore(column.GetProperty("expr"), input.Schema, allowStruct: true))));

    // Plain aliases need no generator/window discovery or expression trees.
    // Discover only shape here: bind items in order and check duplicates last.
    private static Relation? TryProjectColumns(Relation input, JsonElement columns, bool rejectStar = false)
    {
        foreach (var column in columns.EnumerateArray())
        {
            if (column.ValueKind != JsonValueKind.Object ||
                !column.TryGetProperty("expr", out var expression) || expression.ValueKind != JsonValueKind.Object ||
                !expression.TryGetProperty("col", out _) || expression.TryGetProperty("lit", out _) ||
                expression.TryGetProperty("op", out _) || expression.TryGetProperty("window", out _) ||
                rejectStar && (column.TryGetProperty("star", out _) || expression.GetPropertyCount() != 1)) return null;
        }
        foreach (var field in input.Schema.FieldsList)
            if (!ArrowValues.IsSupported(field.DataType) && !ArrowValues.IsNested(field.DataType)) return null;

        var fields = new List<Field>(columns.GetArrayLength());
        var ordinals = new int[columns.GetArrayLength()];
        foreach (var column in columns.EnumerateArray())
        {
            string name = column.GetProperty("name").GetString() ?? throw new ArgumentException("Expected a projection name.");
            string source = column.GetProperty("expr").GetProperty("col").GetString() ??
                throw new ArgumentException("Expected a column name.");
            int index = input.Schema.GetFieldIndex(source, StringComparer.Ordinal);
            if (index < 0) throw new ArgumentException($"Unknown column '{source}'.");
            var field = input.Schema.GetFieldByIndex(index);
            ordinals[fields.Count] = index;
            fields.Add(new Field(name, field.DataType, field.IsNullable || field.DataType is NullType,
                field.HasMetadata ? NativeIcebergScan.StripVirtualMetadata(field.Metadata) : null));
        }
        return ProjectColumns(input, fields, ordinals);
    }

    private static Relation Project(Relation input, IEnumerable<(string Name, ScalarExpression Expr)> columns,
        ProjectSelectedDecimal[]? products = null)
    {
        var fields = new List<Field>();
        var expressions = new List<ScalarExpression>();
        foreach (var (name, expression) in columns)
        {
            IReadOnlyDictionary<string, string>? metadata = null;
            if (expression.Column >= 0)
            {
                var srcField = input.Schema.GetFieldByIndex(expression.Column);
                if (srcField.HasMetadata) metadata = NativeIcebergScan.StripVirtualMetadata(srcField.Metadata);
            }
            fields.Add(new Field(name, expression.Type, expression.Nullable, metadata));
            expressions.Add(expression);
        }
        if (expressions.All(expression => expression.Column >= 0))
            return ProjectColumns(input, fields, expressions.Select(expression => expression.Column).ToArray());
        EnsureUnique(fields);
        var schema = new Schema(fields, null);
        int key = input.UniqueKey is int sourceKey ? expressions.FindIndex(expr => expr.Column == sourceKey) : -1;
        var compute = products is null ? expressions.Select(expr => expr.CompileProjection()).ToArray() : null;
        bool containsView = expressions.Any(expr => expr.SharesInputBuffers);
        return new(schema, ct => Read(input, ct)) { UniqueKey = key >= 0 ? key : null };

        IEnumerable<RecordBatch> Read(Relation source, CancellationToken token)
        {
            foreach (var batch in source.Read(token))
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                yield return products is not null
                    ? ProjectDecimalArguments(schema, batch, products, token, owner: owner)
                    : BatchViews.Build(schema, batch.Length, i => compute![i](batch, token), containsView ? owner : null);
            }
        }
    }

    // Earlier arguments are valid only within this batch. BatchViews owns
    // all completed arrays, including when a later argument throws.
    internal static RecordBatch ProjectDecimalArguments(Schema schema, RecordBatch batch,
        IReadOnlyList<ProjectSelectedDecimal> projections, CancellationToken token,
        ReadOnlyMemory<int> positions = default, BatchOwner? owner = null)
    {
        var computed = new Decimal128Array[projections.Count];
        return BatchViews.Build(schema, batch.Length, i =>
        {
            if (i < batch.ColumnCount) return ArrowArrayFactory.SliceShared(batch.Column(i), 0, batch.Length);
            int slot = i - batch.ColumnCount;
            return computed[slot] = projections[slot](batch, token, positions.Span, computed.AsSpan(0, slot));
        }, owner);
    }

    internal static Relation ProjectColumns(Relation input, List<Field> fields, int[] ordinals)
    {
        EnsureUnique(fields);
        if (fields.Count == input.Schema.FieldsList.Count && ordinals.Select((ordinal, index) =>
                ordinal == index && fields[index].Name == input.Schema.GetFieldByIndex(index).Name).All(same => same))
            return input;

        var schema = new Schema(fields, null);
        int key = input.UniqueKey is int sourceKey ? System.Array.IndexOf(ordinals, sourceKey) : -1;
        var distinctCount = input.DistinctCount?.Project(schema, ordinals);
        if (distinctCount?.CanReduce == true) return distinctCount.Reduce();
        var source = input;
        // The delegate target carries query-local lineage. A computed projection,
        // filter or profiler wrapper has a different target and remains a boundary.
        if (input.Read.Target is ColumnProjection previous)
        {
            source = previous.Input;
            for (int i = 0; i < ordinals.Length; i++) ordinals[i] = previous.Ordinals[ordinals[i]];
        }
        var projection = new ColumnProjection(source, schema, ordinals);
        return new(schema, projection.Read)
        {
            UniqueKey = key >= 0 ? key : null,
            DistinctCount = distinctCount,
            ReadPayload = source.ReadPayload is { } readPayload ? (probe, ct) =>
                projection.Project(readPayload(probe with { Ordinal = ordinals[probe.Ordinal] }, ct), ct) : null,
            ReadProbe = source.ReadProbe is { } readProbe ? (probe, ct) =>
                projection.Project(readProbe(probe with { Ordinal = ordinals[probe.Ordinal] }, ct), ct) : null,
            // Views retain whole input buffers even after dropping fields.
            Estimate = input.Estimate,
            KeyRanges = source.KeyRanges is { } ranges
                ? (index, ct) => TransformRanges(ranges(ordinals[index], ct), schema, projection.Read, ct)
                : null
        };
    }

    private sealed class ColumnProjection(Relation input, Schema schema, int[] ordinals)
    {
        internal Relation Input { get; } = input;
        internal int[] Ordinals { get; } = ordinals;

        internal IEnumerable<RecordBatch> Read(CancellationToken token) => Read(Input, token);

        internal IEnumerable<RecordBatch> Read(Relation source, CancellationToken token) =>
            Project(source.Read(token), token);

        internal IEnumerable<RecordBatch> Project(IEnumerable<RecordBatch> batches, CancellationToken token)
        {
            foreach (var batch in batches)
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                yield return BatchViews.Build(schema, batch.Length,
                    i => ArrowArrayFactory.SliceShared(batch.Column(Ordinals[i]), 0, batch.Length), owner);
            }
        }
    }
}
