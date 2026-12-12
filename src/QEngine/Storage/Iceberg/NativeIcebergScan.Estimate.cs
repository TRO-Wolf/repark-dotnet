using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine;

internal static partial class NativeIcebergScan
{
    internal sealed record Estimate(string TableUuid, long? SnapshotId, int SchemaId, string[] OutputColumns,
        int DataFiles, long DataBytes, long RecordCount, int DeleteFiles, long DeleteBytes, int[] PartitionSpecIds);

    internal static async Task<Estimate> EstimateAsync(IcebergTable table, IcebergScanPin pin, string[]? columns,
        JsonElement? predicate, long memoryLimit, CancellationToken token)
    {
        var schema = table.Metadata.Schemas.Single(s => s.SchemaId == pin.SchemaId);
        var fields = schema.Fields;
        var names = fields.Select(f => f.Name).ToHashSet(StringComparer.Ordinal);
        columns ??= fields.Select(f => f.Name).ToArray();
        if (columns.Length == 0 || columns.Any(c => !names.Contains(c)) || columns.Distinct().Count() != columns.Length)
            throw new ArgumentException("Expected distinct Iceberg projection columns present in the selected schema.");

        // Build the optional filter only from referenced fields. Unprojected complex columns need no Arrow conversion.
        var referenced = new HashSet<string>(StringComparer.Ordinal);
        if (predicate is { } expr) Collect(expr);
        if (!referenced.IsSubsetOf(names)) throw new ArgumentException("Unknown Iceberg filter column.");
        var selected = fields.Where(f => referenced.Contains(f.Name)).ToArray();
        var filterIds = IcebergFieldSelection.FilterFieldIds(schema, predicate);
        var filter = predicate is null ? null :
            BindFilePredicate(predicate, new PredicateBinding(selected, ScanSchema(selected, filterIds)));
        var specs = table.Metadata.PartitionSpecs.ToDictionary(s => s.SpecId);
        var matched = new SortedSet<int>();
        var deletes = new HashSet<string>(StringComparer.Ordinal);
        int count = 0;
        long bytes = 0, records = 0, deleteBytes = 0;
        var planner = new IcebergScanPlanner(new(MaxIndexBytes: Math.Min(memoryLimit, 64L << 20)));
        await foreach (var task in planner.PlanAsync(table, pin.SnapshotId, cancellationToken: token).ConfigureAwait(false))
        {
            var file = task.Data.DataFile;
            if (filter is not null && !filter(file, specs[task.SpecId])) continue;
            matched.Add(task.SpecId);
            count++;
            bytes = checked(bytes + file.FileSizeInBytes);
            records = checked(records + file.RecordCount);
            foreach (var entry in task.Deletes)
                if (deletes.Add(entry.DataFile.FilePath))
                    deleteBytes = checked(deleteBytes + entry.DataFile.FileSizeInBytes);
        }
        return new(pin.TableUuid, pin.SnapshotId, pin.SchemaId, columns, count, bytes, records,
            deletes.Count, deleteBytes, matched.ToArray());

        void Collect(JsonElement element)
        {
            if (element.ValueKind == JsonValueKind.Array)
                foreach (var child in element.EnumerateArray()) Collect(child);
            if (element.ValueKind != JsonValueKind.Object) return;
            if (element.TryGetProperty("col", out var name))
                referenced.Add(name.GetString() ?? throw new ArgumentException("Missing filter column name."));
            foreach (var property in element.EnumerateObject()) Collect(property.Value);
        }
    }

    // This is an inclusive projection. An unknown bound keeps the file and execution always applies the residual.
    private static Func<IcebergDataFile, IcebergPartitionSpec, bool>? BindFilePredicate(
        JsonElement? predicate, PredicateBinding binding)
    {
        if (predicate is not { ValueKind: JsonValueKind.Object } expr || !expr.TryGetProperty("op", out var operation))
            return null;
        string? op = operation.GetString();
        if (op is "and" or "or")
        {
            var left = BindFilePredicate(expr.GetProperty("left"), binding);
            var right = BindFilePredicate(expr.GetProperty("right"), binding);
            if (left is null || right is null) return op == "and" ? left ?? right : null;
            return op == "and" ? (f, s) => left(f, s) && right(f, s) : (f, s) => left(f, s) || right(f, s);
        }
        if (op is "between" or "in")
        {
            var column = expr.GetProperty("arg");
            if (!column.TryGetProperty("col", out _)) return null;
            var ids = binding.Ids;
            var sourceType = (binding.Field(column.GetProperty("col").GetString()) ??
                throw new ArgumentException("Unknown Iceberg filter column.")).Type.Name;
            if (op == "between")
            {
                var lower = ParquetPruning.Comparison("ge", column, expr.GetProperty("left"), binding.Schema, ids);
                var upper = ParquetPruning.Comparison("le", column, expr.GetProperty("right"), binding.Schema, ids);
                if (!lower.HasValue || !upper.HasValue) return null;
                var lo = new IcebergIntegralPredicate(lower.Value.Index, IcebergComparison.GreaterOrEqual, lower.Value.Bound, sourceType);
                var hi = new IcebergIntegralPredicate(upper.Value.Index, IcebergComparison.LessOrEqual, upper.Value.Bound, sourceType);
                return (f, s) => lo.MayMatch(f, s) && hi.MayMatch(f, s);
            }
            if (expr.GetProperty("args").GetArrayLength() > 1024) return null;
            var values = new HashSet<IcebergIntegralPredicate>();
            foreach (var argument in expr.GetProperty("args").EnumerateArray())
            {
                if (argument.TryGetProperty("lit", out var value) && value.ValueKind == JsonValueKind.Null) continue;
                if (ParquetPruning.Comparison("eq", column, argument, binding.Schema, ids) is not { } term) return null;
                values.Add(new(term.Index, IcebergComparison.Equal, term.Bound, sourceType));
            }
            return (f, s) => values.Any(v => v.MayMatch(f, s));
        }
        if (op == "eq" && expr.TryGetProperty("left", out var lhs) && expr.TryGetProperty("right", out var rhs))
        {
            if (lhs.TryGetProperty("lit", out _)) (lhs, rhs) = (rhs, lhs);
            if (lhs.TryGetProperty("col", out var name) && rhs.TryGetProperty("lit", out var literal) &&
                literal.ValueKind == JsonValueKind.String &&
                binding.Field(name.GetString()) is { Type.Name: "string" } field)
            {
                string value = literal.GetString()!;
                return (file, spec) => spec.Fields.All(partition =>
                    partition.SourceId != field.Id || partition.Transform != "identity" ||
                    !file.Partition.TryGetValue(partition.FieldId, out var bound) ||
                    (bound is not null && (bound is not string text || text == value)));
            }
        }
        var comparison = BindComparison(expr, binding);
        return comparison is null ? null : comparison.MayMatch;
    }
}
