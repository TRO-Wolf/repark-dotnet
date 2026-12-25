using System.Text.Json;
using QEngine.Iceberg;

namespace QEngine;

internal static partial class NativeIcebergScan
{
    internal static Relation BindForMutation(IcebergTable table, JsonElement predicate, EngineOptions options,
        Action<string> onFileSelected, bool includeRowLineage = false)
    {
        var pin = IcebergScanPin.Create(table);
        var fields = table.Metadata.CurrentSchema.Fields.ToArray();
        var binding = new PredicateBinding(fields, ScanSchema(fields, null));
        var candidates = BindMutationFilePredicate(predicate, binding, table.Metadata);
        HashSet<string>? required = includeRowLineage && table.Metadata.FormatVersion >= 3
            ? fields.Select(f => f.Name).Concat(["_row_id", "_last_updated_sequence_number"]).ToHashSet(StringComparer.Ordinal)
            : null;
        // The predicate selects whole files only. BindTask receives no predicate or comparison:
        // every row group and every survivor of a candidate must reach the mutation residual.
        var scan = Bind(table, pin, options, required: required, candidatePredicate: candidates, onFileSelected: onFileSelected);
        return new(scan.Schema, token => QueryResources.Execute(scan, options, token, null));
    }

    private static Func<IcebergDataFile, IcebergPartitionSpec, bool>? BindMutationFilePredicate(
        JsonElement expression, PredicateBinding binding, IcebergTableMetadata metadata)
    {
        if (expression.GetPropertyCount() == 1 && expression.TryGetProperty("lit", out var literal) &&
            literal.ValueKind is JsonValueKind.True or JsonValueKind.False)
            return (_, _) => literal.GetBoolean();
        if (!expression.TryGetProperty("op", out var operation)) return null;
        string? op = operation.GetString();
        if (op is "and" or "or" && expression.GetPropertyCount() == 3)
        {
            var left = BindMutationFilePredicate(expression.GetProperty("left"), binding, metadata);
            var right = BindMutationFilePredicate(expression.GetProperty("right"), binding, metadata);
            // In particular, do not extract a conjunct around a throwing cast/arithmetic residual.
            if (left is null || right is null) return null;
            return op == "and" ? (f, s) => left(f, s) && right(f, s) : (f, s) => left(f, s) || right(f, s);
        }

        if (op is "isnull" or "isnotnull" && expression.GetPropertyCount() == 2)
        {
            var arg = expression.GetProperty("arg");
            if (!DirectColumn(arg) || binding.Field(arg.GetProperty("col").GetString()) is not { } target ||
                target.Type.Name is "list" or "map" or "struct") return null;
            return (file, _) => MayMatchNull(file, target.Id, op == "isnull");
        }

        JsonElement column;
        JsonElement? literalValue = null;
        bool reversed = false;
        if (op is "in" or "between")
        {
            if (expression.GetPropertyCount() != (op == "in" ? 3 : 4)) return null;
            column = expression.GetProperty("arg");
            if (!DirectColumn(column)) return null;
            if (op == "in")
            {
                foreach (var choice in expression.GetProperty("args").EnumerateArray())
                    if (!DirectLiteral(choice)) return null;
            }
            else if (!DirectLiteral(expression.GetProperty("left")) || !DirectLiteral(expression.GetProperty("right")))
                return null;
        }
        else if (op is "eq" or "ne" or "lt" or "le" or "gt" or "ge" && expression.GetPropertyCount() == 3)
        {
            column = expression.GetProperty("left");
            var value = expression.GetProperty("right");
            reversed = DirectLiteral(column);
            if (reversed) (column, value) = (value, column);
            if (!DirectColumn(column) || !DirectLiteral(value)) return null;
            literalValue = value.GetProperty("lit");
        }
        else return null; // NOT and computed expressions require the full residual, including SQL UNKNOWN.

        if (binding.Field(column.GetProperty("col").GetString()) is not { } field) return null;
        int width = field.Type.Name switch
        {
            "int" or "date" => 4,
            "long" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns" => 8,
            _ => 0
        };
        bool isDecimal = field.Type.Name.StartsWith("decimal(", StringComparison.Ordinal);
        bool stableType = metadata.Schemas.All(schema => schema.FindField(field.Id) is not { } previous ||
            previous.Type.Name == field.Type.Name);
        // A historical partition was derived from its writer's source type. Retain the file
        // after promotion rather than project that old transform using the current type.
        if (!stableType) return null;
        var predicate = BindFilePredicate(expression, binding);
        if (literalValue is { } valueLiteral && field.Type.Name is "string" or "boolean")
            return BindByteBounds(field, valueLiteral, op!, reversed, predicate);
        if (predicate is null) return null;
        return (file, spec) =>
        {
            // Statistics from an older physical type or malformed bounds are unknown. The generic
            // integral projector accepts both widths; mutations require the bound's actual type.
            bool validBounds = file.LowerBounds is { } lower && file.UpperBounds is { } upper &&
                lower.TryGetValue(field.Id, out var lo) && upper.TryGetValue(field.Id, out var hi) &&
                ((width != 0 && lo.Length == width && hi.Length == width) ||
                 (isDecimal && lo.Length is > 0 and <= 16 && hi.Length is > 0 and <= 16));
            if (!validBounds) file = file with { LowerBounds = null, UpperBounds = null };
            return predicate(file, spec);
        };

        static bool DirectColumn(JsonElement value) => value.ValueKind == JsonValueKind.Object &&
            value.GetPropertyCount() == 1 && value.TryGetProperty("col", out _);
        static bool DirectLiteral(JsonElement value) => value.ValueKind == JsonValueKind.Object &&
            value.GetPropertyCount() == 1 && value.TryGetProperty("lit", out _);
    }
}
