using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;

namespace QEngine;

internal static class ParquetPruning
{
    // Return a group-level "may match" predicate only for expressions that cannot
    // throw during residual evaluation. Min/max describe the non-null population.
    internal static Func<RowGroupMetaData, bool>? Bind(JsonElement expr, Schema schema,
        IReadOnlyDictionary<string, int> physical)
    {
        if (BindTree(expr, schema, physical, false) is { } exact) return exact;
        // A supported necessary conjunct can prune even when another total
        // conjunct has no footer implementation (e.g. decimal comparisons).
        // Throwing expressions retain the original full residual evaluation.
        if (!expr.TryGetProperty("op", out var op) || op.GetString() != "and") return null;
        FilterKernel.BindChecked(expr, schema, true, out bool total);
        return total ? BindTree(expr, schema, physical, true) : null;
    }

    private static Func<RowGroupMetaData, bool>? BindTree(JsonElement expr, Schema schema,
        IReadOnlyDictionary<string, int> physical, bool partial)
    {
        if (expr.TryGetProperty("col", out _) || expr.TryGetProperty("lit", out _) ||
            !expr.TryGetProperty("op", out var operation)) return null;
        string? op = operation.GetString();
        if (op is "in" or "between")
        {
            if (IntegralPredicate.Bind(expr, schema) is not { } predicate ||
                !physical.TryGetValue(schema[predicate.Column].Name, out int column)) return null;
            return group => Bounds(group, column) is not { } bounds || predicate.MayMatch(bounds.Min, bounds.Max);
        }
        if (!expr.TryGetProperty("left", out var left) || !expr.TryGetProperty("right", out var right)) return null;
        if (op is "and" or "or")
        {
            var a = BindTree(left, schema, physical, partial);
            var b = BindTree(right, schema, physical, partial);
            if (a is null || b is null) return partial && op == "and" ? a ?? b : null;
            return op == "and" ? group => a(group) && b(group) : group => a(group) || b(group);
        }

        if (Comparison(op, left, right, schema, physical) is not { } term) return null;
        return group =>
        {
            if (Bounds(group, term.Index) is not { } bounds) return true;
            var (min, max) = bounds;
            long bound = term.Bound;
            return term.Op switch
            {
                "eq" => min <= bound && bound <= max,
                "ne" => min != bound || max != bound,
                "lt" => min < bound,
                "le" => min <= bound,
                "gt" => max > bound,
                "ge" => max >= bound,
                _ => true
            };
        };
    }

    internal readonly record struct Term(int Index, string Op, long Bound);

    internal static Term? Comparison(string? op, JsonElement left, JsonElement right, Schema schema,
        IReadOnlyDictionary<string, int> physical)
    {
        if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;
        if (!left.TryGetProperty("col", out var column))
        {
            if (!right.TryGetProperty("col", out column)) return null;
            (left, right) = (right, left);
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        }
        var name = column.GetString();
        if (left.GetPropertyCount() != 1 || right.GetPropertyCount() != 1 ||
            name is null || !physical.TryGetValue(name, out var index) ||
            !right.TryGetProperty("lit", out var literal)) return null;
        var type = schema.GetFieldByName(name).DataType;
        long bound;
        if (type is Date32Type && literal.ValueKind == JsonValueKind.Object &&
            literal.TryGetProperty("type", out var kind) && kind.GetString() == "date32" &&
            literal.TryGetProperty("days", out var days) && days.TryGetInt32(out int date))
            bound = date;
        else if (type is not (Int32Type or Int64Type) || literal.ValueKind != JsonValueKind.Number ||
                 !literal.TryGetInt64(out bound)) return null;

        return new(index, op, bound);
    }

    internal static (long Min, long Max)? Bounds(RowGroupMetaData group, int index)
    {
        using var chunk = group.GetColumnChunkMetaData(index);
        if (!chunk.IsStatsSet) return null;
        using var stats = chunk.Statistics;
        if (stats is null || !stats.HasMinMax) return null;
        return stats switch
        {
            Statistics<int> s when s.Min <= s.Max => (s.Min, s.Max),
            Statistics<long> s when s.Min <= s.Max => (s.Min, s.Max),
            _ => null
        };
    }
}
