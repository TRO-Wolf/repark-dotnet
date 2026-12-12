using System.Text.Json;
using Apache.Arrow;
using ParquetSharp;

namespace QEngine;

// Cost model only. A residual predicate always runs, even for a predicted miss.
internal static class ParquetSelectivity
{
    internal readonly record struct Interval(Int128 Low, Int128 High);

    internal static Dictionary<int, Interval>? Ranges(JsonElement? predicate, Schema schema,
        IReadOnlyDictionary<string, int> physical)
    {
        Dictionary<int, Interval>? ranges = null;
        if (predicate is { } expression) Visit(expression);
        return ranges;

        void Visit(JsonElement expr)
        {
            if (!expr.TryGetProperty("op", out var operation) ||
                !expr.TryGetProperty("left", out var left) || !expr.TryGetProperty("right", out var right)) return;
            string? op = operation.GetString();
            if (op == "and")
            {
                Visit(left);
                Visit(right);
                return;
            }
            // Never infer a required term from one arm of a disjunction.
            if (ParquetPruning.Comparison(op, left, right, schema, physical) is not { } term || term.Op == "ne") return;
            ranges ??= [];
            if (!ranges.TryGetValue(term.Index, out var range)) range = new(long.MinValue, long.MaxValue);
            Int128 bound = term.Bound;
            var low = term.Op switch { "gt" => bound + 1, "ge" or "eq" => bound, _ => range.Low };
            var high = term.Op switch { "lt" => bound - 1, "le" or "eq" => bound, _ => range.High };
            ranges[term.Index] = new(Int128.Max(low, range.Low), Int128.Min(high, range.High));
        }
    }

    internal static long Predict(Dictionary<int, Interval>? ranges, RowGroupMetaData group, long rows)
    {
        if (ranges is null) return rows;
        long predicted = rows;
        foreach (var (column, interval) in ranges)
        {
            if (ParquetPruning.Bounds(group, column) is not { } bounds) continue;
            var (min, max) = bounds;
            // Uniform integer/date distribution within a row group. Use the
            // tightest fraction alone to avoid multiplying correlated filters.
            Int128 width = (Int128)max - min + 1;
            Int128 overlap = Int128.Min(interval.High, max) - Int128.Max(interval.Low, min) + 1;
            long count = overlap <= 0 ? 1 : (long)((overlap * rows + width - 1) / width);
            predicted = Math.Min(predicted, count);
        }
        return predicted;
    }
}
