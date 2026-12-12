using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

// Only literal predicates can be used to exclude physical row groups.
// Exclude casts and dynamic expressions even when the current batch is empty.
internal sealed class IntegralPredicate
{
    internal int Column { get; }
    internal long Lower { get; }
    internal long Upper { get; }
    internal bool HasNull { get; }
    internal long[]? Values { get; }

    private IntegralPredicate(int column, long lower, long upper, long[]? values = null, bool hasNull = false) =>
        (Column, Lower, Upper, Values, HasNull) = (column, lower, upper, values, hasNull);

    internal static IntegralPredicate? Bind(JsonElement node, Schema schema)
    {
        if (!node.TryGetProperty("arg", out var source) || source.GetPropertyCount() != 1 ||
            !source.TryGetProperty("col", out var name)) return null;
        int index = schema.GetFieldIndex(name.GetString(), StringComparer.Ordinal);
        if (index < 0 || schema[index].DataType is not (Int32Type or Int64Type or Date32Type)) return null;
        bool date = schema[index].DataType is Date32Type;
        string? op = node.GetProperty("op").GetString();
        if (op == "between")
        {
            if (!TryValue(node.GetProperty("left"), out var low) || !TryValue(node.GetProperty("right"), out var high))
                return null;
            return new(index, low, high);
        }
        if (op != "in") return null;
        var args = node.GetProperty("args");
        if (args.GetArrayLength() == 0) return null;
        var values = new List<long>();
        bool hasNull = false;
        foreach (var argument in args.EnumerateArray())
        {
            if (TryValue(argument, out var value)) values.Add(value);
            else if (argument.GetPropertyCount() == 1 && argument.TryGetProperty("lit", out var lit) &&
                     lit.ValueKind == JsonValueKind.Null) hasNull = true;
            else return null;
        }
        if (values.Count == 0) return null;
        values.Sort();
        return new(index, values[0], values[^1], values.ToArray(), hasNull);

        bool TryValue(JsonElement candidate, out long value)
        {
            value = 0;
            if (candidate.GetPropertyCount() != 1 || !candidate.TryGetProperty("lit", out var literal)) return false;
            if (!date) return literal.ValueKind == JsonValueKind.Number && literal.TryGetInt64(out value);
            if (literal.ValueKind != JsonValueKind.Object || !literal.TryGetProperty("type", out var kind) ||
                kind.GetString() != "date32" || !literal.TryGetProperty("days", out var days) ||
                !days.TryGetInt32(out int day)) return false;
            value = day;
            return true;
        }
    }

    internal bool MayMatch(long min, long max)
    {
        if (Lower > Upper || max < Lower || min > Upper) return false;
        if (Values is null) return true;
        int i = System.Array.BinarySearch(Values, min);
        return i >= 0 || ~i < Values.Length && Values[~i] <= max;
    }
}
