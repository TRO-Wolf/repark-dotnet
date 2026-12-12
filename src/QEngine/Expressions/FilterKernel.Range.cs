using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class FilterKernel
{
    private static EvaluateMask? NumericRangeMask(JsonElement node, Schema schema)
    {
        if (!node.TryGetProperty("op", out var operation) || operation.GetString() != "and") return null;
        if (!TryDateBound(node.GetProperty("left"), schema, out int leftIndex, out long left, out bool leftLower) ||
            !TryDateBound(node.GetProperty("right"), schema, out int rightIndex, out long right, out bool rightLower) ||
            leftIndex != rightIndex || leftLower == rightLower) return null;
        long lower = leftLower ? left : right, upper = leftLower ? right : left;
        if (lower > upper || lower > int.MaxValue || upper < int.MinValue)
            return ConstantNumericMask(leftIndex, false);
        int minimum = (int)lower, maximum = (int)upper;
        var minVector = new Vector<int>(minimum);
        var maxVector = new Vector<int>(maximum);
        return (batch, start, length) => CompareDateRange((Date32Array)batch.Column(leftIndex), start, length,
            minimum, maximum, minVector, maxVector);
    }

    private static bool TryDateBound(JsonElement node, Schema schema, out int index, out long boundary, out bool lower)
    {
        index = -1;
        boundary = 0;
        lower = false;
        if (!node.TryGetProperty("op", out var operation)) return false;
        string? op = operation.GetString();
        if (op is not ("lt" or "le" or "gt" or "ge")) return false;
        var left = node.GetProperty("left");
        var right = node.GetProperty("right");
        if (!left.TryGetProperty("col", out var column))
        {
            (left, right) = (right, left);
            if (!left.TryGetProperty("col", out column)) return false;
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", _ => "le" };
        }
        index = schema.GetFieldIndex(column.GetString(), StringComparer.Ordinal);
        if (index < 0 || schema[index].DataType is not Date32Type ||
            !right.TryGetProperty("lit", out var literal) || literal.ValueKind != JsonValueKind.Object ||
            !literal.TryGetProperty("type", out var type) || type.GetString() != "date32" ||
            !literal.TryGetProperty("days", out var days) || !days.TryGetInt32(out int day)) return false;
        lower = op is "gt" or "ge";
        // Widen before normalizing exclusive bounds: limits can describe an empty range.
        boundary = (long)day + (op == "gt" ? 1 : op == "lt" ? -1 : 0);
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth CompareDateRange(Date32Array array, int start, int length, int minimum, int maximum,
        Vector<int> minVector, Vector<int> maxVector)
    {
        ulong valid = Validity(array, start, length);
        if (valid == 0) return default;
        var values = array.Values.Slice(start, length);
        ulong matches = 0;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int width = Vector<int>.Count;
            ref int first = ref MemoryMarshal.GetReference(values);
            for (; i <= length - width; i += width)
            {
                var value = Vector.LoadUnsafe(ref first, (nuint)i);
                var mask = Vector.GreaterThanOrEqual(value, minVector) & Vector.LessThanOrEqual(value, maxVector);
                matches |= NumericLaneBits(mask) << i;
            }
        }
        for (; i < length; i++)
            if (values[i] >= minimum && values[i] <= maximum) matches |= 1UL << i;
        return new(matches & valid, ~matches & valid);
    }
}
