using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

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

    // A left-associated conjunction can narrow the input before two inclusive
    // bounds on the same decimal column. Read each surviving coefficient once.
    private static bool TryDecimalRange(JsonElement node, Schema schema,
        out (JsonElement Prefix, int Index, Int128 Minimum, Int128 Maximum) range)
    {
        range = default;
        var left = node.GetProperty("left");
        if (!left.TryGetProperty("op", out var op) || op.GetString() != "and" ||
            !Bound(node.GetProperty("right"), out int index, out var last, out bool lastLower) ||
            !Bound(left.GetProperty("right"), out int other, out var first, out bool firstLower) ||
            index != other || firstLower == lastLower) return false;
        range = (left.GetProperty("left"), index, firstLower ? first : last, firstLower ? last : first);
        return true;

        bool Bound(JsonElement term, out int column, out Int128 value, out bool lower)
        {
            column = -1;
            value = 0;
            lower = false;
            if (!term.TryGetProperty("op", out var operation) || operation.GetString() is not ("ge" or "le") ||
                !term.GetProperty("left").TryGetProperty("col", out var name) ||
                !term.GetProperty("right").TryGetProperty("lit", out var literal)) return false;
            lower = operation.GetString() == "ge";
            column = schema.GetFieldIndex(name.GetString(), StringComparer.Ordinal);
            return column >= 0 && schema[column].DataType is Decimal128Type type && DecimalMath.Supported(type) &&
                TryNumericDecimalLiteral(literal, out value, out int scale) && scale == type.Scale;
        }
    }

    private static EvaluateMask DecimalRangeMask(EvaluateMask prefix, int index, Int128 minimum, Int128 maximum)
    {
        if (minimum > maximum) return Combine("and", prefix, ConstantNumericMask(index, false));
        UInt128 width = unchecked((UInt128)(maximum - minimum));
        return (batch, start, length) =>
        {
            var prior = prefix(batch, start, length);
            if (prior.False == LowBits(length)) return prior;
            return CompareDecimalRange((Decimal128Array)batch.Column(index), start, length, minimum, width, prior);
        };
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth CompareDecimalRange(Decimal128Array array, int start, int length, Int128 minimum,
        UInt128 width, Truth prior)
    {
        // Unknown AND false is false, so a null in the prefix must still be tested.
        ulong valid = Validity(array, start, length) & ~prior.False;
        if (valid == 0) return new(0, prior.False);
        var bytes = array.Data.Buffers[1].Span.Slice((array.Offset + start) * 16, length * 16);
        ulong matches = 0;
        for (ulong remaining = valid; remaining != 0; remaining &= remaining - 1)
        {
            int i = BitOperations.TrailingZeroCount(remaining);
            Int128 value = BinaryPrimitives.ReadInt128LittleEndian(bytes.Slice(i * 16, 16));
            // Modular distance also handles intervals wider than Int128.MaxValue.
            bool inside = unchecked((UInt128)(value - minimum)) <= width;
            matches |= (inside ? 1UL : 0UL) << i;
        }
        return new(prior.True & matches, prior.False | (valid & ~matches));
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
