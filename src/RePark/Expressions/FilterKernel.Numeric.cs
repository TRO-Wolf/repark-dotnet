using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class FilterKernel
{
    private static EvaluateMask? NumericMask(JsonElement node, Schema schema, EvaluateMask? andLeft = null)
    {
        if (!node.TryGetProperty("op", out var operation)) return null;
        string? op = operation.GetString();
        if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;
        var left = node.GetProperty("left");
        var right = node.GetProperty("right");
        if (!left.TryGetProperty("col", out var column))
        {
            (left, right) = (right, left);
            if (!left.TryGetProperty("col", out column)) return null;
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        }
        int index = schema.GetFieldIndex(column.GetString(), StringComparer.Ordinal);
        if (index < 0) return null;
        if (andLeft is not null && (schema[index].DataType is not Decimal128Type || right.TryGetProperty("col", out _)))
            return null;
        var comparison = op switch
        {
            "eq" => Comparison.Eq, "ne" => Comparison.Ne, "lt" => Comparison.Lt,
            "le" => Comparison.Le, "gt" => Comparison.Gt, _ => Comparison.Ge
        };
        if (right.TryGetProperty("col", out var otherColumn))
        {
            int otherIndex = schema.GetFieldIndex(otherColumn.GetString(), StringComparer.Ordinal);
            if (otherIndex < 0) return null;
            return (schema[index].DataType, schema[otherIndex].DataType) switch
            {
                (Date32Type, Date32Type) or (Int32Type, Int32Type) => IntegralColumns<int>(index, otherIndex, comparison),
                (Int64Type, Int64Type) => IntegralColumns<long>(index, otherIndex, comparison),
                (DoubleType, DoubleType) => FloatingColumns<double>(index, otherIndex, comparison),
                (FloatType, FloatType) => FloatingColumns<float>(index, otherIndex, comparison),
                _ => null
            };
        }
        if (!right.TryGetProperty("lit", out var literal)) return null;
        if (schema[index].DataType is Date32Type && literal.ValueKind == JsonValueKind.Object &&
            literal.TryGetProperty("type", out var dateType) && dateType.GetString() == "date32" &&
            literal.TryGetProperty("days", out var days) && days.TryGetInt32(out int day))
            return Integral(index, day, comparison);
        if (schema[index].DataType is DoubleType && TryFloatingLiteral(literal, out double dLit))
            return FloatingLiteral(index, dLit, comparison);
        if (schema[index].DataType is FloatType && TryFloat32Literal(literal, out float fLit))
            return FloatingLiteral(index, fLit, comparison);

        if (schema[index].DataType is not Decimal128Type type || !DecimalMath.Supported(type) ||
            !TryNumericDecimalLiteral(literal, out var coefficient, out int scale)) return null;

        // Align the constant once, rather than multiplying coefficients for every row.
        // A fractional boundary becomes floor(boundary) with an adjusted comparison;
        // this is exact for negative values too, and never rounds a decimal literal.
        BigInteger boundary = (BigInteger)coefficient;
        if (scale <= type.Scale) boundary *= BigInteger.Pow(10, type.Scale - scale);
        else
        {
            boundary = BigInteger.DivRem(boundary, BigInteger.Pow(10, scale - type.Scale), out var remainder);
            if (!remainder.IsZero)
            {
                if (comparison is Comparison.Eq or Comparison.Ne)
                    return Constant(comparison == Comparison.Ne);
                if (remainder.Sign < 0) boundary--;
                comparison = comparison is Comparison.Lt or Comparison.Le ? Comparison.Le : Comparison.Gt;
            }
        }
        if (boundary < (BigInteger)Int128.MinValue)
            return Constant(comparison is Comparison.Ne or Comparison.Gt or Comparison.Ge);
        if (boundary > (BigInteger)Int128.MaxValue)
            return Constant(comparison is Comparison.Ne or Comparison.Lt or Comparison.Le);
        return DecimalMask(index, (Int128)boundary, comparison, andLeft);

        EvaluateMask Constant(bool value)
        {
            var mask = ConstantNumericMask(index, value);
            return andLeft is null ? mask : Combine("and", andLeft, mask);
        }
    }

    private static EvaluateMask IntegralColumns<T>(int left, int right, Comparison comparison)
        where T : unmanaged, IBinaryInteger<T> =>
        (batch, start, length) => CompareColumns((PrimitiveArray<T>)batch.Column(left),
            (PrimitiveArray<T>)batch.Column(right), start, length, comparison);

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth CompareColumns<T>(PrimitiveArray<T> left, PrimitiveArray<T> right, int start, int length,
        Comparison comparison) where T : unmanaged, IBinaryInteger<T>
    {
        ulong valid = Validity(left, start, length) & Validity(right, start, length);
        if (valid == 0) return default;
        // Values already accounts for each array's independent Arrow slice offset.
        var leftValues = left.Values.Slice(start, length);
        var rightValues = right.Values.Slice(start, length);
        ulong matches = 0;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int width = Vector<T>.Count;
            ref T leftFirst = ref MemoryMarshal.GetReference(leftValues);
            ref T rightFirst = ref MemoryMarshal.GetReference(rightValues);
            for (; i <= length - width; i += width)
            {
                var l = Vector.LoadUnsafe(ref leftFirst, (nuint)i);
                var r = Vector.LoadUnsafe(ref rightFirst, (nuint)i);
                var mask = comparison switch
                {
                    Comparison.Eq => Vector.Equals(l, r), Comparison.Ne => ~Vector.Equals(l, r),
                    Comparison.Lt => Vector.LessThan(l, r), Comparison.Le => Vector.LessThanOrEqual(l, r),
                    Comparison.Gt => Vector.GreaterThan(l, r), _ => Vector.GreaterThanOrEqual(l, r)
                };
                matches |= NumericLaneBits(mask) << i;
            }
        }
        for (; i < length; i++)
        {
            T l = leftValues[i], r = rightValues[i];
            bool match = comparison switch
            {
                Comparison.Eq => l == r, Comparison.Ne => l != r, Comparison.Lt => l < r,
                Comparison.Le => l <= r, Comparison.Gt => l > r, _ => l >= r
            };
            if (match) matches |= 1UL << i;
        }
        return new(matches & valid, ~matches & valid);
    }

    private static bool TryNumericDecimalLiteral(JsonElement literal, out Int128 coefficient, out int scale)
    {
        coefficient = 0;
        scale = 0;
        if (literal.ValueKind == JsonValueKind.Number && literal.TryGetInt64(out long integer))
        {
            coefficient = integer;
            return true;
        }
        if (literal.ValueKind != JsonValueKind.Object || !literal.TryGetProperty("type", out var kind) ||
            kind.GetString() != "decimal128" || !literal.TryGetProperty("precision", out var precisionNode) ||
            !precisionNode.TryGetInt32(out int precision) || precision is < 1 or > 38 ||
            !literal.TryGetProperty("scale", out var scaleNode) || !scaleNode.TryGetInt32(out scale) ||
            scale < 0 || scale > precision || !literal.TryGetProperty("unscaled", out var unscaled) ||
            unscaled.ValueKind != JsonValueKind.String) return false;
        string? raw = unscaled.GetString();
        return raw is { Length: <= 39 } &&
            Int128.TryParse(raw, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out coefficient) &&
            BigInteger.Abs((BigInteger)coefficient) < BigInteger.Pow(10, precision);
    }

    private static EvaluateMask ConstantNumericMask(int index, bool matches) => (batch, start, length) =>
    {
        ulong valid = Validity(batch.Column(index), start, length);
        return matches ? new(valid, 0) : new(0, valid);
    };

    private static EvaluateMask DecimalMask(int index, Int128 literal, Comparison comparison, EvaluateMask? andLeft)
    {
        Span<long> words = stackalloc long[Vector<long>.Count];
        Span<long> biases = stackalloc long[Vector<long>.Count];
        for (int i = 0; i < words.Length; i += 2)
        {
            words[i] = unchecked((long)literal);
            words[i + 1] = (long)(literal >> 64);
            biases[i] = long.MinValue;
            biases[i + 1] = 0;
        }
        var broadcast = new Vector<long>(words);
        var lowBias = new Vector<long>(biases);
        if (andLeft is null)
            return (batch, start, length) => CompareDecimal((Decimal128Array)batch.Column(index), start, length,
                literal, broadcast, lowBias, comparison, ulong.MaxValue);
        return (batch, start, length) =>
        {
            var left = andLeft(batch, start, length);
            if (left.False == LowBits(length)) return left;
            // Only false can skip the right side. Unknown AND false is false.
            var right = CompareDecimal((Decimal128Array)batch.Column(index), start, length,
                literal, broadcast, lowBias, comparison, ~left.False);
            return new(left.True & right.True, left.False | right.False);
        };
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth CompareDecimal(Decimal128Array array, int start, int length, Int128 literal,
        Vector<long> broadcast, Vector<long> lowBias, Comparison comparison, ulong candidates)
    {
        ulong valid = Validity(array, start, length) & candidates;
        if (valid == 0) return default;
        var bytes = array.Data.Buffers[1].Span.Slice((array.Offset + start) * 16, length * 16);
        ulong matches = 0;
        int i = 0;
        if (Vector.IsHardwareAccelerated && BitConverter.IsLittleEndian && BitOperations.PopCount(valid) * 4 > length)
        {
            var words = MemoryMarshal.Cast<byte, long>(bytes);
            ref long first = ref MemoryMarshal.GetReference(words);
            int width = Vector<long>.Count / 2;
            var biasedLiteral = broadcast ^ lowBias;
            for (; i <= length - width; i += width)
            {
                var value = Vector.LoadUnsafe(ref first, (nuint)(i * 2));
                ulong equalWords = NumericLaneBits(Vector.Equals(value, broadcast));
                ulong equal = PackDecimalPairs((equalWords >> 1) & equalWords);
                ulong selected;
                if (comparison is Comparison.Eq or Comparison.Ne)
                    selected = comparison == Comparison.Eq ? equal : ~equal;
                else
                {
                    // Each coefficient is a low unsigned word followed by a signed high
                    // word. Bias only the low words so one signed SIMD comparison handles
                    // both, then combine the word masks into lexicographic Int128 order.
                    ulong lessWords = NumericLaneBits(Vector.LessThan(value ^ lowBias, biasedLiteral));
                    ulong less = PackDecimalPairs((lessWords >> 1) | ((equalWords >> 1) & lessWords));
                    selected = comparison switch
                    {
                        Comparison.Lt => less, Comparison.Le => less | equal,
                        Comparison.Gt => ~(less | equal), _ => ~less
                    };
                }
                matches |= (selected & LowBits(width)) << i;
            }
        }
        // Walk only the surviving positions, including any vector tail.
        ulong remaining = i == length ? 0 : valid & (ulong.MaxValue << i);
        while (remaining != 0)
        {
            i = BitOperations.TrailingZeroCount(remaining);
            remaining &= remaining - 1;
            Int128 value = BinaryPrimitives.ReadInt128LittleEndian(bytes.Slice(i * 16, 16));
            bool match = comparison switch
            {
                Comparison.Eq => value == literal, Comparison.Ne => value != literal,
                Comparison.Lt => value < literal, Comparison.Le => value <= literal,
                Comparison.Gt => value > literal, _ => value >= literal
            };
            if (match) matches |= 1UL << i;
        }
        return new(matches & valid, ~matches & valid);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong NumericLaneBits<T>(Vector<T> mask) where T : unmanaged =>
        (Vector<T>.Count * Unsafe.SizeOf<T>()) switch
        {
            64 => mask.AsVector512().ExtractMostSignificantBits(),
            32 => mask.AsVector256().ExtractMostSignificantBits(),
            _ => mask.AsVector128().ExtractMostSignificantBits()
        };

    private static ulong PackDecimalPairs(ulong words)
    {
        words &= 0x55;
        words = (words | (words >> 1)) & 0x33;
        return (words | (words >> 2)) & 0x0f;
    }

    private static bool TryFloatingLiteral(JsonElement literal, out double value)
    {
        value = 0;
        if (literal.ValueKind == JsonValueKind.Number &&
            (literal.TryGetInt64(out _) || literal.GetRawText().AsSpan().IndexOfAny('.', 'e', 'E') >= 0) &&
            literal.TryGetDouble(out value) && double.IsFinite(value))
            return true;
        if (literal.ValueKind == JsonValueKind.Object && literal.TryGetProperty("type", out var kindEl) &&
            kindEl.GetString() is ("float64" or "float32") and var kind &&
            literal.TryGetProperty("value", out var raw))
        {
            if (kind == "float32" && raw.ValueKind == JsonValueKind.Number && raw.TryGetSingle(out float f) && float.IsFinite(f))
            {
                value = f;
                return true;
            }
            if (raw.ValueKind == JsonValueKind.String)
            {
                switch (raw.GetString())
                {
                    case "nan": value = double.NaN; return true;
                    case "inf": value = double.PositiveInfinity; return true;
                    case "-inf": value = double.NegativeInfinity; return true;
                    case string s when kind == "float32" && float.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out float parsed):
                        value = parsed; return true;
                }
            }
        }
        return false;
    }

    private static bool TryFloat32Literal(JsonElement literal, out float value)
    {
        value = 0;
        if (literal.ValueKind == JsonValueKind.Object && literal.TryGetProperty("type", out var kind) &&
            kind.GetString() == "float32" && literal.TryGetProperty("value", out var raw))
        {
            if (raw.ValueKind == JsonValueKind.Number && raw.TryGetSingle(out value) && float.IsFinite(value))
                return true;
            if (raw.ValueKind == JsonValueKind.String)
            {
                switch (raw.GetString())
                {
                    case "nan": value = float.NaN; return true;
                    case "inf": value = float.PositiveInfinity; return true;
                    case "-inf": value = float.NegativeInfinity; return true;
                    case string s when float.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out value):
                        return true;
                }
            }
        }
        return false;
    }

    private static EvaluateMask FloatingLiteral<T>(int index, T literal, Comparison comparison)
        where T : unmanaged, IFloatingPointIeee754<T>
    {
        var broadcast = new Vector<T>(literal);
        bool litNaN = T.IsNaN(literal);
        return (batch, start, length) => CompareFloatingLiteral((PrimitiveArray<T>)batch.Column(index),
            start, length, literal, broadcast, litNaN, comparison);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth CompareFloatingLiteral<T>(PrimitiveArray<T> array, int start, int length,
        T literal, Vector<T> broadcast, bool litNaN, Comparison comparison)
        where T : unmanaged, IFloatingPointIeee754<T>
    {
        ulong valid = Validity(array, start, length);
        if (valid == 0) return default;
        var values = array.Values.Slice(start, length);
        ulong matches = 0;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int width = Vector<T>.Count;
            ref T first = ref MemoryMarshal.GetReference(values);
            for (; i <= length - width; i += width)
            {
                var v = Vector.LoadUnsafe(ref first, (nuint)i);
                var nanMask = ~Vector.Equals(v, v);
                Vector<T> mask;
                if (litNaN)
                {
                    mask = comparison switch
                    {
                        Comparison.Eq or Comparison.Ge => nanMask,
                        Comparison.Ne or Comparison.Lt => ~nanMask,
                        Comparison.Le => Vector<T>.AllBitsSet,
                        _ => Vector<T>.Zero
                    };
                }
                else
                {
                    mask = comparison switch
                    {
                        Comparison.Eq => Vector.Equals(v, broadcast),
                        Comparison.Ne => ~Vector.Equals(v, broadcast),
                        Comparison.Lt => Vector.LessThan(v, broadcast),
                        Comparison.Le => Vector.LessThanOrEqual(v, broadcast),
                        Comparison.Gt => Vector.GreaterThan(v, broadcast) | nanMask,
                        _ => Vector.GreaterThanOrEqual(v, broadcast) | nanMask
                    };
                }
                matches |= NumericLaneBits(mask) << i;
            }
        }
        for (; i < length; i++)
        {
            int cmp = ArrowValues.CompareDouble(double.CreateTruncating(values[i]), double.CreateTruncating(literal));
            bool match = comparison switch
            {
                Comparison.Eq => cmp == 0, Comparison.Ne => cmp != 0,
                Comparison.Lt => cmp < 0, Comparison.Le => cmp <= 0,
                Comparison.Gt => cmp > 0, _ => cmp >= 0
            };
            if (match) matches |= 1UL << i;
        }
        return new(matches & valid, ~matches & valid);
    }

    private static EvaluateMask FloatingColumns<T>(int left, int right, Comparison comparison)
        where T : unmanaged, IFloatingPointIeee754<T> =>
        (batch, start, length) => CompareFloatingColumns((PrimitiveArray<T>)batch.Column(left),
            (PrimitiveArray<T>)batch.Column(right), start, length, comparison);

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth CompareFloatingColumns<T>(PrimitiveArray<T> left, PrimitiveArray<T> right,
        int start, int length, Comparison comparison)
        where T : unmanaged, IFloatingPointIeee754<T>
    {
        ulong valid = Validity(left, start, length) & Validity(right, start, length);
        if (valid == 0) return default;
        var leftValues = left.Values.Slice(start, length);
        var rightValues = right.Values.Slice(start, length);
        ulong matches = 0;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int width = Vector<T>.Count;
            ref T l0 = ref MemoryMarshal.GetReference(leftValues);
            ref T r0 = ref MemoryMarshal.GetReference(rightValues);
            for (; i <= length - width; i += width)
            {
                var l = Vector.LoadUnsafe(ref l0, (nuint)i);
                var r = Vector.LoadUnsafe(ref r0, (nuint)i);
                var lNan = ~Vector.Equals(l, l);
                var rNan = ~Vector.Equals(r, r);
                var mask = comparison switch
                {
                    Comparison.Eq => Vector.Equals(l, r) | (lNan & rNan),
                    Comparison.Ne => ~(Vector.Equals(l, r) | (lNan & rNan)),
                    Comparison.Lt => Vector.LessThan(l, r) | (~lNan & rNan),
                    Comparison.Le => Vector.LessThanOrEqual(l, r) | rNan,
                    Comparison.Gt => Vector.GreaterThan(l, r) | (lNan & ~rNan),
                    _ => Vector.GreaterThanOrEqual(l, r) | lNan
                };
                matches |= NumericLaneBits(mask) << i;
            }
        }
        for (; i < length; i++)
        {
            int cmp = ArrowValues.CompareDouble(double.CreateTruncating(leftValues[i]), double.CreateTruncating(rightValues[i]));
            bool match = comparison switch
            {
                Comparison.Eq => cmp == 0, Comparison.Ne => cmp != 0,
                Comparison.Lt => cmp < 0, Comparison.Le => cmp <= 0,
                Comparison.Gt => cmp > 0, _ => cmp >= 0
            };
            if (match) matches |= 1UL << i;
        }
        return new(matches & valid, ~matches & valid);
    }
}
