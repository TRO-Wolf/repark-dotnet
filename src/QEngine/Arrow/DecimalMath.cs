using System.Buffers.Binary;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

// Decimal coefficients stay as signed 128-bit integers in Arrow and in hash keys.
// Wider intermediates preserve precision while aligning scales and checking final bounds.
internal static class DecimalMath
{
    private static readonly BigInteger[] Powers = Enumerable.Range(0, 77).Select(n => BigInteger.Pow(10, n)).ToArray();
    private static readonly Int128[] NativePowers = Powers.Take(39).Select(power => (Int128)power).ToArray();

    internal static Int128 PowerOfTen(int exponent) => NativePowers[exponent];

    internal static bool Supported(Decimal128Type type) =>
        type.Precision is >= 1 and <= 38 && type.Scale >= 0 && type.Scale <= type.Precision;

    internal static Int128? Read(Decimal128Array array, int index) => array.IsNull(index)
        ? null : BinaryPrimitives.ReadInt128LittleEndian(array.GetBytes(index));

    internal static void Append(Decimal128Array.Builder builder, Int128 value)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteInt128LittleEndian(bytes, value);
        builder.Append(bytes);
    }

    internal static Decimal128Type ArithmeticType(string op, Decimal128Type left, Decimal128Type right)
    {
        int scale = op switch
        {
            "mul" => left.Scale + right.Scale,
            "div" => Math.Max(6, left.Scale + right.Precision + 1),
            _ => Math.Max(left.Scale, right.Scale)
        };
        int precision = op switch
        {
            "mul" => left.Precision + right.Precision + 1,
            "div" => left.Precision - left.Scale + right.Scale + scale,
            _ => scale + Math.Max(left.Precision - left.Scale, right.Precision - right.Scale) + 1
        };
        if (precision > 38)
            scale = Math.Max(38 - (precision - scale), Math.Min(scale, 6));
        return new Decimal128Type(Math.Min(38, precision), scale);
    }

    internal static Int128? Divide(Int128? left, int leftScale, Int128? right, int rightScale,
        Decimal128Type result, bool tolerant)
    {
        if (left is null || right is null) return null;
        if (right.Value == 0)
        {
            if (tolerant) return null;
            throw new DivideByZeroException("Division by zero. Use try_divide to return null.");
        }
        try
        {
            int adjustment = result.Scale + rightScale - leftScale;
            Int128 rounded;
            if (!TryDivide(left.Value, right.Value, adjustment, out rounded))
            {
                // At most 114 decimal digits are live: two precision-38
                // operands and a scale adjustment bounded by their Arrow types.
                BigInteger numerator = (BigInteger)left.Value;
                BigInteger denominator = (BigInteger)right.Value;
                if (adjustment >= 0) numerator *= Powers[adjustment];
                else denominator *= Powers[-adjustment];
                var quotient = BigInteger.DivRem(numerator, denominator, out var remainder);
                if (BigInteger.Abs(remainder) * 2 >= BigInteger.Abs(denominator))
                    quotient += numerator.Sign * denominator.Sign;
                CheckPrecision(quotient, result.Precision, result.Scale);
                return (Int128)quotient;
            }
            Int128 limit = NativePowers[result.Precision];
            if (rounded <= -limit || rounded >= limit)
                throw new OverflowException($"Value exceeds decimal({result.Precision},{result.Scale}).");
            return rounded;
        }
        catch (OverflowException) when (tolerant) { return null; }
    }

    private static bool TryDivide(Int128 numerator, Int128 denominator, int adjustment, out Int128 rounded)
    {
        rounded = 0;
        if (numerator == 0) return true;
        if (adjustment is < -38 or > 38) return false;
        try
        {
            checked
            {
                if (adjustment > 0) numerator *= NativePowers[adjustment];
                else if (adjustment < 0) denominator *= NativePowers[-adjustment];
                Int128 quotient = numerator / denominator;
                Int128 remainder = numerator % denominator;
                Int128 divisor = denominator < 0 ? -denominator : denominator;
                Int128 magnitude = remainder < 0 ? -remainder : remainder;
                rounded = magnitude >= divisor / 2 + divisor % 2
                    ? quotient + ((numerator < 0) != (denominator < 0) ? -1 : 1) : quotient;
            }
            return true;
        }
        catch (OverflowException) { return false; }
    }

    internal static Int128? Calculate(string op, Int128? left, int leftScale, Int128? right, int rightScale,
        Decimal128Type result)
    {
        if (left is null || right is null) return null;
        Int128 raw;
        int scale;
        try
        {
            checked
            {
                if (op == "mul")
                {
                    raw = left.Value * right.Value;
                    scale = leftScale + rightScale;
                }
                else
                {
                    scale = Math.Max(leftScale, rightScale);
                    Int128 a = left.Value * NativePowers[scale - leftScale];
                    Int128 b = right.Value * NativePowers[scale - rightScale];
                    raw = op == "add" ? a + b : a - b;
                }
            }
        }
        catch (OverflowException)
        {
            // A product or aligned operand can exceed Int128 even when the rounded
            // result fits. Recompute the original operation at full precision.
            return CalculateWide(op, left.Value, leftScale, right.Value, rightScale, result);
        }
        return FinishInt128(raw, scale, result, 1);
    }

    private static Int128 CalculateWide(string op, Int128 left, int leftScale, Int128 right, int rightScale,
        Decimal128Type result)
    {
        BigInteger a = (BigInteger)left, b = (BigInteger)right;
        int scale;
        BigInteger raw;
        if (op == "mul")
        {
            raw = a * b;
            scale = leftScale + rightScale;
        }
        else
        {
            scale = Math.Max(leftScale, rightScale);
            a *= Powers[scale - leftScale];
            b *= Powers[scale - rightScale];
            raw = op == "add" ? a + b : a - b;
        }
        return Finish(raw, scale, result, 1);
    }

    internal static int? Compare(Int128? left, int leftScale, Int128? right, int rightScale)
    {
        if (left is null || right is null) return null;
        if (leftScale == rightScale) return left.Value.CompareTo(right.Value);
        int common = Math.Max(leftScale, rightScale);
        try
        {
            return checked(left.Value * NativePowers[common - leftScale])
                .CompareTo(checked(right.Value * NativePowers[common - rightScale]));
        }
        catch (OverflowException)
        {
            // Scale alignment must not lose low digits on a wide coefficient.
        }
        return ((BigInteger)left.Value * Powers[common - leftScale])
            .CompareTo((BigInteger)right.Value * Powers[common - rightScale]);
    }

    internal static Int128 FinishInt128(Int128 coefficient, int currentScale, Decimal128Type target, long count)
    {
        if (!TryRescale(coefficient, currentScale, target.Scale, count, out var rounded))
            return Finish((BigInteger)coefficient, currentScale, target, count);
        Int128 limit = NativePowers[target.Precision];
        if (rounded <= -limit || rounded >= limit)
            throw new OverflowException($"Value exceeds decimal({target.Precision},{target.Scale}).");
        return rounded;
    }

    private static bool TryRescale(Int128 coefficient, int currentScale, int targetScale, long count,
        out Int128 rounded)
    {
        rounded = 0;
        int adjust = targetScale - currentScale;
        if (count <= 0 || adjust is < -38 or > 38) return false;
        try
        {
            Int128 divisor = count;
            checked
            {
                if (adjust > 0) coefficient *= NativePowers[adjust];
                else if (adjust < 0) divisor *= NativePowers[-adjust];
            }
            if (divisor == 1)
            {
                rounded = coefficient;
                return true;
            }
            Int128 quotient = coefficient / divisor;
            Int128 remainder = coefficient % divisor;
            // Comparing with ceil(divisor / 2) avoids overflowing remainder * 2.
            Int128 magnitude = remainder < 0 ? -remainder : remainder;
            rounded = magnitude >= divisor / 2 + divisor % 2
                ? quotient + (remainder < 0 ? -1 : 1) : quotient;
            return true;
        }
        catch (OverflowException)
        {
            return false;
        }
    }

    internal static Int128 Finish(BigInteger coefficient, int currentScale, Decimal128Type target, long count)
    {
        BigInteger divisor = count;
        int adjust = target.Scale - currentScale;
        if (adjust >= 0) coefficient *= Powers[adjust];
        else divisor *= Powers[-adjust];
        if (divisor != BigInteger.One)
        {
            var quotient = BigInteger.DivRem(coefficient, divisor, out var remainder);
            // Spark decimal arithmetic and averages round half away from zero.
            coefficient = BigInteger.Abs(remainder) * 2 >= divisor ? quotient + remainder.Sign : quotient;
        }
        CheckPrecision(coefficient, target.Precision, target.Scale);
        return (Int128)coefficient;
    }

    internal static Int128 FinishAverage(BigInteger sum, Decimal128Type input, Decimal128Type result, long count)
    {
        // Decimal AVG checks its widened SUM before dividing, even when the mean itself fits.
        CheckPrecision(sum, Math.Min(38, input.Precision + 10), input.Scale);
        return Finish(sum, input.Scale, result, count);
    }

    private static void CheckPrecision(BigInteger coefficient, int precision, int scale)
    {
        if (BigInteger.Abs(coefficient) >= Powers[precision])
            throw new OverflowException($"Value exceeds decimal({precision},{scale}).");
    }
}
