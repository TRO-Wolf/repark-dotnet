using System.Buffers.Binary;
using System.Numerics;
using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class DecimalExpressionTests
{
    private static readonly Type MathType = typeof(QueryEngine).Assembly.GetType("QEngine.DecimalMath", true)!;
    private static readonly Func<string, Int128?, int, Int128?, int, Decimal128Type, Int128?> Calculate =
        MathType.GetMethod("Calculate", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<string, Int128?, int, Int128?, int, Decimal128Type, Int128?>>();
    private static readonly Func<Int128?, int, Int128?, int, int?> Compare =
        MathType.GetMethod("Compare", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Int128?, int, Int128?, int, int?>>();
    private static readonly Func<Int128, int, Decimal128Type, long, Int128> Finish =
        MathType.GetMethod("FinishInt128", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Int128, int, Decimal128Type, long, Int128>>();

    private static Int128 Oracle(BigInteger coefficient, int scale, Decimal128Type result, long count = 1)
    {
        BigInteger divisor = count;
        int adjust = result.Scale - scale;
        if (adjust >= 0) coefficient *= BigInteger.Pow(10, adjust);
        else divisor *= BigInteger.Pow(10, -adjust);
        var quotient = BigInteger.DivRem(coefficient, divisor, out var remainder);
        if (BigInteger.Abs(remainder) * 2 >= divisor) quotient += remainder.Sign;
        if (BigInteger.Abs(quotient) >= BigInteger.Pow(10, result.Precision)) throw new OverflowException();
        return (Int128)quotient;
    }

    [Fact]
    public void ArithmeticAndComparisonMatchWideOracleAcrossScalesAndCoefficientWidths()
    {
        var random = new Random(1406);
        for (int sample = 0; sample < 3000; sample++)
        {
            int leftScale = random.Next(39), rightScale = random.Next(39);
            var target = new Decimal128Type(38, random.Next(39));
            Int128 left = Coefficient(), right = Coefficient();
            int common = Math.Max(leftScale, rightScale);
            BigInteger a = (BigInteger)left * BigInteger.Pow(10, common - leftScale);
            BigInteger b = (BigInteger)right * BigInteger.Pow(10, common - rightScale);
            Assert.Equal(a.CompareTo(b), Compare(left, leftScale, right, rightScale));
            foreach (string op in new[] { "add", "sub", "mul" })
            {
                BigInteger raw = op == "mul" ? (BigInteger)left * right : op == "add" ? a + b : a - b;
                int scale = op == "mul" ? leftScale + rightScale : common;
                Int128 expected;
                try { expected = Oracle(raw, scale, target); }
                catch (OverflowException)
                {
                    Assert.Throws<OverflowException>(() => Calculate(op, left, leftScale, right, rightScale, target));
                    continue;
                }
                Assert.Equal(expected, Calculate(op, left, leftScale, right, rightScale, target));
            }
        }

        Int128 Coefficient()
        {
            // Mix values within Int64 with coefficients requiring all 128 bits.
            if (random.Next(2) == 0) return random.NextInt64(-1_000_000_000_000, 1_000_000_000_000);
            Span<byte> bytes = stackalloc byte[16];
            random.NextBytes(bytes);
            return BinaryPrimitives.ReadInt128LittleEndian(bytes) % (Int128)BigInteger.Pow(10, 38);
        }
    }

    [Fact]
    public void NativeAndWideRoundingKeepHalfAwayFromZeroAndPrecisionOverflow()
    {
        var type = new Decimal128Type(2, 0);
        foreach (long value in new[] { -995, -994, -985, -155, -150, -145, -5, -4, 0, 4, 5, 145, 150, 155, 985, 994, 995 })
        {
            Int128 expected;
            try { expected = Oracle(value, 1, type); }
            catch (OverflowException)
            {
                Assert.Throws<OverflowException>(() => Finish(value, 1, type, 1));
                continue;
            }
            Assert.Equal(expected, Finish(value, 1, type, 1));
        }
        foreach (Int128 value in new[] { Int128.MinValue, Int128.MaxValue, (Int128)12345, -12345 })
            foreach (int scale in new[] { 0, 1, 6, 28, 38, 39, 76 })
                foreach (long count in new[] { 1L, 2, 3, 10, long.MaxValue })
                {
                    var target = new Decimal128Type(38, 6);
                    Int128 expected;
                    try { expected = Oracle((BigInteger)value, scale, target, count); }
                    catch (OverflowException)
                    {
                        Assert.Throws<OverflowException>(() => Finish(value, scale, target, count));
                        continue;
                    }
                    Assert.Equal(expected, Finish(value, scale, target, count));
                }

        // The 40-digit product overflows Int128; dropping four scale digits makes it fit.
        Int128 wide = (Int128)BigInteger.Pow(10, 37);
        var productType = new Decimal128Type(38, 0);
        Assert.Equal(wide / 100, Calculate("mul", wide, 2, 100, 2, productType));
        Assert.Null(Calculate("mul", null, 2, wide, 2, productType));
        Assert.Null(Compare(wide, 2, null, 4));
    }

    private static Func<RecordBatch, CancellationToken, IArrowArray> Projection(string sqlExpression, Schema schema)
    {
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse($"SELECT {sqlExpression} AS value FROM t"));
        var type = typeof(QueryEngine).Assembly.GetType("QEngine.ScalarExpression", true)!;
        var bound = type.GetMethod("Bind", BindingFlags.Static | BindingFlags.NonPublic)!
            .Invoke(null, [plan.GetProperty("columns")[0].GetProperty("expr"), schema])!;
        return (Func<RecordBatch, CancellationToken, IArrowArray>)type
            .GetMethod("CompileProjection", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(bound, null)!;
    }

    private static Decimal128Array Decimals(Decimal128Type type, int length, Func<int, Int128> coefficient,
        Func<int, bool> present)
    {
        var values = new byte[length * 16];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int row = 0; row < length; row++)
        {
            // Null payloads deliberately overflow arithmetic if accidentally evaluated.
            BinaryPrimitives.WriteInt128LittleEndian(values.AsSpan(row * 16, 16), present(row) ? coefficient(row) : Int128.MaxValue);
            validity.Append(present(row));
            if (!present(row)) nulls++;
        }
        return new Decimal128Array(new ArrayData(type, length, nulls, 0, [validity.Build(), new ArrowBuffer(values)]));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(3)]
    [InlineData(7)]
    [InlineData(17)]
    public void TpchExpressionsPreserveNullableSlicedDecimals(int offset)
    {
        const int length = 2059;
        var type = new Decimal128Type(15, 2);
        var schema = new Schema([new Field("price", type, true), new Field("discount", type, true), new Field("tax", type, true)], null);
        using var prices = Decimals(type, length, row => row * 12345 - 987654, row => row % 7 != 0);
        using var discounts = Decimals(type, length, row => row % 11, row => row % 13 != 0);
        using var taxes = Decimals(type, length, row => row % 9, row => row % 17 != 0);
        using var batch = new RecordBatch(schema, [prices.Slice(offset, length - offset), discounts.Slice(offset, length - offset),
            taxes.Slice(offset, length - offset)], length - offset);
        foreach (bool q1 in new[] { false, true })
        {
            var project = Projection(q1 ? "price * (1 - discount) * (1 + tax)" : "price * discount", schema);
            using var output = Assert.IsType<Decimal128Array>(project(batch, default));
            var outputType = Assert.IsType<Decimal128Type>(output.Data.DataType);
            for (int row = 0; row < batch.Length; row++)
            {
                int input = row + offset;
                if (input % 7 == 0 || input % 13 == 0 || q1 && input % 17 == 0)
                {
                    Assert.True(output.IsNull(row));
                    continue;
                }
                decimal price = (input * 12345 - 987654) / 100m;
                decimal discount = input % 11 / 100m;
                decimal tax = input % 9 / 100m;
                decimal expected = q1 ? price * (1 - discount) * (1 + tax) : price * discount;
                Assert.Equal(expected, output.GetValue(row));
                Assert.True(outputType.Scale >= (q1 ? 6 : 4));
            }
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => project(batch, cancellation.Token));
        }
    }

    [Fact]
    public void TypedDecimalCastsRetainRoundingTryCastAndIntegerPrecision()
    {
        var decimalType = new Decimal128Type(10, 3);
        var schema = new Schema([new Field("amount", decimalType, true), new Field("integer", Int64Type.Default, true),
            new Field("flag", BooleanType.Default, true)], null);
        using var batch = new RecordBatch(schema, [
            Decimals(decimalType, 4, row => new Int128[] { 12345, -12345, 999995, 0 }[row], row => row != 3),
            new Int64Array.Builder().Append(long.MaxValue).Append(long.MinValue).Append(999995).AppendNull().Build(),
            new BooleanArray.Builder().Append(true).Append(false).AppendNull().Append(true).Build()
        ], 4);
        using var rounded = Assert.IsType<Decimal128Array>(Projection("TRY_CAST(amount AS DECIMAL(4,2))", schema)(batch, default));
        Assert.Equal(12.35m, rounded.GetValue(0));
        Assert.Equal(-12.35m, rounded.GetValue(1));
        Assert.True(rounded.IsNull(2));
        Assert.True(rounded.IsNull(3));
        Assert.Throws<OverflowException>(() => Projection("CAST(amount AS DECIMAL(4,2))", schema)(batch, default));
        using var integers = Assert.IsType<Decimal128Array>(Projection("CAST(integer AS DECIMAL(22,2))", schema)(batch, default));
        Assert.Equal((decimal)long.MaxValue, integers.GetValue(0));
        Assert.Equal((decimal)long.MinValue, integers.GetValue(1));
        Assert.True(integers.IsNull(3));
        using var flags = Assert.IsType<Decimal128Array>(Projection("CAST(flag AS DECIMAL(2,1))", schema)(batch, default));
        Assert.Equal(1m, flags.GetValue(0));
        Assert.Equal(0m, flags.GetValue(1));
        Assert.True(flags.IsNull(2));
    }
}
