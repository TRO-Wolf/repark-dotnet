using System.Buffers.Binary;
using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class AdjustedProductTests
{
    [Fact]
    public void TpchProductsBindTheExpectedPrecisionAndReuseTheEarlierProduct()
    {
        var type = new Decimal128Type(15, 2);
        var schema = new Schema([new Field("price", type, false), new Field("discount", type, false),
            new Field("tax", type, false)], null);
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse("""
            SELECT price * (1 - discount) AS net,
                price * (1 - discount) * (1 + tax) AS charge FROM t
            """));
        var net = plan.GetProperty("columns")[0].GetProperty("expr");
        var charge = plan.GetProperty("columns")[1].GetProperty("expr");
        var computed = new Dictionary<string, int>(StringComparer.Ordinal) { [net.GetRawText()] = 0 };
        var boundNet = ScalarExpression.Bind(net, schema);
        var boundCharge = ScalarExpression.Bind(charge, schema);
        var netType = Assert.IsType<Decimal128Type>(boundNet.Type);
        var chargeType = Assert.IsType<Decimal128Type>(boundCharge.Type);
        Assert.Equal((32, 4), (netType.Precision, netType.Scale));
        Assert.Equal((38, 6), (chargeType.Precision, chargeType.Scale));
        var netProduct = Assert.IsType<ScalarExpression.AdjustedProduct>(
            boundNet.TryBindAdjustedProduct(net, schema, computed));
        var chargeProduct = Assert.IsType<ScalarExpression.AdjustedProduct>(
            boundCharge.TryBindAdjustedProduct(charge, schema, computed));
        Int128 netValue = netProduct.Compute(12345, 7);
        Assert.Equal((Int128)1148085, netValue);
        Assert.Equal((Int128)122845095, chargeProduct.Compute(netValue, 7));
        Assert.Equal(0, chargeProduct.Prior);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(15)]
    [InlineData(18)]
    [InlineData(19)]
    [InlineData(28)]
    [InlineData(29)]
    [InlineData(32)]
    [InlineData(36)]
    [InlineData(37)]
    public void NarrowProductsKeepBothPrecisionBoundaries(int precision)
    {
        var wide = new Decimal128Type(38, 0);
        var product = new ScalarExpression.AdjustedProduct(0, -1, 1, 0, false,
            wide, wide, wide, new Decimal128Type(precision, 0));
        long left = precision == 37 ? 2_000_000_000_000_000_000 : (long)BigInteger.Pow(10, precision / 2);
        long right = precision == 37 ? 5_000_000_000_000_000_000 : (long)BigInteger.Pow(10, precision - precision / 2);
        BigInteger limit = BigInteger.Pow(10, precision);
        foreach (int sign in new[] { -1, 1 })
            foreach (int delta in new[] { -1, 0, 1 })
            {
                long amount = sign * (left + delta);
                BigInteger expected = (BigInteger)amount * right;
                if (BigInteger.Abs(expected) >= limit)
                    Assert.Throws<OverflowException>(() => product.Compute(amount, right));
                else
                    Assert.Equal((Int128)expected, product.Compute(amount, right));
            }
    }

    [Fact]
    public void FullPrecisionProductsKeepInt64ExtremesAndWideFallbacks()
    {
        var wide = new Decimal128Type(38, 0);
        var product = new ScalarExpression.AdjustedProduct(0, -1, 1, 0, false, wide, wide, wide, wide);
        long[] values = [long.MinValue, long.MaxValue, -1, 0, 1];
        foreach (long amount in values)
            foreach (long rate in values)
                Assert.Equal((Int128)((BigInteger)amount * rate), product.Compute(amount, rate));
        Int128 outside = (Int128)long.MaxValue + 1;
        Assert.Equal(outside * 3, product.Compute(outside, 3));
        Assert.Equal(outside * -3, product.Compute(-3, outside));
        var adjusted = new ScalarExpression.AdjustedProduct(0, -1, 1, 1, true, wide, wide, wide, wide);
        Assert.Equal(outside + 1, adjusted.Compute(1, long.MinValue));
        Int128 huge = (Int128)BigInteger.Pow(10, 37);
        Assert.Throws<OverflowException>(() => product.Compute(huge, 10));
        Assert.Throws<OverflowException>(() => product.Compute(huge, huge));
        var limited = new ScalarExpression.AdjustedProduct(0, -1, 1, 0, false,
            wide, wide, new Decimal128Type(19, 0), wide);
        Assert.Throws<OverflowException>(() => limited.Compute(0, (Int128)BigInteger.Pow(10, 19)));
    }

    [Theory]
    [InlineData(int.MinValue, false)]
    [InlineData(int.MaxValue, true)]
    [InlineData((long)int.MaxValue + 1, false)]
    public void ActualCoefficientsGuardTheNarrowProduct(long basis, bool subtract)
    {
        var wide = new Decimal128Type(38, 0);
        ScalarExpression.AdjustedProduct Bind(int factorDigits, int digits) =>
            new(0, -1, 1, basis, subtract, wide, wide,
                new Decimal128Type(factorDigits, 0), new Decimal128Type(digits, 0));

        var product = Bind(10, 29);
        foreach (long rate in new long[] { int.MinValue, int.MaxValue, (long)int.MaxValue + 1 })
            foreach (Int128 amount in new Int128[] { long.MinValue, long.MaxValue, (Int128)long.MaxValue + 1 })
            {
                long factor = subtract ? basis - rate : basis + rate;
                Assert.Equal(amount * factor, product.Compute(amount, rate));
            }

        long extreme = basis < 0 || subtract ? int.MinValue : int.MaxValue;
        Assert.Throws<OverflowException>(() => Bind(9, 29).Compute(0, extreme));
        Assert.Throws<OverflowException>(() => Bind(10, 28).Compute(long.MinValue, extreme));
    }

    [Fact]
    public void SelectedNullableProjectionKeepsRightOperandErrorsAndSlices()
    {
        var wide = new Decimal128Type(38, 0);
        var factor = new Decimal128Type(19, 0);
        var product = new ScalarExpression.AdjustedProduct(0, -1, 1, 0, false, wide, wide, factor, wide);
        var schema = new Schema([new Field("amount", wide, true), new Field("rate", wide, true)], null);
        Int128 badFactor = (Int128)BigInteger.Pow(10, 19);
        using var amounts = Decimals(wide, [999, 5, null, badFactor]);
        using var rates = Decimals(wide, [999, 10, badFactor, null]);
        using var batch = new RecordBatch(schema, [amounts.Slice(1, 3), rates.Slice(1, 3)], 3);
        Assert.Empty(QueryResources.Execute(new Relation(schema, Check), new EngineOptions(), default, _ => { }));

        IEnumerable<RecordBatch> Check(CancellationToken token)
        {
            using var selected = product.Evaluate(batch, token, [0, 2], []);
            Assert.Equal((Int128)50, DecimalMath.Read(selected, 0));
            Assert.True(selected.IsNull(2));
            Assert.Throws<OverflowException>(() => product.Evaluate(batch, token, [1], []));
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => product.Evaluate(batch, cancellation.Token, [0], []));
            yield break;
        }
    }

    private static Decimal128Array Decimals(Decimal128Type type, Int128?[] values)
    {
        var bytes = new byte[values.Length * 16];
        var validity = new ArrowBuffer.BitmapBuilder();
        for (int row = 0; row < values.Length; row++)
        {
            BinaryPrimitives.WriteInt128LittleEndian(bytes.AsSpan(row * 16, 16), values[row] ?? Int128.MaxValue);
            validity.Append(values[row].HasValue);
        }
        return new(new ArrayData(type, values.Length, values.Count(value => value is null), 0,
            [validity.Build(), new ArrowBuffer(bytes)]));
    }
}
