using System.Buffers.Binary;
using System.Diagnostics;
using System.Numerics;
using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace RePark.Tests;

public sealed class DecimalBatchTests(ITestOutputHelper log)
{
    private static readonly Type Scalar = typeof(QueryEngine).Assembly.GetType("RePark.ScalarExpression", true)!;
    private static readonly Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>> Execute =
        typeof(QueryEngine).Assembly.GetType("RePark.QueryResources", true)!
            .GetMethod("Execute", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>>>();

    private static Func<RecordBatch, CancellationToken, IArrowArray> Projection(string expression, Schema schema)
    {
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse($"SELECT {expression} AS value FROM t"));
        return Projection(plan.GetProperty("columns")[0].GetProperty("expr"), schema);
    }

    private static Func<RecordBatch, CancellationToken, IArrowArray> Projection(JsonElement expression, Schema schema)
    {
        var bound = Scalar.GetMethod("Bind", BindingFlags.Static | BindingFlags.NonPublic)!
            .Invoke(null, [expression, schema])!;
        return (Func<RecordBatch, CancellationToken, IArrowArray>)Scalar
            .GetMethod("CompileProjection", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(bound, null)!;
    }

    private static Decimal128Array Evaluate(Func<RecordBatch, CancellationToken, IArrowArray> projection,
        RecordBatch input, bool enabled, out QueryMetrics metrics, CancellationToken token = default)
    {
        QueryMetrics? completed = null;
        Decimal128Array? output = null;
        var relation = new Relation(input.Schema, Read);
        foreach (var result in Execute(relation, new() { BatchDecimalExpressions = enabled }, token, m => completed = m))
            result.Dispose();
        metrics = completed!;
        return output!;

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            output = (Decimal128Array)projection(input, ct);
            yield break;
        }
    }

    private static Decimal128Array Decimals(Decimal128Type type, int length, Func<int, Int128> coefficient,
        Func<int, bool>? present = null)
    {
        var values = new byte[length * 16];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 0; i < length; i++)
        {
            bool valid = present?.Invoke(i) ?? true;
            BinaryPrimitives.WriteInt128LittleEndian(values.AsSpan(i * 16, 16), valid ? coefficient(i) : Int128.MaxValue);
            validity.Append(valid);
            if (!valid) nulls++;
        }
        return new(new ArrayData(type, length, nulls, 0, [validity.Build(), new ArrowBuffer(values)]));
    }

    private static void Equal(Decimal128Array expected, Decimal128Array actual)
    {
        var expectedType = (Decimal128Type)expected.Data.DataType;
        var actualType = (Decimal128Type)actual.Data.DataType;
        Assert.Equal((expectedType.Precision, expectedType.Scale), (actualType.Precision, actualType.Scale));
        Assert.Equal(expected.Length, actual.Length);
        Assert.Equal(expected.NullCount, actual.NullCount);
        for (int row = 0; row < expected.Length; row++)
        {
            Assert.Equal(expected.IsNull(row), actual.IsNull(row));
            if (!expected.IsNull(row)) Assert.True(expected.GetBytes(row).SequenceEqual(actual.GetBytes(row)), $"Row {row}");
        }
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, true)]
    [InlineData(7, true)]
    [InlineData(17, true)]
    public void TpchArithmeticMatchesScalarWithSlicedNullableAndIntegerBuffers(int offset, bool nullable)
    {
        const int length = 2081;
        var dec = new Decimal128Type(15, 2);
        // Actual Arrow validity, rather than the schema annotation, controls
        // selection of the null-free delegate.
        var schema = new Schema([new Field("price", dec, false), new Field("discount", dec, false),
            new Field("tax", dec, false), new Field("qty32", Int32Type.Default, false),
            new Field("qty64", Int64Type.Default, false)], null);
        using var price = Decimals(dec, length, i => i * 12345 - 987654, i => !nullable || i % 7 != 0);
        using var discount = Decimals(dec, length, i => i % 11, i => !nullable || i % 13 != 0);
        using var tax = Decimals(dec, length, i => i % 9, i => !nullable || i % 17 != 0);
        var ints = new Int32Array.Builder();
        var longs = new Int64Array.Builder();
        for (int i = 0; i < length; i++)
        {
            if (nullable && i % 19 == 0) { ints.AppendNull(); longs.AppendNull(); }
            else { ints.Append(i - 1000); longs.Append(i - 1000); }
        }
        using var qty32 = ints.Build();
        using var qty64 = longs.Build();
        using var input = new RecordBatch(schema, [price.Slice(offset, length - offset), discount.Slice(offset, length - offset),
            tax.Slice(offset, length - offset), qty32.Slice(offset, length - offset), qty64.Slice(offset, length - offset)], length - offset);
        foreach (string expression in new[] { "price * (1 - discount)", "price * (1 - discount) * (1 + tax)",
            "price * (2 + price)", "price - (7 - discount)", "price * qty32", "price * qty64", "(price + 12) - 12345678901", "NULL + (price * discount)" })
        {
            // Reuse exactly the same compiled projection across option scopes.
            var project = Projection(expression, schema);
            using var scalar = Evaluate(project, input, false, out var scalarMetrics);
            using var typed = Evaluate(project, input, true, out var typedMetrics);
            Equal(scalar, typed);
            Assert.Equal(0, scalarMetrics.BatchDecimalRows);
            Assert.Equal(input.Length, typedMetrics.BatchDecimalRows);
            using var noScope = (Decimal128Array)project(input, default);
            Equal(scalar, noScope);
        }
    }

    [Fact]
    public void TypedDecimalConstantsAndSignedIntegerLimitsUseBatchEvaluation()
    {
        var dec = new Decimal128Type(15, 2);
        var schema = new Schema([new Field("price", dec, true), new Field("qty", Int64Type.Default, true)], null);
        using var input = new RecordBatch(schema, [Decimals(dec, 4, i => (i - 2) * 12345),
            new Int64Array.Builder().Append(long.MinValue).Append(long.MaxValue).Append(0).AppendNull().Build()], 4);
        var expressions = new[] {
            JsonSerializer.SerializeToElement(new { op = "mul", left = new { col = "price" },
                right = new { lit = new { type = "decimal128", precision = 2, scale = 2, unscaled = "17" } } }),
            JsonSerializer.SerializeToElement(new { op = "mul", left = new { col = "price" }, right = new { lit = long.MinValue } }),
            JsonSerializer.SerializeToElement(new { op = "mul", left = new { col = "price" }, right = new { col = "qty" } })
        };
        foreach (var expression in expressions)
        {
            var project = Projection(expression, schema);
            using var scalar = Evaluate(project, input, false, out _);
            using var typed = Evaluate(project, input, true, out var metrics);
            Equal(scalar, typed);
            Assert.Equal(input.Length, metrics.BatchDecimalRows);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void NativeRoundingTiesAndAdjacentValuesMatchScalar(bool nullable)
    {
        var dec = new Decimal128Type(38, 20);
        var schema = new Schema([new Field("a", dec, true), new Field("b", dec, true)], null);
        Int128 half = 5 * (Int128)BigInteger.Pow(10, 33);
        Int128[] values = [half - 1, half, half + 1, -half + 1, -half, -half - 1, 0];
        using var input = new RecordBatch(schema, [Decimals(dec, values.Length, i => values[i]),
            Decimals(dec, values.Length, _ => 1, i => !nullable || i != 6)], values.Length);
        var project = Projection("a * b", schema);
        using var scalar = Evaluate(project, input, false, out _);
        using var typed = Evaluate(project, input, true, out _);
        Equal(scalar, typed);
        Int128[] expected = [0, 1, 1, 0, -1, -1];
        for (int i = 0; i < expected.Length; i++)
            Assert.Equal(expected[i], BinaryPrimitives.ReadInt128LittleEndian(typed.GetBytes(i)));
    }

    [Theory]
    [InlineData(0, 0)]
    [InlineData(2, 4)]
    [InlineData(0, 38)]
    [InlineData(19, 19)]
    [InlineData(38, 38)]
    public void RandomizedNullableArithmeticMatchesScalar(int leftScale, int rightScale)
    {
        const int length = 1031;
        var aType = new Decimal128Type(38, leftScale);
        var bType = new Decimal128Type(38, rightScale);
        var schema = new Schema([new Field("a", aType, true), new Field("b", bType, true)], null);
        var random = new Random(971 + leftScale * 41 + rightScale);
        Int128[] a = Enumerable.Range(0, length).Select(_ => (Int128)random.NextInt64(-100_000_000_000_000_000, 100_000_000_000_000_000)).ToArray();
        Int128[] b = Enumerable.Range(0, length).Select(_ => (Int128)random.NextInt64(-100_000_000_000_000_000, 100_000_000_000_000_000)).ToArray();
        // With high input scales, fill all coefficient bits too; rounding
        // still keeps these products inside the output's precision.
        if (leftScale == 38 && rightScale == 38)
            for (int i = 0; i < length; i++) { a[i] *= (Int128)BigInteger.Pow(10, 20); b[i] *= (Int128)BigInteger.Pow(10, 20); }
        using var input = new RecordBatch(schema, [Decimals(aType, length, i => a[i], i => i % 13 != 0),
            Decimals(bType, length, i => b[i], i => i % 17 != 0)], length);
        foreach (string expression in new[] { "a + b", "a - b", "a * b" })
        {
            var project = Projection(expression, schema);
            using var scalar = Evaluate(project, input, false, out _);
            using var typed = Evaluate(project, input, true, out var metrics);
            Equal(scalar, typed);
            Assert.Equal(length, metrics.BatchDecimalRows);
        }
    }

    [Theory]
    [InlineData(0, 38, "a + b")]
    [InlineData(20, 20, "a * b")]
    [InlineData(20, 20, "a * b + a * b")]
    [InlineData(38, 38, "a * b")]
    public void WideIntermediatesAndHalfAwayRoundingMatchScalar(int leftScale, int rightScale, string expression)
    {
        var aType = new Decimal128Type(38, leftScale);
        var bType = new Decimal128Type(38, rightScale);
        var schema = new Schema([new Field("a", aType, true), new Field("b", bType, true)], null);
        Int128 wide = (Int128)BigInteger.Pow(10, 37);
        Int128[] a = leftScale == 0 ? [10, -10, 0, 1, -1] : [wide, -wide, wide + 5, -wide - 5, 0];
        Int128[] b = rightScale == 38 ? [wide, -wide, 1, -1, wide] : [100, 100, 12345678901, 12345678901, 1];
        using var input = new RecordBatch(schema, [Decimals(aType, a.Length, i => a[i]), Decimals(bType, b.Length, i => b[i])], a.Length);
        var project = Projection(expression, schema);
        using var scalar = Evaluate(project, input, false, out _);
        using var typed = Evaluate(project, input, true, out var metrics);
        Equal(scalar, typed);
        Assert.Equal(a.Length, metrics.BatchDecimalRows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EagerOperandsAndFirstFailingRowRetainScalarExceptionOrder(bool nullLeft)
    {
        var big = new Decimal128Type(38, 0);
        var small = new Decimal128Type(1, 0);
        var schema = new Schema([new Field("a", big, true), new Field("b", big, true),
            new Field("c", small, false), new Field("d", small, false)], null);
        Int128 wide = (Int128)BigInteger.Pow(10, 37);
        using var input = new RecordBatch(schema, [
            Decimals(big, 2, i => i == 0 ? 0 : wide, i => !nullLeft || i != 0),
            Decimals(big, 2, _ => 10), Decimals(small, 2, i => i == 0 ? 100 : 0), Decimals(small, 2, _ => 0)], 2);
        var project = Projection("(a * b) + (c + d)", schema);
        var scalar = Assert.Throws<OverflowException>(() => Evaluate(project, input, false, out _));
        var typed = Assert.Throws<OverflowException>(() => Evaluate(project, input, true, out _));
        Assert.Equal("Value exceeds decimal(2,0).", scalar.Message);
        Assert.Equal(scalar.Message, typed.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void LeftSubtreeFailsBeforeRightSubtreeInBothTypedDelegates(bool nullable)
    {
        var big = new Decimal128Type(38, 0);
        var small = new Decimal128Type(1, 0);
        var schema = new Schema([new Field("a", big, true), new Field("b", big, false),
            new Field("c", small, false), new Field("d", small, false)], null);
        Int128 wide = (Int128)BigInteger.Pow(10, 37);
        using var input = new RecordBatch(schema, [Decimals(big, 2, _ => wide, i => !nullable || i != 1),
            Decimals(big, 2, _ => 10), Decimals(small, 2, _ => 100), Decimals(small, 2, _ => 0)], 2);
        var project = Projection("(a * b) + (c + d)", schema);
        var scalar = Assert.Throws<OverflowException>(() => Evaluate(project, input, false, out _));
        var typed = Assert.Throws<OverflowException>(() => Evaluate(project, input, true, out _));
        Assert.Equal("Value exceeds decimal(38,0).", scalar.Message);
        Assert.Equal(scalar.Message, typed.Message);
    }

    [Theory]
    [InlineData("CAST(price AS DECIMAL(10,1))")]
    [InlineData("price * CAST(qty32 + 1 AS DECIMAL(10,0))")]
    [InlineData("CASE WHEN qty32 = 0 THEN price ELSE price * 2 END")]
    public void UnsupportedTreesRetainScalarFallback(string expression)
    {
        var dec = new Decimal128Type(15, 2);
        var schema = new Schema([new Field("price", dec, false), new Field("qty32", Int32Type.Default, false)], null);
        using var input = new RecordBatch(schema, [Decimals(dec, 3, i => i * 12345),
            new Int32Array.Builder().AppendRange([0, 1, 2]).Build()], 3);
        var project = Projection(expression, schema);
        using var scalar = Evaluate(project, input, false, out _);
        using var typed = Evaluate(project, input, true, out var metrics);
        Equal(scalar, typed);
        Assert.Equal(0, metrics.BatchDecimalRows);
    }

    [Fact]
    public void CancellationAndEmptyBatchesKeepExistingBehavior()
    {
        var dec = new Decimal128Type(15, 2);
        var schema = new Schema([new Field("price", dec, false)], null);
        using var input = new RecordBatch(schema, [Decimals(dec, 2049, i => i)], 2049);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        var project = Projection("price * 3", schema);
        IArrowArray CancelledProjection(RecordBatch batch, CancellationToken _) => project(batch, cancellation.Token);
        Assert.Throws<OperationCanceledException>(() => Evaluate(CancelledProjection, input, true, out _));
        using var empty = new RecordBatch(schema, [Decimals(dec, 0, _ => 0)], 0);
        using var scalar = Evaluate(CancelledProjection, empty, false, out _);
        using var typed = Evaluate(CancelledProjection, empty, true, out var metrics);
        Equal(scalar, typed);
        Assert.Equal(0, metrics.BatchDecimalRows);
    }

    // Opt-in timing evidence, with no machine-dependent timing assertion.
    [Fact]
    public void BenchmarkTpchArithmeticProjection()
    {
        if (Environment.GetEnvironmentVariable("REPARK_DECIMAL_BENCHMARK") != "1") return;
        const int length = 32768;
        var dec = new Decimal128Type(15, 2);
        var schema = new Schema([new Field("price", dec, false), new Field("discount", dec, false),
            new Field("tax", dec, false), new Field("qty", Int32Type.Default, false)], null);
        using var input = new RecordBatch(schema, [Decimals(dec, length, i => 10000 + i % 999999),
            Decimals(dec, length, i => i % 11), Decimals(dec, length, i => i % 9),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, length).Select(i => i % 9999)).Build()], length);
        foreach (string expression in new[] { "price * (1 - discount)", "price * (1 - discount) * (1 + tax)", "price * qty" })
        {
            var project = Projection(expression, schema);
            using var expected = Evaluate(project, input, false, out _);
            using var actual = Evaluate(project, input, true, out _);
            Equal(expected, actual);
            for (int i = 0; i < 8; i++)
            {
                using var scalar = Evaluate(project, input, false, out _);
                using var typed = Evaluate(project, input, true, out _);
            }
            var times = new List<double>[2] { [], [] };
            for (int round = 0; round < 9; round++)
                foreach (int mode in round % 2 == 0 ? new[] { 0, 1 } : new[] { 1, 0 })
                {
                    var watch = Stopwatch.StartNew();
                    for (int repeat = 0; repeat < 8; repeat++)
                    {
                        using var result = Evaluate(project, input, mode == 1, out _);
                    }
                    times[mode].Add(watch.Elapsed.TotalMilliseconds / 8);
                }
            double scalarMs = times[0].Order().ElementAt(4), typedMs = times[1].Order().ElementAt(4);
            log.WriteLine($"{expression}: scalar={scalarMs:F3}ms typed={typedMs:F3}ms speedup={scalarMs / typedMs:F2}x rows={length}");
        }
    }
}
