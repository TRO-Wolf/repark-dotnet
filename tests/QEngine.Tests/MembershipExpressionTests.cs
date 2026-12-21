using System.Linq.Expressions;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class MembershipExpressionTests
{
    [Fact]
    public void InAndNotInPreserveSqlUnknownAndTrueDominatesNull()
    {
        var schema = new Schema([new Field("x", Int64Type.Default, true)], null);
        using var batch = new RecordBatch(schema, [new Int64Array.Builder().AppendNull().Append(1).Append(2).Append(3).Build()], 4);
        Assert.Equal(new bool?[] { null, true, null, null }, Evaluate("x IN (1, NULL)", batch));
        Assert.Equal(new bool?[] { null, false, null, null }, Evaluate("x NOT IN (1, NULL)", batch));
        Assert.Equal(new bool?[] { null, true, true, false }, Evaluate("x IN (1, 2, 2)", batch));
        Assert.Equal(new bool?[] { null, null, null, null }, Evaluate("x IN (NULL)", batch));
        var empty = ScalarExpression.Bind(JsonSerializer.SerializeToElement(new { op = "in", arg = new { col = "x" }, args = System.Array.Empty<object>() }), schema);
        Assert.False(empty.Nullable);
        Assert.Equal(new bool?[] { false, false, false, false }, Evaluate(empty, batch));
    }

    [Fact]
    public void BetweenIncludesBoundsAndUsesThreeValuedConjunction()
    {
        var schema = new Schema([new Field("x", Int32Type.Default, true)], null);
        using var batch = new RecordBatch(schema, [new Int32Array.Builder().AppendNull().Append(0).Append(1).Append(2).Append(3).Build()], 5);
        Assert.Equal(new bool?[] { null, false, true, true, false }, Evaluate("x BETWEEN 1 AND 2", batch));
        Assert.Equal(new bool?[] { null, true, false, false, true }, Evaluate("x NOT BETWEEN 1 AND 2", batch));
        Assert.Equal(new bool?[] { null, null, null, null, false }, Evaluate("x BETWEEN NULL AND 2", batch));
        Assert.Equal(new bool?[] { null, false, false, null, null }, Evaluate("x BETWEEN 2 AND NULL", batch));
        Assert.Equal(new bool?[] { null, false, false, false, false }, Evaluate("x BETWEEN 2 AND 1", batch));
    }

    // Spark 4.3 narrows an integer literal bound beside a decimal value through a
    // nullable cast. Spark 3.5 rewrote BETWEEN as plain comparisons, which do not.
    [Theory]
    [InlineData("1.2 BETWEEN 1 AND 2", true)]
    [InlineData("1.2 NOT BETWEEN 1 AND 2.0", true)]
    [InlineData("d BETWEEN 0 AND 2.5", true)]
    [InlineData("1.2 BETWEEN 1.0 AND 2.0", false)]
    [InlineData("1 BETWEEN 1.0 AND 2", false)]
    [InlineData("i BETWEEN 0.5 AND 2", false)]
    [InlineData("1.2 BETWEEN 1234567890 AND 2.0", false)]
    [InlineData("1.2 BETWEEN CAST(1 AS INT) AND 2.0", false)]
    [InlineData("1.2 BETWEEN 1 AND 2.0D", true)]
    [InlineData("1.2D BETWEEN 1 AND 2", false)]
    [InlineData("1.2 IN (1, 2)", false)]
    public void SqlBetweenFollowsSpark4NullabilityForIntegerLiteralBounds(string expression, bool nullable)
    {
        var schema = new Schema([new Field("d", new Decimal128Type(4, 2), false), new Field("i", Int32Type.Default, false)], null);
        Assert.Equal(nullable, Bind(expression, schema).Nullable);
    }

    [Fact]
    public void ComputedInputOccursOnceAndDynamicCandidatesRemainLazy()
    {
        var schema = new Schema([new Field("text", StringType.Default, false), new Field("candidate", Int32Type.Default, false)], null);
        using var batch = new RecordBatch(schema, [new StringArray.Builder().Append("12").Build(), new Int32Array.Builder().Append(12).Build()], 1);
        foreach (string expression in new[] { "CAST(text AS INT) BETWEEN 10 AND 20", "CAST(text AS INT) IN (candidate, 13, 14)" })
        {
            var bound = Bind(expression, schema);
            var visitor = new Calls();
            visitor.Visit(bound.Body);
            Assert.Equal(1, visitor.Conversions);
            Assert.Equal(new bool?[] { true }, Evaluate(bound, batch));
        }
        Assert.Equal(new bool?[] { true }, Evaluate("CAST(text AS INT) IN (candidate, CAST('invalid' AS INT))", batch));
        Assert.Equal(new bool?[] { false }, Evaluate("CAST(text AS INT) BETWEEN 20 AND CAST('invalid' AS INT)", batch));
        Assert.Throws<ArgumentException>(() => Bind("1 IN (1, missing)", schema));
        Assert.Throws<FormatException>(() => Evaluate("CAST(text AS INT) IN (1, CAST('invalid' AS INT))", batch));
    }

    [Fact]
    public void NumericLiteralSetsKeepIntegralPrecisionAndFloatingComparisonRules()
    {
        var schema = new Schema([new Field("x", Int64Type.Default, false)], null);
        using var batch = new RecordBatch(schema,
            [new Int64Array.Builder().Append(9_007_199_254_740_993L).Append(long.MinValue).Append(long.MaxValue).Build()], 3);
        Assert.Equal(new bool?[] { false, false, false }, Evaluate("x IN (9007199254740992, 1.5)", batch));
        Assert.Equal(new bool?[] { true, false, false }, Evaluate("x IN (9007199254740993, 1.5)", batch));
        Assert.Equal(new bool?[] { false, false, false }, Evaluate("x IN (9007199254740992.0)", batch));
        Assert.Equal(new bool?[] { true, false, false }, Evaluate("x IN (9007199254740992.0D)", batch));
        Assert.Equal(new bool?[] { false, true, true }, Evaluate("x IN (-9223372036854775808, 9223372036854775807)", batch));

        var doubles = new Schema([new Field("x", DoubleType.Default, true)], null);
        using var floating = new RecordBatch(doubles,
            [new DoubleArray.Builder().Append(double.NaN).Append(0).Append(-0.0).Append(double.PositiveInfinity).AppendNull().Build()], 5);
        var args = JsonNode.Parse("""[{"lit":{"type":"float64","value":"nan"}},{"lit":-0.0},{"lit":{"type":"float64","value":"inf"}}]""")!;
        var expr = new JsonObject { ["op"] = "in", ["arg"] = new JsonObject { ["col"] = "x" }, ["args"] = args };
        Assert.Equal(new bool?[] { true, true, true, true, null }, Evaluate(ScalarExpression.Bind(JsonSerializer.SerializeToElement(expr), doubles), floating));
    }

    [Fact]
    public void DecimalLiteralSetsNormalizeScaleWithoutRoundingOrOverflow()
    {
        var schema = new Schema([], null);
        using var batch = new RecordBatch(schema, [], 1);
        foreach (string expression in new[]
        {
            "1.20BD IN (1.2BD, 2)", "100BD IN (100.000BD)", "0.000BD IN (0)",
            "99999999999999999999999999999999999999BD IN (99999999999999999999999999999999999999BD)",
            "1.20BD BETWEEN 1.19BD AND 1.21BD", "1 IN (1.00BD, 2.5)", "1.20BD NOT IN (1.201BD)"
        }) Assert.Equal(new bool?[] { true }, Evaluate(expression, batch));
        Assert.Equal(new bool?[] { null }, Evaluate("1.20BD IN (1.201BD, NULL)", batch));
        Assert.Equal(new bool?[] { true }, Evaluate("1.20BD IN (1.2)", batch));
        Assert.Equal(new bool?[] { true }, Evaluate("1.20BD IN (1.2D)", batch));
    }

    [Fact]
    public void DatesAndTimestampUnitsUseExactTemporalComparison()
    {
        var schema = new Schema([], null);
        using var batch = new RecordBatch(schema, [], 1);
        Assert.Equal(new bool?[] { true }, Evaluate("DATE '2024-02-29' IN (DATE '2024-02-28', DATE '2024-02-29')", batch));
        Assert.Equal(new bool?[] { true }, Evaluate("DATE '2024-02-29' BETWEEN DATE '2024-02-29' AND DATE '2024-03-01'", batch));
        var seconds = TimestampLiteral(long.MaxValue, "s", "UTC");
        var nanoseconds = TimestampLiteral(long.MaxValue, "ns", "America/New_York");
        var same = TimestampLiteral(long.MaxValue, "s", "America/New_York");
        Assert.Equal(new bool?[] { true }, Evaluate(BindIn(seconds, [nanoseconds, same], schema), batch));
        Assert.Equal(new bool?[] { false }, Evaluate(BindIn(seconds, [nanoseconds], schema), batch));
        var milliseconds = TimestampLiteral(-1000, "ms", null);
        Assert.Equal(new bool?[] { true }, Evaluate(BindIn(TimestampLiteral(-1, "s", null), [milliseconds], schema), batch));
        Assert.Throws<ArgumentException>(() => BindIn(seconds, [milliseconds], schema));
        Assert.Throws<ArgumentException>(() => Bind("DATE '2024-02-29' IN ('2024-02-29')", schema));
    }

    [Fact]
    public void QuotedNamesStringValuesAndRawUtf8RemainExactAcrossSlices()
    {
        var schema = new Schema([new Field("IN", StringType.Default, true), new Field("a b", StringType.Default, true)], null);
        var builder = new StringArray.Builder();
        builder.Append("padding").Append(new byte[] { 0xff }).Append("�").Append("it's").Append("😀").Append("").AppendNull();
        using var strings = builder.Build();
        using var batch = new RecordBatch(schema,
            [ArrowArrayFactory.SliceShared(strings, 1, 6), ArrowArrayFactory.SliceShared(strings, 1, 6)], 6);
        Assert.Equal(new bool?[] { false, true, true, true, true, null }, Evaluate("`IN` IN ('�', 'it''s', '😀', '')", batch));
        Assert.Equal(new bool?[] { true, true, true, true, true, null }, Evaluate("`IN` IN (`a b`, 'absent')", batch));
        Assert.Equal(new bool?[] { false, true, false, false, false, null }, Evaluate("`IN` BETWEEN '�' AND '�'", batch));
    }

    [Fact]
    public void LargeLiteralSetsCompileToOneTypedLookupAndDynamicTreesStayBalanced()
    {
        var schema = new Schema([new Field("x", Int32Type.Default, false), new Field("y", Int32Type.Default, false)], null);
        using var batch = new RecordBatch(schema,
            [new Int32Array.Builder().Append(19_999).Append(20_000).Build(), new Int32Array.Builder().Append(-1).Append(-1).Build()], 2);
        var literal = ScalarExpression.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "in", arg = new { col = "x" }, args = Enumerable.Range(0, 20_000).Select(value => new { lit = value }).ToArray()
        }), schema);
        Assert.Equal(new bool?[] { true, false }, Evaluate(literal, batch));
        var dynamic = ScalarExpression.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "in", arg = new { col = "x" }, args = Enumerable.Range(0, 1024).Select(_ => new { col = "y" }).ToArray()
        }), schema);
        var visitor = new Calls();
        visitor.Visit(dynamic.Body);
        Assert.InRange(visitor.MaximumDepth, 1, 30);
        Assert.Equal(new bool?[] { false, false }, Evaluate(dynamic, batch));
    }

    private static ScalarExpression Bind(string expression, Schema schema)
    {
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse($"SELECT {expression} AS value FROM t"));
        return ScalarExpression.Bind(plan.GetProperty("columns")[0].GetProperty("expr"), schema);
    }

    private static bool?[] Evaluate(string expression, RecordBatch batch) => Evaluate(Bind(expression, batch.Schema), batch);
    private static bool?[] Evaluate(ScalarExpression expression, RecordBatch batch)
    {
        var evaluate = expression.CompilePredicate();
        return Enumerable.Range(0, batch.Length).Select(row => evaluate(batch, row)).ToArray();
    }

    private static object TimestampLiteral(long value, string unit, string? timezone) =>
        new { lit = new { type = "timestamp", value, unit, timezone } };
    private static ScalarExpression BindIn(object arg, object[] args, Schema schema) =>
        ScalarExpression.Bind(JsonSerializer.SerializeToElement(new { op = "in", arg, args }), schema);

    private sealed class Calls : ExpressionVisitor
    {
        private int depth;
        internal int MaximumDepth, Conversions;
        public override Expression? Visit(Expression? node)
        {
            if (node is null) return null;
            MaximumDepth = Math.Max(MaximumDepth, ++depth);
            var result = base.Visit(node);
            depth--;
            return result;
        }
        protected override Expression VisitMethodCall(MethodCallExpression node)
        {
            if (node.Method.Name == "ConvertValue") Conversions++;
            return base.VisitMethodCall(node);
        }
    }
}
