using System.Linq.Expressions;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class TextTransformTests
{
    private static readonly string?[] Values = [null, "", "abcdef", "é😀é", "👩‍👩‍👧‍👦", "a\0b"];
    private static readonly Schema TextSchema = new([new Field("s", StringType.Default, true),
        new Field("p", Int32Type.Default, true), new Field("n", Int32Type.Default, true),
        new Field("pad", StringType.Default, true)], null);
    private readonly record struct Row(string? Text, int? Position, int? Length, string? Pad = null);

    [Theory]
    [InlineData("substring")]
    [InlineData("substr")]
    public void SubstringUsesScalarPositionsAndSparkNegativeOriginRules(string op)
    {
        int?[] positions = [null, int.MinValue, -10, -7, -2, -1, 0, 1, 2, 7, 10, int.MaxValue];
        int?[] lengths = [null, int.MinValue, -3, 0, 1, 2, 8, int.MaxValue];
        var rows = (from text in Values from position in positions from length in lengths select new Row(text, position, length)).ToArray();
        using var input = Batch(rows);
        var bound = Bind(op, TextSchema, Column("s"), Column("p"), Column("n"));
        Assert.True(bound.Nullable);
        Assert.Equal(rows.Select(row => SubstringReference(row.Text, row.Position, row.Length)), Evaluate(bound, input));
        var omitted = Bind(op, TextSchema, Column("s"), Column("p"));
        Assert.Equal(rows.Select(row => SubstringReference(row.Text, row.Position, int.MaxValue)), Evaluate(omitted, input));
    }

    [Theory]
    [InlineData("lpad")]
    [InlineData("rpad")]
    public void PaddingUsesScalarsTruncatesRepeatsAndPreservesEmptyPad(string op)
    {
        int?[] lengths = [null, int.MinValue, -1, 0, 1, 2, 8, 17];
        string?[] pads = [null, "", " ", "abc", "😀x", "é"];
        var rows = (from text in Values from length in lengths from pad in pads select new Row(text, null, length, pad)).ToArray();
        using var input = Batch(rows);
        var bound = Bind(op, TextSchema, Column("s"), Column("n"), Column("pad"));
        Assert.Equal(rows.Select(row => PadReference(row.Text, row.Length, row.Pad, op == "lpad")), Evaluate(bound, input));
        var defaults = Bind(op, TextSchema, Column("s"), Column("n"));
        Assert.Equal(rows.Select(row => PadReference(row.Text, row.Length, " ", op == "lpad")), Evaluate(defaults, input));
    }

    [Fact]
    public void ConcatWsSkipsNullsIncludesEmptyStringsAndUsesSeparatorNullability()
    {
        var schema = new Schema([new Field("sep", StringType.Default, true), new Field("a", StringType.Default, true),
            new Field("b", StringType.Default, true), new Field("c", StringType.Default, true)], null);
        string?[][] rows = [["-", null, "", "x"], ["😀", "é", null, "é"], ["-", null, null, null],
            [null, "x", "y", "z"], ["", "a", "b", "c"], ["-", "", "", null]];
        using var input = new RecordBatch(schema, Enumerable.Range(0, 4).Select(column =>
            ArrowValues.Build(StringType.Default, rows.Select(row => (object?)row[column]))), rows.Length);
        Assert.Equal(new string?[] { "-x", "é😀é", "", null, "abc", "-" },
            Evaluate(Bind("concat_ws", schema, Column("sep"), Column("a"), Column("b"), Column("c")), input));
        var literalSeparator = Bind("concat_ws", schema, Literal("-"), Column("a"), Column("b"));
        Assert.False(literalSeparator.Nullable);
        Assert.Equal(new string?[] { "", "", "", null, "", "" }, Evaluate(Bind("concat_ws", schema, Column("sep")), input));
    }

    [Fact]
    public void ScalarCastsArityNullsAndIndependentSlicesMatchFunctionContract()
    {
        var schema = new Schema([], null);
        using var input = new RecordBatch(schema, [], 1);
        Assert.Equal(new string?[] { "234" }, Evaluate(Bind("substring", schema, Literal(123456), Literal(2), Literal(3)), input));
        Assert.Equal(new string?[] { "ab" }, Evaluate(Bind("substring", schema, Literal("abcdef"), Literal(1.9), Literal(2.9)), input));
        Assert.Equal(new string?[] { "bcd" }, Evaluate(Bind("substring", schema, Literal("abcdef"), Literal("2"), Literal("3")), input));
        Assert.Equal(new string?[] { "00012" }, Evaluate(Bind("lpad", schema, Literal(12), Literal(5), Literal(0)), input));
        Assert.Equal(new string?[] { "21true" }, Evaluate(Bind("concat_ws", schema, Literal(1), Literal(2), Literal(null), Literal(true)), input));
        foreach (string op in new[] { "substring", "lpad", "rpad" })
        {
            Assert.Throws<ArgumentException>(() => Bind(op, schema, Literal("x")));
            Assert.Throws<ArgumentException>(() => Bind(op, schema, Literal("x"), Literal(1), Literal(1), Literal(1)));
            Assert.Throws<ArgumentException>(() => Bind(op, schema, Literal("x"), Literal(true)));
        }
        Assert.Throws<ArgumentException>(() => Bind("concat_ws", schema));
        Assert.Throws<OverflowException>(() => Evaluate(Bind("lpad", schema, Literal("x"), Literal(long.MaxValue)), input));

        using var original = Batch([new("padding", 1, 1), new("é😀é", 2, 2), new(null, 1, 2)]);
        using var slice = new RecordBatch(TextSchema, Enumerable.Range(0, 4).Select(column =>
            ArrowArrayFactory.SliceShared(original.Column(column), 1, 2)), 2);
        Assert.Equal(new string?[] { "😀e", null }, Evaluate(Bind("substring", TextSchema, Column("s"), Column("p"), Column("n")), slice));
    }

    [Fact]
    public void PaddedResultsAndCumulativeBatchOutputRespectMemoryLimitsAndReleaseAccounts()
    {
        var schema = new Schema([], null);
        var bound = Bind("lpad", schema, Literal("ab"), Literal(2000), Literal("😀"));
        var project = bound.CompileProjection();
        var output = new Schema([new Field("result", StringType.Default, false)], null);
        foreach ((int rows, bool succeeds) in new[] { (3, true), (32, false) })
        {
            QueryMetrics? metrics = null;
            var options = new EngineOptions(MaxMemoryBytes: 128 * 1024);
            var relation = new Relation(output, ct => Project(rows, ct));
            if (succeeds)
            {
                foreach (var batch in QueryResources.Execute(relation, options, default, result => metrics = result))
                    using (batch) Assert.Equal(rows, batch.Length);
            }
            else Assert.Throws<StateLimitException>(() => QueryResources.Execute(relation, options, default,
                result => metrics = result).ToArray());
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        }
        using var empty = new RecordBatch(schema, [], 1);
        Assert.Throws<StateLimitException>(() => Evaluate(Bind("rpad", schema, Literal("x"), Literal(int.MaxValue), Literal("😀")), empty));

        IEnumerable<RecordBatch> Project(int rows, CancellationToken ct)
        {
            using var input = new RecordBatch(schema, [], rows);
            yield return new RecordBatch(output, [project(input, ct)], rows);
        }
    }

    [Fact]
    public void CancellationDuringArgumentEvaluationReachesScalarAndRestoresProjectionContext()
    {
        var schema = new Schema([], null);
        using var input = new RecordBatch(schema, [], 1);
        using var cancellation = new CancellationTokenSource();
        var bound = Bind("substring", schema, Literal("x"), Literal(-1), Literal(1));
        var call = Assert.IsAssignableFrom<MethodCallExpression>(bound.Body);
        var source = Expression.Call(typeof(TextTransformTests).GetMethod(nameof(CancelledInput))!,
            Expression.Constant(cancellation), Expression.Constant("example"));
        var cancelled = bound with { Body = call.Update(null, [source, call.Arguments[1], call.Arguments[2]]) };
        var error = Assert.Throws<OperationCanceledException>(() => cancelled.CompileProjection()(input, cancellation.Token));
        Assert.Equal(cancellation.Token, error.CancellationToken);
        Assert.Equal(new string?[] { "x" }, Evaluate(bound, input));
    }

    public static string CancelledInput(CancellationTokenSource cancellation, string value)
    {
        // Evaluation happens after the row-level cancellation check and before
        // the transform receives its input. This works even with a busy timer queue.
        cancellation.Cancel();
        return value;
    }

    private static object Column(string name) => new { col = name };
    private static object Literal(object? value) => new { lit = value };
    private static ScalarExpression Bind(string op, Schema schema, params object[] args) =>
        ScalarExpression.Bind(JsonSerializer.SerializeToElement(new { op, args }), schema);

    private static RecordBatch Batch(Row[] rows) => new(TextSchema,
        [ArrowValues.Build(StringType.Default, rows.Select(row => (object?)row.Text)),
            ArrowValues.Build(Int32Type.Default, rows.Select(row => (object?)row.Position)),
            ArrowValues.Build(Int32Type.Default, rows.Select(row => (object?)row.Length)),
            ArrowValues.Build(StringType.Default, rows.Select(row => (object?)row.Pad))], rows.Length);

    private static string?[] Evaluate(ScalarExpression expression, RecordBatch input)
    {
        using var result = (StringArray)expression.CompileProjection()(input, default);
        return Enumerable.Range(0, input.Length).Select(row => result.GetString(row)).ToArray();
    }

    private static string? SubstringReference(string? value, int? position, int? length)
    {
        if (value is null || position is null || length is null) return null;
        if (length <= 0) return "";
        var runes = value.EnumerateRunes().Select(rune => rune.ToString()).ToArray();
        long start = position > 0 ? position.Value - 1L : position < 0 ? runes.Length + (long)position.Value : 0;
        long end = start + length.Value;
        return string.Concat(runes.Where((_, index) => index >= Math.Max(0, start) && index < end));
    }

    private static string? PadReference(string? value, int? length, string? pad, bool left)
    {
        if (value is null || length is null || pad is null) return null;
        if (length <= 0) return "";
        var runes = value.EnumerateRunes().Select(rune => rune.ToString()).ToArray();
        if (runes.Length >= length) return string.Concat(runes.Take(length.Value));
        var pads = pad.EnumerateRunes().Select(rune => rune.ToString()).ToArray();
        if (pads.Length == 0) return value;
        string padding = string.Concat(Enumerable.Range(0, length.Value - runes.Length).Select(index => pads[index % pads.Length]));
        return left ? padding + value : value + padding;
    }
}
