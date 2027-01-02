using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class SqlStringPredicateTests
{
    private static readonly Schema InputSchema = new([
        new Field("s", StringType.Default, true), new Field("p", StringType.Default, true),
        new Field("n", Int32Type.Default, false)], null);

    private static JsonElement Predicate(string op, object? right, string? escape = null, bool dynamic = false)
    {
        var node = new Dictionary<string, object?>
        {
            ["op"] = op, ["left"] = new { col = "s" },
            ["right"] = dynamic ? new { col = "p" } : new { lit = right }
        };
        if (escape is not null) node["escape"] = escape;
        return JsonSerializer.SerializeToElement(node);
    }

    private static RecordBatch Input(string?[] values, string?[] patterns)
    {
        var text = new StringArray.Builder();
        var pattern = new StringArray.Builder();
        foreach (var value in values)
            if (value is null) text.AppendNull(); else text.Append(value);
        foreach (var value in patterns)
            if (value is null) pattern.AppendNull(); else pattern.Append(value);
        return new(InputSchema, [text.Build(), pattern.Build(),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, values.Length)).Build()], values.Length);
    }

    [Theory]
    [InlineData("like", "")]
    [InlineData("like", "%")]
    [InlineData("like", "%%")]
    [InlineData("like", "%special%requests%")]
    [InlineData("like", "%special%requests")]
    [InlineData("like", "%special%%requests%")]
    [InlineData("like", "%aaa%aa")]
    [InlineData("contains", "special")]
    [InlineData("like", "forest%")]
    [InlineData("like", "%a%aa")]
    [InlineData("like", "aa%aa")]
    [InlineData("like", "a%%a%a%")]
    [InlineData("like", "aa")]
    [InlineData("like", "🍎%é%")]
    [InlineData("like", "%\0%")]
    [InlineData("contains", "%_")]
    [InlineData("startsWith", "a%")]
    [InlineData("endsWith", "_")]
    [InlineData("contains", "")]
    [InlineData("contains", "🍎")]
    [InlineData("like", "%_%", false)]
    [InlineData("like", "a\\%", false)]
    [InlineData("like", "%�%", false)]
    [InlineData("like", "%%%%%%%%%", false)]
    public void SearchMasksMatchScalarOnSlicesAndNullableNegation(string op, string pattern, bool typed = true)
    {
        string?[] corpus = ["", null, "a", "aa", "aaa", "aaaa", "aaaaa", "a%_", "a%", "\0", "a\nb",
            "🍎😀é", "🍎é", "🍎", "é", "é", "special requests", "requests special", "specialrequests",
            "forest", "forest🍎", "a forest", "�", "SPEcial requests",
            // The raw buffer contains a hit spanning three row boundaries.
            "spe", "", null, "cial requests", "spe", "cialspecial requests", "special requests!"];
        var values = Enumerable.Range(0, 204).Select(i => corpus[i % corpus.Length]).ToArray();
        using var source = Input(values, values);
        using var slice = source.Slice(7, 193);
        var predicate = Predicate(op, pattern);
        foreach (var node in new[] { predicate, JsonSerializer.SerializeToElement(new { op = "not", arg = predicate }) })
        {
            var scalar = ScalarExpression.Bind(node, InputSchema).CompilePredicate();
            var expected = Enumerable.Range(0, slice.Length).Where(i => scalar(slice, i) == true).ToArray();
            foreach (bool enabled in new[] { true, false })
            {
                var select = FilterKernel.BindChecked(node, InputSchema, enabled, out bool total);
                Assert.Equal(typed && enabled, total);
                var rows = new int[slice.Length];
                QueryMetrics? metrics = null;
                var relation = new Relation(InputSchema, Read);
                Assert.Empty(QueryResources.Execute(relation, new(), default, result => metrics = result));
                Assert.Equal(total ? slice.Length : 0, metrics!.BatchPredicateRows);

                IEnumerable<RecordBatch> Read(CancellationToken token)
                {
                    int count = select(slice, rows, token);
                    Assert.Equal(expected, rows[..count]);
                    yield break;
                }
            }
        }
    }

    [Fact]
    public void SearchMasksPreserveValidationAndScalarFallback()
    {
        Assert.Throws<ArgumentException>(() => FilterKernel.Bind(Predicate("like", "bad\\x"), InputSchema, true));
        foreach (var node in new[] { Predicate("like", "%", dynamic: true), Predicate("like", "a!%", "!"),
            Predicate("like", new string('x', 1025)), Predicate("contains", null) })
        {
            FilterKernel.BindChecked(node, InputSchema, true, out bool total);
            Assert.False(total);
        }
    }

    [Theory]
    [InlineData("", "", true)]
    [InlineData("", "%", true)]
    [InlineData("", "_", false)]
    [InlineData("abc", "b", false)]
    [InlineData("abc", "a", false)]
    [InlineData("abc", "a_c", true)]
    [InlineData("abc", "%b%", true)]
    [InlineData("abc", "%bc", true)]
    [InlineData("abc", "ab%", true)]
    [InlineData("abc", "%d%", false)]
    [InlineData("abc", "%a%a%", false)]
    [InlineData("aaab", "%aab", true)]
    [InlineData("aaaaa", "%aa%aa", true)]
    [InlineData("😀", "_", true)]
    [InlineData("𝄞", "__", false)]
    [InlineData("a😀b", "a_b", true)]
    [InlineData("é😀é", "____", true)]
    [InlineData("é😀é", "___", false)]
    [InlineData("a\nb", "a%b", true)]
    [InlineData("\n\0", "__", true)]
    [InlineData("İ", "i", false)]
    [InlineData("percent%_\\", "percent\\%\\_\\\\", true)]
    public void LikeAnchorsOrdinalPatternsAndCountsUnicodeScalars(string value, string pattern, bool expected)
    {
        using var input = Input([value], [pattern]);
        foreach (bool dynamic in new[] { false, true })
        {
            var expression = ScalarExpression.Bind(Predicate("like", pattern, dynamic: dynamic), InputSchema);
            Assert.Equal(expected, expression.CompilePredicate()(input, 0));
        }
    }

    [Theory]
    [InlineData("a_hello", "a!_%", "!")]
    [InlineData("!", "!!", "!")]
    [InlineData("%", "😀%", "😀")]
    [InlineData("%", "%%", "%")]
    [InlineData("_", "__", "_")]
    public void EscapeMayBeOneUnicodeScalarAndEscapesItself(string value, string pattern, string escape)
    {
        using var input = Input([value], [pattern]);
        foreach (bool dynamic in new[] { false, true })
            Assert.True(ScalarExpression.Bind(Predicate("like", pattern, escape, dynamic), InputSchema)
                .CompilePredicate()(input, 0));
    }

    [Theory]
    [InlineData("contains")]
    [InlineData("startsWith")]
    [InlineData("endsWith")]
    [InlineData("like")]
    public void NullOperandsPropagateAndEmptyNeedlesMatchNonnullStrings(string op)
    {
        using var input = Input(["abc", null, "", "abc"], [null, "%", "", ""]);
        var dynamic = ScalarExpression.Bind(Predicate(op, null, dynamic: true), InputSchema);
        var read = dynamic.CompilePredicate();
        Assert.True(dynamic.Nullable);
        Assert.Null(read(input, 0));
        Assert.Null(read(input, 1));
        Assert.True(read(input, 2));
        Assert.Equal(op != "like", read(input, 3));
        var nullLiteral = ScalarExpression.Bind(Predicate(op, null), InputSchema).CompilePredicate();
        Assert.Null(nullLiteral(input, 3));
    }

    [Theory]
    [InlineData("contains", "b", true)]
    [InlineData("startsWith", "b", false)]
    [InlineData("endsWith", "b", false)]
    [InlineData("startsWith", "a", true)]
    [InlineData("endsWith", "c", true)]
    [InlineData("contains", "%", false)]
    [InlineData("contains", "B", false)]
    public void StringSearchFunctionsUseLiteralOrdinalNeedles(string op, string needle, bool expected)
    {
        using var input = Input(["abc"], [needle]);
        foreach (bool dynamic in new[] { false, true })
            Assert.Equal(expected, ScalarExpression.Bind(Predicate(op, needle, dynamic: dynamic), InputSchema)
                .CompilePredicate()(input, 0));
    }

    [Theory]
    [InlineData("\\")]
    [InlineData("a\\q")]
    [InlineData("\\a%")]
    public void InvalidPatternEscapesRaiseForLiteralAndDynamicPatterns(string pattern)
    {
        Assert.Contains("LIKE", Assert.Throws<ArgumentException>(() =>
            ScalarExpression.Bind(Predicate("like", pattern), InputSchema)).Message);
        using var input = Input(["unrelated"], [pattern]);
        var read = ScalarExpression.Bind(Predicate("like", null, dynamic: true), InputSchema).CompilePredicate();
        Assert.Contains("LIKE", Assert.Throws<ArgumentException>(() => read(input, 0)).Message);
    }

    [Theory]
    [InlineData("")]
    [InlineData("ab")]
    [InlineData("😀x")]
    public void EscapeRequiresExactlyOneUnicodeScalar(string escape) =>
        Assert.Contains("ESCAPE", Assert.Throws<ArgumentException>(() =>
            ScalarExpression.Bind(Predicate("like", "%", escape), InputSchema)).Message);

    [Theory]
    [InlineData("like")]
    [InlineData("contains")]
    [InlineData("startsWith")]
    [InlineData("endsWith")]
    public void NonstringOperandsAreRejected(string op)
    {
        Assert.Throws<ArgumentException>(() => ScalarExpression.Bind(Predicate(op, 1), InputSchema));
        var node = JsonSerializer.SerializeToElement(new { op, left = new { col = "n" }, right = new { lit = "1" } });
        Assert.Throws<ArgumentException>(() => ScalarExpression.Bind(node, InputSchema));
    }

    [Fact]
    public void DynamicPatternsRemainIndependentAcrossArrowOffsetsBatchesAndExecutions()
    {
        string?[] values = ["😀", "a_b", "abc", null, "", "x%", "a\\b", "é😀", "abc", "abc"];
        string?[] patterns = ["_", "a\\_b", "%bc", "%", "", "x\\%", "a\\\\b", "__", null, "%x%"];
        var expected = new bool?[] { true, true, true, null, true, true, true, true, null, false };
        string path = Path.GetTempFileName();
        try
        {
            using (var input = Input(values, patterns))
            using (var writer = new ArrowStreamWriter(File.Create(path), InputSchema))
            {
                writer.WriteStart();
                writer.WriteRecordBatch(input);
                writer.WriteEnd();
            }
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "project", input = new { op = "scan", name = "input" },
                columns = new[] { new { name = "matched", expr = Predicate("like", null, dynamic: true) } }
            });
            QueryMetrics? metrics = null;
            var query = QueryEngine.Bind(plan, new Dictionary<string, string> { ["input"] = path },
                new(BatchSize: 3, MaxMemoryBytes: 64 * 1024), m => metrics = m);
            for (int execution = 0; execution < 2; execution++)
            {
                var actual = new List<bool?>();
                foreach (var batch in query.Read(default))
                    using (batch) actual.AddRange(((BooleanArray)batch.Column(0)).ToArray());
                Assert.Equal(expected, actual);
                Assert.Equal(0, metrics!.CurrentMemoryBytes);
            }
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void LongValidPatternsAndManyWildcardsDoNotNeedRecursionOrRegex()
    {
        string literal = new('a', 100_000);
        string value = literal + "😀tail";
        string[] patterns = [literal + "_tail", "%" + literal + "_tail", string.Concat(Enumerable.Repeat("%a", 4000)) + "%tail"];
        using var input = Input([value], [""]);
        foreach (string pattern in patterns)
            Assert.True(ScalarExpression.Bind(Predicate("like", pattern), InputSchema).CompilePredicate()(input, 0));
        string failing = "%" + new string('a', 512) + "b";
        Assert.False(ScalarExpression.Bind(Predicate("like", failing), InputSchema).CompilePredicate()(input, 0));
    }
}
