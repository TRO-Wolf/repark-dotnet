using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class StringPredicateTests : IDisposable
{
    private const int Rows = 1109;
    private readonly string path = Path.GetTempFileName();
    private static readonly string[] BrassTypes = (from size in new[] { "STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO" }
        from finish in new[] { "ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED" }
        select $"{size} {finish} BRASS").ToArray();
    private static readonly byte[]?[] Keys = new byte[]?[] {
        null, [], Encoding.UTF8.GetBytes("A"), [0], Encoding.UTF8.GetBytes("A\0"),
        Encoding.UTF8.GetBytes("é"), Encoding.UTF8.GetBytes("😀"), [0xff], [0xfe],
        Encoding.UTF8.GetBytes("�"), Encoding.UTF8.GetBytes("AIR"), Encoding.UTF8.GetBytes("AIR REG"),
        Encoding.UTF8.GetBytes("SM CASE"), Encoding.UTF8.GetBytes("SM BOX"), Encoding.UTF8.GetBytes("SM PACK"),
        Encoding.UTF8.GetBytes("SM PKG"), Encoding.UTF8.GetBytes("abcdefgh-one"), Encoding.UTF8.GetBytes("abcdefgh-two"),
        Encoding.UTF8.GetBytes("abcdefgh-bad"), Encoding.UTF8.GetBytes("1234567"), Encoding.UTF8.GetBytes("12345678"),
        Encoding.UTF8.GetBytes("123456789"), Encoding.UTF8.GetBytes("DELIVER IN PERSON"),
        Encoding.UTF8.GetBytes("é😀é😀é😀"), [0xe2, 0x82], [0xef, 0xbf, 0xbd, 0], [0xff, 0]
    }.Concat(BrassTypes.Select(Encoding.UTF8.GetBytes)).ToArray();

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(31)]
    [InlineData(63)]
    [InlineData(64)]
    [InlineData(65)]
    [InlineData(79)]
    [InlineData(1025)]
    public void Utf8MasksMatchScalarAcrossNullsSlicesAndChunkBoundaries(int batchSize)
    {
        Write(Rows);
        string[] predicates = [
            "s = 'AIR'", "s <> 'AIR'", "'AIR' = s", "'AIR' <> s", "s = ''", "s <> ''",
            "s = 'é'", "s = '😀'", "s = '�'", "s <> '�'", "NOT (s = '�')", "NOT (s <> 'AIR')",
            "s = '\0'", "s = 'A\0'", "s = '' OR s = '\0' OR s = 'A' OR s = 'A\0'",
            "s = other", "s <> other", "NOT (s = other)", "missing = ''", "NOT (missing = '')",
            "s = '😀' OR s = 'SHIP'", "NOT (s = '😀' OR s = 'SHIP')",
            "s = 'A' OR s = '\0'", "s = '12345678' OR s = 'abcdefgh'", "s = 'é' OR s = 'A\0'",
            // Different widths can have the same zero-padded prefix.
            "s = '' OR s = 'A'", "s = 'A' OR s = 'é'", "NOT (s = 'A\0' OR s = 'B')",
            "s = '12345678' OR s = '1234567'", "s = '12345678' OR s = '123456789'",
            "s = 'AIR' OR s = 'AIR REG'", "NOT (s = 'AIR' OR s = 'AIR REG')",
            "s = 'SM CASE' OR s = 'SM BOX' OR s = 'SM PACK' OR s = 'SM PKG'",
            "s = '' OR s = 'A' OR s = 'é' OR s = '😀' OR s = '�' OR s = '12345678'",
            "s = 'abcdefgh-one' OR s = 'abcdefgh-two' OR s = 'absent01' OR s = 'absent02' OR s = 'absent03'",
            "s = 'abcdefgh-one' OR s = 'abcdefgh-two'", "s = 'é😀é😀é😀'",
            "('AIR' = s OR s = 'AIR') OR (s = 'AIR REG' OR 'AIR REG' = s)",
            "s = 'AIR' OR other = 'AIR REG'", "s = 'AIR' OR s <> 'SM CASE'",
            "(s = 'AIR' OR s = 'AIR REG') AND other <> ''",
            "NOT ((s = 'AIR' OR s = 'AIR REG') AND other <> '')",
            "NOT ((s = 'AIR' OR s = 'AIR REG') AND 'SHIP' = other)",
            "missing = '' OR s = 'AIR'", "NOT (missing = '' AND s = 'AIR')",
            "(s = 'AIR' AND id < 900) OR (s = 'AIR REG' AND id > 64)",
            "s = '1234567' OR s = '12345678' OR s = '123456789'"
        ];
        foreach (string predicate in predicates)
        {
            QueryMetrics? baseline = null, fast = null;
            var expected = ReadIds(Bind($"SELECT id FROM t WHERE {predicate}", batchSize, false, m => baseline = m));
            var actual = ReadIds(Bind($"SELECT id FROM t WHERE {predicate}", batchSize, true, m => fast = m));
            Assert.True(expected.SequenceEqual(actual), $"Scalar/mask disagreement: {predicate}, batch size {batchSize}");
            Assert.Equal(0, baseline!.BatchPredicateRows);
            Assert.Equal(Rows, fast!.BatchPredicateRows);
        }
    }

    [Fact]
    public void MalformedUtf8DoesNotEqualEncodedReplacementAndPrefixesRemainExact()
    {
        Write(Keys.Length);
        foreach (bool enabled in new[] { false, true })
        {
            Assert.Equal([9], ReadIds(Bind("SELECT id FROM t WHERE s = '�'", 3, enabled)));
            Assert.Equal([5, 8, 9], ReadIds(Bind("SELECT id FROM t WHERE s = '�' OR s = 'é' OR other = '�'", 3, enabled)));
            Assert.Equal([16, 17], ReadIds(Bind("SELECT id FROM t WHERE s = 'abcdefgh-one' OR s = 'abcdefgh-two' " +
                "OR s = 'absent01' OR s = 'absent02' OR s = 'absent03'", 3, enabled)));
            Assert.Equal([19, 20, 21], ReadIds(Bind("SELECT id FROM t WHERE s = '1234567' OR s = '12345678' OR s = '123456789'", 3, enabled)));
        }
    }

    [Fact]
    public void BenchmarkQ2AndQ19MembershipShapesUseMasks()
    {
        Write(Rows);
        string brass = string.Join(" OR ", BrassTypes.Select(value => $"p_type = '{value}'"));
        string[] queries = [
            $"SELECT id FROM (SELECT id,s AS p_type,15 AS p_size FROM t) AS p WHERE p_size = 15 AND ({brass})",
            "SELECT id FROM (SELECT id,s AS l_shipmode,other AS l_shipinstruct FROM t) AS l " +
                "WHERE (l_shipmode = 'AIR' OR l_shipmode = 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON'",
            "SELECT id FROM (SELECT id,s AS p_container FROM t) AS p WHERE p_container = 'SM CASE' " +
                "OR p_container = 'SM BOX' OR p_container = 'SM PACK' OR p_container = 'SM PKG'"
        ];
        foreach (string sql in queries)
        {
            QueryMetrics? metrics = null;
            Assert.Equal(ReadIds(Bind(sql, 65, false)), ReadIds(Bind(sql, 65, true, m => metrics = m)));
            Assert.Equal(Rows, metrics!.BatchPredicateRows);
        }
    }

    [Fact]
    public void UnsupportedStringExpressionsRetainScalarAndShortCircuitErrors()
    {
        Write(Rows);
        string[] predicates = ["s = NULL", "s = 'AIR' OR s = NULL", "upper(s) = 'AIR'", "s < 'AIR'",
            "s = CAST('AIR' AS STRING)", "id >= 0 OR (s = 'AIR' AND CAST('bad' AS BIGINT) > 0)",
            "id < 0 AND (s = 'AIR' OR CAST('bad' AS BIGINT) > 0)"];
        foreach (string predicate in predicates)
        {
            QueryMetrics? metrics = null;
            Assert.Equal(ReadIds(Bind($"SELECT id FROM t WHERE {predicate}", 65, false)),
                ReadIds(Bind($"SELECT id FROM t WHERE {predicate}", 65, true, m => metrics = m)));
            Assert.Equal(0, metrics!.BatchPredicateRows);
        }
        foreach (bool enabled in new[] { false, true })
        {
            Assert.Throws<ArgumentException>(() => Bind("SELECT id FROM t WHERE s = 1", 65, enabled));
            Assert.Throws<OverflowException>(() => ReadIds(Bind(
                "SELECT id FROM t WHERE s = 'AIR' AND id + 2147483647 > 0", 65, enabled)));
            Assert.Throws<FormatException>(() => ReadIds(Bind(
                "SELECT id FROM t WHERE s = 'AIR' OR CAST('bad' AS BIGINT) > 0", 65, enabled)));
        }
    }

    private Relation Bind(string sql, int batchSize, bool enabled, Action<QueryMetrics>? completed = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = path }, new(BatchSize: batchSize) { BatchPredicates = enabled }, completed);

    private static int[] ReadIds(Relation relation)
    {
        var ids = new List<int>();
        foreach (var batch in relation.Read(default))
            using (batch) ids.AddRange(((Int32Array)batch.Column(0)).ToArray().Select(value => value!.Value));
        return ids.ToArray();
    }

    private void Write(int rows)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("s", StringType.Default, true),
            new Field("other", StringType.Default, true), new Field("missing", StringType.Default, true)], null);
        var strings = new StringArray.Builder();
        var other = new StringArray.Builder();
        var missing = new StringArray.Builder();
        for (int row = 0; row < rows; row++)
        {
            Append(strings, Keys[row % Keys.Length]);
            Append(other, Keys[row % 3 == 0 ? row % Keys.Length : (row + 1) % Keys.Length]);
            missing.AppendNull();
        }
        using var batch = new RecordBatch(schema, [new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build(),
            strings.Build(), other.Build(), missing.Build()], rows);
        using var writer = new ArrowStreamWriter(File.Create(path), schema);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();

        static void Append(StringArray.Builder builder, byte[]? value)
        {
            if (value is null) builder.AppendNull(); else builder.Append(value);
        }
    }

    public void Dispose() => File.Delete(path);
}
