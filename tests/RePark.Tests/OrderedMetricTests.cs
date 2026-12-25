using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class OrderedMetricTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-ordered-metric-test-");
    private string Input => Path.Combine(root.FullName, "input.arrows");
    private string Spill => Path.Combine(root.FullName, "spill");
    private static readonly Decimal128Type DecimalType = new(38, 7);

    private EngineOptions Options(bool spill) => new(BatchSize: 2, MaxStateRows: spill ? 3 : 1000,
        MaxMemoryBytes: 64 * 1024, SpillDirectory: spill ? Spill : null, MaxSpillBytes: 8 * 1024 * 1024);

    public OrderedMetricTests()
    {
        Directory.CreateDirectory(Spill);
        WriteInput();
    }

    private void WriteInput(bool empty = false)
    {
        var schema = new Schema([
            new Field("k", Int32Type.Default, true), new Field("score", DoubleType.Default, true),
            new Field("payload", StringType.Default, true), new Field("amount", DecimalType, true)
        ], null);
        (int? Key, double? Score, string? Value, Int128 Amount)[] rows = [
            (1, null, "ignored", 10), (1, 8, "first max", 1234567890123456789),
            (1, -1, null, -1234567890123456789), (null, 0, "null-key", 13),
            (2, null, "no order", 14), (1, 8, "late max", 15),
            (1, -1, "late min", 16), (null, 0, "late null-key", 17),
            (3, double.NaN, "first nan", 18), (3, double.NegativeInfinity, "minimum", 19),
            (3, double.NaN, "late nan", 20), (2, null, "still no order", 21)
        ];
        using var stream = File.Create(Input);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteStart();
        if (!empty)
        {
            foreach (var part in rows.Chunk(4))
            {
                var keys = new Int32Array.Builder();
                var scores = new DoubleArray.Builder();
                var payloads = new StringArray.Builder();
                var amounts = new Decimal128Array.Builder(DecimalType);
                foreach (var (key, score, value, amount) in part)
                {
                    if (key.HasValue) keys.Append(key.Value); else keys.AppendNull();
                    if (score.HasValue) scores.Append(score.Value); else scores.AppendNull();
                    payloads.Append(value);
                    byte[] bytes = new byte[16];
                    BinaryPrimitives.WriteInt128LittleEndian(bytes, amount);
                    amounts.Append(bytes);
                }
                using var batch = new RecordBatch(schema, [keys.Build(), scores.Build(), payloads.Build(), amounts.Build()], part.Length);
                writer.WriteRecordBatch(batch);
            }
        }
        writer.WriteEnd();
    }

    private Relation Bind(JsonElement plan, EngineOptions options, Action<QueryMetrics>? done = null) =>
        QueryEngine.Bind(plan, new Dictionary<string,string> { ["t"] = Input }, options, done);

    private Relation BindSql(string sql, EngineOptions options, Action<QueryMetrics>? done = null) =>
        Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)), options, done);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GroupedMinByAndMaxByPreserveTieOrderAndPayloadType(bool spill)
    {
        QueryMetrics? metrics = null;
        using var plan = JsonDocument.Parse("""
            {"op":"aggregate","input":{"op":"scan","name":"t"},"keys":["k"],"metrics":[
              {"name":"lo","fn":"min_by","column":"payload","orderBy":"score"},
              {"name":"hi","fn":"max_by","column":"payload","orderBy":"score"},
              {"name":"amt","fn":"min_by","column":"amount","orderBy":"score"},
              {"name":"n","fn":"count"}
            ]}
            """);
        Relation relation = Bind(plan.RootElement, Options(spill), m => metrics = m);
        Assert.Equal(StringType.Default, relation.Schema[1].DataType);
        Assert.Equal(DecimalType.Precision, ((Decimal128Type)relation.Schema[3].DataType).Precision);
        Assert.Equal(DecimalType.Scale, ((Decimal128Type)relation.Schema[3].DataType).Scale);
        Assert.True(relation.Schema[3].IsNullable);
        var result = new Dictionary<int, (string?, string?, Int128?, long?)>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                {
                    var amounts = (Decimal128Array)batch.Column(3);
                    result.Add(((Int32Array)batch.Column(0)).GetValue(i) ?? 0,
                        (((StringArray)batch.Column(1)).GetString(i), ((StringArray)batch.Column(2)).GetString(i),
                        amounts.IsNull(i) ? null : BinaryPrimitives.ReadInt128LittleEndian(amounts.GetBytes(i)),
                        ((Int64Array)batch.Column(4)).GetValue(i)));
                }
        Assert.Equal(4, result.Count);
        Assert.Equal(("null-key", "null-key", (Int128?)13, (long?)2), result[0]);
        Assert.Equal((null, "first max", (Int128?)(-1234567890123456789), (long?)5), result[1]);
        Assert.Equal((null, null, null, (long?)2), result[2]);
        Assert.Equal(("minimum", "first nan", (Int128?)19, (long?)3), result[3]);
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(spill, metrics.SpillRuns > 0);
        Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    [Fact]
    public void GlobalSqlSupportsExpressionsAndAnEmptyInput()
    {
        var sql = "SELECT min_by(payload,score), max_by(payload,score + 1) AS hi, "
            + "min_by(score + 2,amount) AS adjusted, max_by(payload,null) AS missing FROM t";
        var relation = BindSql(sql, Options(false));
        Assert.Equal("min_by(payload, score)", relation.Schema[0].Name);
        using (var batch = Assert.Single(relation.Read(default)))
        {
            Assert.Equal("minimum", ((StringArray)batch.Column(0)).GetString(0));
            Assert.Equal("first nan", ((StringArray)batch.Column(1)).GetString(0));
            Assert.Equal(1, ((DoubleArray)batch.Column(2)).GetValue(0));
            Assert.Null(((StringArray)batch.Column(3)).GetString(0));
        }
        WriteInput(empty: true);
        using var emptyBatch = Assert.Single(BindSql(sql, Options(false)).Read(default));
        Assert.Equal(1, emptyBatch.Length);
        Assert.All(emptyBatch.Arrays, a => Assert.True(a.IsNull(0)));
    }

    [Theory]
    [InlineData("SELECT min_by(payload) FROM t")]
    [InlineData("SELECT max_by(payload, score, k) FROM t")]
    [InlineData("SELECT min_by(*, score) FROM t")]
    [InlineData("SELECT min_by(payload, *) FROM t")]
    public void SqlRejectsWrongArity(string sql) => Assert.Throws<FormatException>(() => SqlPlanner.Parse(sql));

    [Theory]
    [InlineData("""{"name":"lo","fn":"min_by","column":"payload"}""")]
    [InlineData("""{"name":"lo","fn":"max_by","orderBy":"score"}""")]
    [InlineData("""{"name":"lo","fn":"min_by","column":"payload","orderBy":"score","orderExpr":{"col":"score"}}""")]
    [InlineData("""{"name":"lo","fn":"max","column":"payload","orderBy":"score"}""")]
    public void NativePlanRejectsInvalidOrderedMetrics(string metric)
    {
        using var plan = JsonDocument.Parse($$"""
            {"op":"aggregate","input":{"op":"scan","name":"t"},"keys":[],"metrics":[{{metric}}]}
            """);
        Assert.Throws<ArgumentException>(() => Bind(plan.RootElement, Options(false)));
    }

    [Fact]
    public void StringOrderUsesUnicodeScalarOrderingAndNullsAreIgnored()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("text", StringType.Default, true)], null);
        using (var stream = File.Create(Input))
        using (var writer = new ArrowStreamWriter(stream, schema))
        {
            using var batch = new RecordBatch(schema, [
                new Int64Array.Builder().AppendRange([1, 2, 3, 4, 5]).Build(),
                new StringArray.Builder().AppendRange(["\U00010000", "\uE000", "\U00010000", null!, "\uE000"]).Build()
            ], 5);
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        using var result = Assert.Single(BindSql("SELECT min_by(id,text) AS lo,max_by(id,text) AS hi FROM t", Options(false)).Read(default));
        Assert.Equal(2L, ((Int64Array)result.Column(0)).GetValue(0));
        Assert.Equal(1L, ((Int64Array)result.Column(1)).GetValue(0));
    }

    [Theory]
    [InlineData("SELECT min_by(text,id) FROM t")]
    [InlineData("SELECT max_by(id,text) FROM t")]
    [InlineData("SELECT max_by(text,text) FROM t")]
    public void WinningVariableLengthOrderAndPayloadAreCharged(string sql)
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("text", StringType.Default, true)], null);
        using (var stream = File.Create(Input))
        using (var writer = new ArrowStreamWriter(stream, schema))
        {
            using var batch = new RecordBatch(schema, [
                new Int64Array.Builder().Append(1).Build(),
                new StringArray.Builder().Append(new string('x', 4096)).Build()
            ], 1);
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        QueryMetrics? metrics = null;
        var relation = BindSql(sql, Options(false) with { MaxMemoryBytes = 4096 }, m => metrics = m);
        Assert.Throws<StateLimitException>(() => relation.Read(default).ToList());
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, 4096);
    }

    [Fact]
    public void CancellingSpilledOrderedMetricsReleasesOwnedState()
    {
        QueryMetrics? metrics = null;
        var relation = BindSql("SELECT k,min_by(payload,score) AS lo,max_by(amount,score) AS hi FROM t GROUP BY k",
            Options(true), m => metrics = m);
        using var cts = new CancellationTokenSource();
        using var iter = relation.Read(cts.Token).GetEnumerator();
        Assert.True(iter.MoveNext());
        using var first = iter.Current;
        cts.Cancel();
        Assert.Throws<OperationCanceledException>(() => iter.MoveNext());
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
