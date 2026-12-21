using System.Numerics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class UnboxedJoinKeyAndFilteredStringGroupTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-join-groups-");
    private string Spill => root.FullName;

    [Fact]
    public void UnboxedIntegerJoinStaysResidentAt64MiBWhileStringKeySpillsUnderTightBudget()
    {
        const int buildRows = 37_500;
        var buildSchema = new Schema([
            new Field("k", Int32Type.Default, false),
            new Field("name", StringType.Default, false),
            new Field("bal", new Decimal128Type(15, 2), false),
            new Field("nation", Int32Type.Default, false),
            new Field("addr", StringType.Default, false),
            new Field("phone", StringType.Default, false),
            new Field("comment", StringType.Default, false)
        ], null);
        var probeSchema = new Schema([
            new Field("k", Int32Type.Default, false),
            new Field("amt", Int64Type.Default, false)
        ], null);

        IEnumerable<RecordBatch> Build(CancellationToken ct)
        {
            const int chunk = 18_750;
            for (int start = 0; start < buildRows; start += chunk)
            {
                ct.ThrowIfCancellationRequested();
                int n = Math.Min(chunk, buildRows - start);
                var kb = new Int32Array.Builder();
                var nb = new StringArray.Builder();
                var bb = new Decimal128Array.Builder(new Decimal128Type(15, 2));
                var natb = new Int32Array.Builder();
                var ab = new StringArray.Builder();
                var pb = new StringArray.Builder();
                var cb = new StringArray.Builder();
                for (int i = 0; i < n; i++)
                {
                    int id = start + i;
                    kb.Append(id);
                    nb.Append($"Customer#{id:D9}");
                    DecimalMath.Append(bb, id * 100);
                    natb.Append(id % 25);
                    ab.Append($"Address street {id}");
                    pb.Append($"15-123-{id % 10000:D4}");
                    cb.Append($"comment payload row {id}");
                }
                yield return new RecordBatch(buildSchema,
                    [kb.Build(), nb.Build(), bb.Build(), natb.Build(), ab.Build(), pb.Build(), cb.Build()], n);
            }
        }

        IEnumerable<RecordBatch> Probe(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            var kb = new Int32Array.Builder();
            var ab = new Int64Array.Builder();
            for (int i = 0; i < 200; i++)
            {
                kb.Append(i * 150);
                ab.Append(i + 1);
            }
            yield return new RecordBatch(probeSchema, [kb.Build(), ab.Build()], 200);
        }

        var options = new EngineOptions(BatchSize: 1024, MaxStateRows: 1_000_000,
            MaxMemoryBytes: 64L << 20, SpillDirectory: Spill);
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "k" }, how = "inner" });
        var relation = RelationalOps.Join(node,
            input => input.GetInt32() == 0 ? new Relation(probeSchema, Probe) : new Relation(buildSchema, Build),
            options);
        QueryMetrics? metrics = null;
        long matched = 0, sumAmt = 0;
        foreach (var batch in QueryResources.Execute(relation, options, default, m => metrics = m))
        {
            using (batch)
            {
                matched += batch.Length;
                var amt = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++) sumAmt += amt.Values[i];
            }
        }
        Assert.Equal(200, matched);
        Assert.Equal(200L * 201 / 2, sumAmt);
        var decision = Assert.Single(metrics!.SpillJoinDecisions);
        Assert.Equal(buildRows, decision.BuildRows);
        Assert.False(decision.BuildSpilled);
        Assert.Equal(0, metrics.SpillRuns);
        Assert.Equal(buildRows, metrics.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(4, false)]
    [InlineData(1, true)]
    [InlineData(4, true)]
    public void FilteredStringGroupsMatchReferenceAcrossSpillParallelismWideDecimalsAndLateKeys(
        int workers, bool highCardinality)
    {
        var dec = new Decimal128Type(12, 2);
        var schema = new Schema([
            new Field("flag", StringType.Default, false),
            new Field("status", StringType.Default, false),
            new Field("qty", dec, false),
            new Field("price", dec, false),
            new Field("disc", dec, false),
            new Field("tax", dec, false),
            new Field("ship", Int32Type.Default, false)
        ], null);

        string path = Path.Combine(root.FullName, $"q1_{workers}_{highCardinality}.parquet");
        var fb = new StringArray.Builder();
        var sb = new StringArray.Builder();
        var qb = new Decimal128Array.Builder(dec);
        var pb = new Decimal128Array.Builder(dec);
        var db = new Decimal128Array.Builder(dec);
        var tb = new Decimal128Array.Builder(dec);
        var shipb = new Int32Array.Builder();
        int totalRows = 12_000;
        for (int i = 0; i < totalRows; i++)
        {
            string flag = highCardinality
                ? $"G{i % 240:D3}"
                : i == 9000 ? "LATE_KEY_LONG" : i == 9500 ? "é" : (i % 3) switch { 0 => "A", 1 => "N", _ => "R" };
            string status = highCardinality ? $"S{i % 5}" : (i % 2 == 0 ? "F" : "O");
            fb.Append(flag);
            sb.Append(status);
            DecimalMath.Append(qb, (i % 50 + 1) * 100);
            DecimalMath.Append(pb, (i % 1000 + 100) * 100);
            DecimalMath.Append(db, i % 10);
            DecimalMath.Append(tb, i % 8);
            shipb.Append(i % 10 == 0 ? 0 : 1);
        }
        using (var batch = new RecordBatch(schema,
            [fb.Build(), sb.Build(), qb.Build(), pb.Build(), db.Build(), tb.Build(), shipb.Build()], totalRows))
            WriteParquet(path, batch, rowGroupSize: 6000);

        string sql = """
            SELECT flag, status,
                SUM(qty) AS sq,
                SUM(price) AS sp,
                SUM(price * (1 - disc)) AS sdp,
                SUM(price * (1 - disc) * (1 + tax)) AS sc,
                AVG(qty) AS aq,
                AVG(price) AS ap,
                AVG(disc) AS ad,
                COUNT(*) AS cnt
            FROM t
            WHERE ship > 0
            GROUP BY flag, status
            ORDER BY flag, status
            """;

        var baseOptions = new EngineOptions(
            BatchSize: 8192,
            MaxStateRows: highCardinality ? 128 : 100_000,
            MaxMemoryBytes: highCardinality ? 1L << 20 : 64L << 20,
            SpillDirectory: Spill)
        {
            ExecutionParallelism = workers,
            ParquetParallelism = 1
        };

        using var doc = JsonDocument.Parse(
            SqlPlanner.Parse(sql, name => new JsonObject { ["op"] = "parquet", ["name"] = name }).ToJsonString());
        var plan = doc.RootElement;
        var sources = new Dictionary<string, string> { ["t"] = path };
        var expected = Collect(QueryEngine.Bind(plan, sources,
            baseOptions with { FuseFilteredAggregate = false, AdaptiveAggregation = false }));
        QueryMetrics? metrics = null;
        var actual = Collect(QueryEngine.Bind(plan, sources, baseOptions, m => metrics = m));

        Assert.Equal(expected, actual);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (!highCardinality)
        {
            Assert.Equal(0, metrics.SpillRuns);
            Assert.Equal((long)(totalRows - totalRows / 10) * 2, metrics.AdjustedProductRows);
        }
        else
        {
            Assert.True(metrics.SpillRuns > 0);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void FilteredStringGroupsOverflowAndCancellationReleaseAllMemory(int workers)
    {
        var wide = new Decimal128Type(38, 0);
        var schema = new Schema([
            new Field("flag", StringType.Default, false),
            new Field("price", wide, false),
            new Field("disc", wide, false),
            new Field("ship", Int32Type.Default, false)
        ], null);
        string path = Path.Combine(root.FullName, $"ovf_{workers}.parquet");
        Int128 huge = (Int128)BigInteger.Pow(10, 37);
        var fb = new StringArray.Builder();
        var pb = new Decimal128Array.Builder(wide);
        var db = new Decimal128Array.Builder(wide);
        var sb = new Int32Array.Builder();
        for (int i = 0; i < 8200; i++)
        {
            fb.Append(i % 2 == 0 ? "A" : "B");
            DecimalMath.Append(pb, i == 6500 ? huge : 10);
            DecimalMath.Append(db, i == 6500 ? 100 : 1);
            sb.Append(1);
        }
        using (var batch = new RecordBatch(schema, [fb.Build(), pb.Build(), db.Build(), sb.Build()], 8200))
            WriteParquet(path, batch, rowGroupSize: 4100);

        using var doc = JsonDocument.Parse(
            SqlPlanner.Parse(
                "SELECT flag, SUM(price * (1 + disc)) AS s, COUNT(*) AS n FROM t WHERE ship > 0 GROUP BY flag",
                name => new JsonObject { ["op"] = "parquet", ["name"] = name }).ToJsonString());
        var plan = doc.RootElement;
        var sources = new Dictionary<string, string> { ["t"] = path };
        var options = new EngineOptions(BatchSize: 4100, MaxMemoryBytes: 64L << 20, SpillDirectory: Spill)
        {
            ExecutionParallelism = workers,
            ParquetParallelism = 1
        };

        QueryMetrics? metrics = null;
        Assert.Throws<OverflowException>(() =>
            Collect(QueryEngine.Bind(plan, sources, options, m => metrics = m)));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    private static List<object?[]> Collect(Relation relation)
    {
        var rows = new List<object?[]>();
        foreach (var batch in relation.Read(default))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new object?[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++) row[c] = ArrowValues.Get(batch.Column(c), r);
                    rows.Add(row);
                }
            }
        }
        return rows;
    }

    private static void WriteParquet(string path, RecordBatch batch, int rowGroupSize)
    {
        using var writer = new ParquetSharp.Arrow.FileWriter(path, batch.Schema);
        writer.WriteRecordBatch(batch, rowGroupSize);
        writer.Close();
    }

    public void Dispose() => root.Delete(true);
}
