using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class FrameApiParityTests : IDisposable
{
    private readonly string root = Path.Combine(Path.GetTempPath(), $"qengine-parity-{Guid.NewGuid():N}");

    public FrameApiParityTests() => Directory.CreateDirectory(root);

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, true);
    }

    private string WriteIpc(string name, Schema schema, IEnumerable<IArrowArray> columns, int length)
    {
        string path = Path.Combine(root, name + ".arrows");
        using var batch = new RecordBatch(schema, columns, length);
        using var stream = File.Create(path);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        return path;
    }

    private static List<RecordBatch> RunSql(string sql, IReadOnlyDictionary<string, string> sources, EngineOptions? options = null)
    {
        var plan = SqlPlanner.Parse(sql);
        using var doc = JsonDocument.Parse(plan.ToJsonString());
        var relation = QueryEngine.Bind(doc.RootElement, sources, options ?? new EngineOptions());
        var result = new List<RecordBatch>();
        foreach (var batch in relation.Read(CancellationToken.None)) result.Add(batch);
        return result;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void FullAndRightOuterJoinsPreserveUnmatchedNullKeysAcrossMemoryAndSpill(bool spill)
    {
        string spillDir = Path.Combine(root, spill ? "spill-on" : "spill-off");
        Directory.CreateDirectory(spillDir);
        var leftSchema = new Schema([new Field("k", Int64Type.Default, true), new Field("lv", StringType.Default, true)], null);
        var rightSchema = new Schema([new Field("k", Int64Type.Default, true), new Field("rv", Int64Type.Default, true)], null);

        var leftPath = WriteIpc("left", leftSchema, [
            new Int64Array.Builder().Append(1).Append(2).AppendNull().Build(),
            new StringArray.Builder().Append("a").Append("b").Append("ln").Build()
        ], 3);
        var rightPath = WriteIpc("right", rightSchema, [
            new Int64Array.Builder().Append(2).Append(3).AppendNull().Build(),
            new Int64Array.Builder().Append(20).Append(30).Append(99).Build()
        ], 3);
        var sources = new Dictionary<string, string> { ["l"] = leftPath, ["r"] = rightPath };
        var opts = spill ? new EngineOptions(BatchSize: 2, MaxStateRows: 1000, MaxMemoryBytes: 128 << 10, SpillDirectory: spillDir) : new EngineOptions();

        var fullBatches = RunSql("SELECT * FROM l FULL OUTER JOIN r USING (k)", sources, opts);
        try
        {
            var rows = fullBatches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => (
                ((Int64Array)b.Column(0)).GetValue(i),
                ((StringArray)b.Column(1)).GetString(i),
                ((Int64Array)b.Column(2)).GetValue(i)))).OrderBy(r => (r.Item1 is null, r.Item1 ?? 0, r.Item2 ?? "", r.Item3 ?? 0)).ToList();
            Assert.Equal([
                (1L, "a", null),
                (2L, "b", 20L),
                (3L, null, 30L),
                (null, null, 99L),
                (null, "ln", null),
            ], rows);
        }
        finally { foreach (var b in fullBatches) b.Dispose(); }

        var rightBatches = RunSql("SELECT * FROM l RIGHT OUTER JOIN r USING (k)", sources, opts);
        try
        {
            var rows = rightBatches.SelectMany(b => Enumerable.Range(0, b.Length).Select(i => (
                ((Int64Array)b.Column(0)).GetValue(i),
                ((StringArray)b.Column(1)).GetString(i),
                ((Int64Array)b.Column(2)).GetValue(i)))).OrderBy(r => (r.Item1 is null, r.Item1 ?? 0, r.Item3 ?? 0)).ToList();
            Assert.Equal([(2L, "b", 20L), (3L, null, 30L), (null, null, 99L)], rows);
        }
        finally { foreach (var b in rightBatches) b.Dispose(); }
    }

    [Fact]
    public void CheckedModuloOverflowAbsAndRepeatGuardBehaveSafely()
    {
        var schema = new Schema([new Field("i32", Int32Type.Default, true), new Field("i64", Int64Type.Default, true)], null);
        var path = WriteIpc("nums", schema, [
            new Int32Array.Builder().Append(int.MinValue).Build(),
            new Int64Array.Builder().Append(long.MinValue).Build(),
        ], 1);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var modBatches = RunSql("SELECT i32 % -1 AS m32, i64 % -1 AS m64 FROM t", sources);
        try
        {
            Assert.Equal(0, ((Int32Array)modBatches[0].Column(0)).GetValue(0));
            Assert.Equal(0L, ((Int64Array)modBatches[0].Column(1)).GetValue(0));
        }
        finally { foreach (var b in modBatches) b.Dispose(); }

        Assert.Throws<OverflowException>(() =>
        {
            foreach (var b in RunSql("SELECT ABS(i32) AS x FROM t", sources)) b.Dispose();
        });
        Assert.Throws<DivideByZeroException>(() =>
        {
            foreach (var b in RunSql("SELECT 10 % 0 AS x FROM t", sources)) b.Dispose();
        });
        Assert.Throws<InvalidOperationException>(() =>
        {
            foreach (var b in RunSql("SELECT REPEAT('abcdefgh', 3000000) AS x FROM t", sources)) b.Dispose();
        });
    }

    [Fact]
    public void PartitionOnlyAggregateWindowsAndStddevComputeExactValues()
    {
        var schema = new Schema([new Field("g", StringType.Default, false), new Field("v", DoubleType.Default, false)], null);
        var path = WriteIpc("win", schema, [
            new StringArray.Builder().Append("a").Append("a").Append("b").Build(),
            new DoubleArray.Builder().Append(2.0).Append(4.0).Append(10.0).Build(),
        ], 3);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var winBatches = RunSql("SELECT g, v, SUM(v) OVER (PARTITION BY g) AS gs, AVG(v) OVER () AS ga FROM t ORDER BY g, v", sources);
        try
        {
            Assert.Equal(6.0, ((DoubleArray)winBatches[0].Column(2)).GetValue(0));
            Assert.Equal(6.0, ((DoubleArray)winBatches[0].Column(2)).GetValue(1));
            Assert.Equal(10.0, ((DoubleArray)winBatches[0].Column(2)).GetValue(2));
            Assert.Equal(16.0 / 3.0, ((DoubleArray)winBatches[0].Column(3)).GetValue(0)!.Value, 9);
        }
        finally { foreach (var b in winBatches) b.Dispose(); }

        var aggBatches = RunSql("SELECT g, STDDEV(v) AS sd, STDDEV_POP(v) AS sdp, VARIANCE(v) AS vr, VAR_POP(v) AS vrp FROM t GROUP BY g ORDER BY g", sources);
        try
        {
            Assert.Equal(Math.Sqrt(2.0), ((DoubleArray)aggBatches[0].Column(1)).GetValue(0)!.Value, 9);
            Assert.Equal(1.0, ((DoubleArray)aggBatches[0].Column(2)).GetValue(0)!.Value, 9);
            Assert.Equal(2.0, ((DoubleArray)aggBatches[0].Column(3)).GetValue(0)!.Value, 9);
            Assert.Equal(1.0, ((DoubleArray)aggBatches[0].Column(4)).GetValue(0)!.Value, 9);
            Assert.Null(((DoubleArray)aggBatches[0].Column(1)).GetValue(1));
            Assert.Equal(0.0, ((DoubleArray)aggBatches[0].Column(2)).GetValue(1)!.Value, 9);
        }
        finally { foreach (var b in aggBatches) b.Dispose(); }
    }
}
