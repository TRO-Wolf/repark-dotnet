using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class IndicatorWindowAndSqlTests : IDisposable
{
    private readonly string root = Path.Combine(Path.GetTempPath(), $"repark-ta-win-{Guid.NewGuid():N}");

    public IndicatorWindowAndSqlTests() => Directory.CreateDirectory(root);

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

    private static List<RecordBatch> RunSql(string sql, IReadOnlyDictionary<string, string> sources,
        EngineOptions? options = null, CancellationToken token = default)
    {
        var plan = SqlPlanner.Parse(sql);
        using var doc = JsonDocument.Parse(plan.ToJsonString());
        var relation = QueryEngine.Bind(doc.RootElement, sources, options ?? new EngineOptions());
        var result = new List<RecordBatch>();
        try
        {
            foreach (var batch in relation.Read(token)) result.Add(batch);
            return result;
        }
        catch
        {
            foreach (var b in result) b.Dispose();
            throw;
        }
    }

    [Theory]
    [InlineData(64)]
    [InlineData(256)]
    [InlineData(1024)]
    public void PowerOfTwoPartitionsAndMultiFieldDedupExecuteCleanly(int rows)
    {
        var schema = new Schema([
            new Field("ts", Int32Type.Default, false),
            new Field("close", DoubleType.Default, true)
        ], null);

        var tsB = new Int32Array.Builder().Reserve(rows);
        var closeB = new DoubleArray.Builder().Reserve(rows);
        for (int i = 0; i < rows; i++)
        {
            tsB.Append(i);
            closeB.Append(100.0 + Math.Sin(i * 0.15) * 8.0 + i * 0.05);
        }
        var path = WriteIpc($"bars_{rows}", schema, [tsB.Build(), closeB.Build()], rows);
        var sources = new Dictionary<string, string> { ["bars"] = path };

        var batches = RunSql("""
            SELECT
                ts,
                MA(close, 5, 'EMA') OVER (ORDER BY ts) AS ema5,
                (MACD(close, 12, 26, 9) OVER (ORDER BY ts)).macd AS m,
                (MACD(close, 12, 26, 9) OVER (ORDER BY ts)).macdsignal AS s,
                (TA_MACD(close) OVER (ORDER BY ts)).macdhist AS h
            FROM bars
            ORDER BY ts
            """, sources);
        try
        {
            int count = 0;
            foreach (var b in batches)
            {
                var emaCol = (DoubleArray)b.Column(1);
                var mCol = (DoubleArray)b.Column(2);
                var sCol = (DoubleArray)b.Column(3);
                var hCol = (DoubleArray)b.Column(4);
                for (int i = 0; i < b.Length; i++, count++)
                {
                    if (count < 4) Assert.Null(emaCol.GetValue(i));
                    else Assert.NotNull(emaCol.GetValue(i));

                    if (count < 33)
                    {
                        Assert.Null(mCol.GetValue(i));
                        Assert.Null(sCol.GetValue(i));
                        Assert.Null(hCol.GetValue(i));
                    }
                    else
                    {
                        Assert.Equal(mCol.GetValue(i)!.Value - sCol.GetValue(i)!.Value, hCol.GetValue(i)!.Value, 10);
                    }
                }
            }
            Assert.Equal(rows, count);
        }
        finally { foreach (var b in batches) b.Dispose(); }
    }

    [Fact]
    public void WindowPlannerDeduplicatesIdenticalTaIndicatorSpecs()
    {
        var schema = new Schema([
            new Field("ts", Int32Type.Default, false),
            new Field("close", DoubleType.Default, true)
        ], null);
        var reserved = new HashSet<string>(["ts", "close"], StringComparer.Ordinal);
        var planner = new RelationalOps.WindowPlanner(schema, reserved);

        using var d1 = JsonDocument.Parse("""{"fn":"ta","indicator":"MACD","columns":["close"],"params":[],"partition":[],"order":[{"column":"ts","descending":false}]}""");
        using var d2 = JsonDocument.Parse("""{"fn":"ta","indicator":"TA_MACD","columns":["close"],"params":[12,26,9],"partition":[],"order":[{"column":"ts","descending":false}]}""");
        using var d3 = JsonDocument.Parse("""{"fn":"ta","indicator":"MACD","columns":["close"],"params":[5,26,9],"partition":[],"order":[{"column":"ts","descending":false}]}""");

        string n1 = planner.Add(d1.RootElement);
        string n2 = planner.Add(d2.RootElement);
        string n3 = planner.Add(d3.RootElement);

        Assert.Equal(n1, n2);
        Assert.NotEqual(n1, n3);
    }

    [Fact]
    public void InteriorNullsProduceArrowNullsForInt32NullableAndRecoverCleanly()
    {
        var schema = new Schema([
            new Field("ts", Int32Type.Default, false),
            new Field("x", DoubleType.Default, true)
        ], null);
        const int n = 80;
        var tsB = new Int32Array.Builder().Reserve(n);
        var xB = new DoubleArray.Builder().Reserve(n);
        for (int i = 0; i < n; i++)
        {
            tsB.Append(i);
            if (i == 10) xB.AppendNull();
            else xB.Append(50.0 + Math.Sin(i * 0.2) * 10.0 + i * 0.1);
        }
        var path = WriteIpc("nulls", schema, [tsB.Build(), xB.Build()], n);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var batches = RunSql("""
            SELECT
                ts,
                TA_MAXINDEX(x, 3) OVER (ORDER BY ts) AS maxidx,
                TA_STDDEV(x, 3) OVER (ORDER BY ts) AS sd3,
                HT_TRENDMODE(x) OVER (ORDER BY ts) AS tm
            FROM t
            ORDER BY ts
            """, sources);
        try
        {
            var maxIdxVals = new List<int?>();
            var sdVals = new List<double?>();
            var tmVals = new List<int?>();
            foreach (var b in batches)
            {
                var mi = (Int32Array)b.Column(1);
                var sd = (DoubleArray)b.Column(2);
                var tm = (Int32Array)b.Column(3);
                for (int i = 0; i < b.Length; i++)
                {
                    maxIdxVals.Add(mi.GetValue(i));
                    sdVals.Add(sd.GetValue(i));
                    tmVals.Add(tm.GetValue(i));
                }
            }
            Assert.Equal(n, maxIdxVals.Count);
            Assert.NotNull(maxIdxVals[9]);
            Assert.Null(maxIdxVals[10]);
            Assert.Null(maxIdxVals[11]);
            Assert.Null(maxIdxVals[12]);
            Assert.NotNull(maxIdxVals[13]);
            Assert.InRange(maxIdxVals[13]!.Value, 11, 13);

            Assert.NotNull(sdVals[9]);
            Assert.Null(sdVals[10]);
            Assert.Null(sdVals[11]);
            Assert.Null(sdVals[12]);
            Assert.NotNull(sdVals[13]);

            // HT_TRENDMODE is poisoned by interior NULL at bar 10 -> all output rows [63..79] are Arrow NULL
            for (int i = 0; i < n; i++)
                Assert.Null(tmVals[i]);
        }
        finally { foreach (var b in batches) b.Dispose(); }
    }

    [Fact]
    public void SqlValidationProtectsStddevStripsQuotesAndRejectsInvalidParamsAndFrames()
    {
        var schema = new Schema([
            new Field("ts", Int32Type.Default, false),
            new Field("close", DoubleType.Default, true)
        ], null);
        var path = WriteIpc("v", schema, [
            new Int32Array.Builder().Append(1).Append(2).Append(3).Append(4).Append(5).Append(6).Build(),
            new DoubleArray.Builder().Append(10).Append(12).Append(11).Append(13).Append(14).Append(15).Build()
        ], 6);
        var sources = new Dictionary<string, string> { ["bars"] = path };

        // STDDEV(close) OVER (...) must NOT be silently hijacked by TA-Lib
        Assert.Throws<FormatException>(() =>
            SqlPlanner.Parse("SELECT STDDEV(close) OVER (ORDER BY ts) FROM bars"));

        // Explicit TA_STDDEV works
        var sdBatches = RunSql("SELECT TA_STDDEV(close, 3) OVER (ORDER BY ts) AS sd FROM bars", sources);
        try { Assert.Equal(6, sdBatches.Sum(b => b.Length)); }
        finally { foreach (var b in sdBatches) b.Dispose(); }

        // Float/double suffixes parse cleanly
        var suffixBatches = RunSql("SELECT BBANDS(close, 3, 2.0f, 2.0d, 'EMA') OVER (ORDER BY ts) AS bb FROM bars", sources);
        try { Assert.Equal(6, suffixBatches.Sum(b => b.Length)); }
        finally { foreach (var b in suffixBatches) b.Dispose(); }

        // Non-finite numeric literal rejected with FormatException
        Assert.Throws<FormatException>(() =>
            SqlPlanner.Parse("SELECT SMA(close, 1e500) OVER (ORDER BY ts) FROM bars"));

        // Explicit window frame error message accurately references TA-Lib indicator (not LEAD/LAG)
        var frameEx = Assert.Throws<FormatException>(() =>
            SqlPlanner.Parse("SELECT SMA(close, 3) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM bars"));
        Assert.DoesNotContain("LEAD and LAG", frameEx.Message);
        Assert.Contains("TA-Lib", frameEx.Message);

        // MAType string rejected for non-MAType parameter & numeric string rejected for MAType
        Assert.Throws<ArgumentException>(() =>
            RunSql("SELECT SMA(close, 'SMA') OVER (ORDER BY ts) FROM bars", sources));
        Assert.Throws<ArgumentException>(() =>
            RunSql("SELECT MA(close, 3, '1') OVER (ORDER BY ts) FROM bars", sources));
        Assert.Throws<ArgumentException>(() =>
            RunSql("SELECT MA(close, 3, '999') OVER (ORDER BY ts) FROM bars", sources));

        // Cancellation honored cleanly
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Assert.Throws<OperationCanceledException>(() =>
            RunSql("SELECT SMA(close, 3) OVER (ORDER BY ts) FROM bars", sources, token: cts.Token));
    }
}
