using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class MultiIntegerAggregateTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-multi-integer-");
    private string InputPath => Path.Combine(root.FullName, "input.arrows");
    private const string IntegerMetrics = "count(*) AS n,count(i) AS ni,sum(i) AS si,min(i) AS mi,max(i) AS xi,avg(i) AS ai," +
        "count(l) AS nl,sum(l) AS sl,min(l) AS ml,max(l) AS xl,avg(l) AS al,sum(l) AS sl2,avg(l) AS al2";

    private void Write(int rows, bool allNull = false, bool wideAverage = false, bool shortGroups = false)
    {
        var schema = new Schema([
            new Field("k", Int32Type.Default, true), new Field("i", Int32Type.Default, true),
            new Field("l", Int64Type.Default, true), new Field("d", DoubleType.Default, true)
        ], null);
        using var file = File.Create(InputPath);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        for (int start = 0; start < rows; start += 73)
        {
            int length = Math.Min(73, rows - start);
            var keys = new Int32Array.Builder();
            var ints = new Int32Array.Builder();
            var longs = new Int64Array.Builder();
            var doubles = new DoubleArray.Builder();
            for (int j = start; j < start + length; j++)
            {
                int key = shortGroups ? j % 3 : j / 97 % 5;
                if (key == 4) keys.AppendNull(); else keys.Append(key);
                if (allNull || j % 11 == 3) ints.AppendNull(); else ints.Append((j % 23 - 11) * 71);
                if (allNull || !wideAverage && j % 7 == 2) longs.AppendNull();
                else longs.Append(wideAverage ? (j % 8) switch
                {
                    0 => long.MaxValue, 1 => -long.MaxValue, 2 => 9007199254740993L,
                    3 => -9007199254740993L, 4 => 7, 5 => -7, 6 => 1, _ => -1
                } : (j % 31 - 15) * 121L);
                if (allNull || j % 13 == 5) doubles.AppendNull(); else doubles.Append(j * 0.125);
            }
            using var batch = new RecordBatch(schema, [keys.Build(), ints.Build(), longs.Build(), doubles.Build()], length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private Relation Bind(string sql, EngineOptions options, Action<QueryMetrics>? sink = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = InputPath }, options, sink);

    private static string[] Read(Relation input, CancellationToken ct = default)
    {
        var result = new List<string>();
        foreach (var batch in input.Read(ct))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    result.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(column => batch.Column(column) switch
                    {
                        Int32Array a => a.GetValue(row)?.ToString() ?? "null",
                        Int64Array a => a.GetValue(row)?.ToString() ?? "null",
                        DoubleArray a => a.GetValue(row) is double value ? BitConverter.DoubleToInt64Bits(value).ToString() : "null",
                        _ => throw new InvalidOperationException()
                    })));
        return result.Order(StringComparer.Ordinal).ToArray();
    }

    [Theory]
    [InlineData(false, false, 31)]
    [InlineData(true, false, 31)]
    [InlineData(false, true, 31)]
    [InlineData(true, true, 31)]
    [InlineData(false, false, 8192)]
    [InlineData(true, false, 8192)]
    public void IntegerMetricsShareOnePassAcrossColumnsNullsAndSlicedBatches(bool grouped, bool allNull, int batchSize)
    {
        const int rows = 1239;
        Write(rows, allNull);
        string sql = grouped ? $"SELECT k,{IntegerMetrics} FROM t GROUP BY k" : $"SELECT {IntegerMetrics} FROM t";
        var options = new EngineOptions(BatchSize: batchSize);
        var expected = Read(Bind(sql, options with { FuseMultiAggregate = false }));
        QueryMetrics? metrics = null;
        Assert.Equal(expected, Read(Bind(sql, options, m => metrics = m)));
        Assert.NotNull(metrics);
        Assert.InRange(metrics.MultiAggregateRows, 1, rows);
        Assert.Equal(metrics.MultiAggregateRows * 13, metrics.MultiAggregateMetricUpdates);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Fact]
    public void AverageRetainsEveryDoubleAdditionBeyondExactIntegerRange()
    {
        Write(1024, wideAverage: true);
        const string sql = "SELECT avg(l) AS a,min(l) AS lo,max(l) AS hi,avg(l) AS a2,count(l) AS n FROM t";
        var options = new EngineOptions(BatchSize: 31);
        var expected = Read(Bind(sql, options with { FuseMultiAggregate = false }));
        QueryMetrics? metrics = null;
        Assert.Equal(expected, Read(Bind(sql, options, m => metrics = m)));
        // The final two-row page intentionally stays on the small-run path.
        Assert.Equal(1022, metrics!.MultiAggregateRows);
        Assert.Equal(metrics.MultiAggregateRows * 5, metrics.MultiAggregateMetricUpdates);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CheckedPrefixOverflowReplaysOriginalReducersAndReleasesScratch(bool grouped)
    {
        var schema = new Schema([new Field("k", Int32Type.Default, false), new Field("l", Int64Type.Default, false)], null);
        using (var file = File.Create(InputPath))
        using (var writer = new ArrowStreamWriter(file, schema))
        {
            writer.WriteStart();
            using var batch = new RecordBatch(schema, [
                new Int32Array.Builder().AppendRange(Enumerable.Repeat(1, 64)).Build(),
                new Int64Array.Builder().Append(long.MaxValue).Append(1).Append(-1)
                    .AppendRange(Enumerable.Repeat(0L, 61)).Build()], 64);
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        string metricsSql = "avg(l) AS a,min(l) AS lo,sum(l) AS s,max(l) AS hi,count(l) AS n";
        string sql = grouped ? $"SELECT k,{metricsSql} FROM t GROUP BY k" : $"SELECT {metricsSql} FROM t";
        foreach (bool enabled in new[] { false, true })
        {
            QueryMetrics? metrics = null;
            Assert.Throws<OverflowException>(() => Read(Bind(sql,
                new EngineOptions(BatchSize: 8192) { FuseMultiAggregate = enabled }, m => metrics = m)));
            Assert.Equal(0, metrics!.MultiAggregateRows);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void OverflowIncludesIncomingTotalsFromEarlierBatches(bool negative)
    {
        var schema = new Schema([new Field("v", Int64Type.Default, false)], null);
        using (var file = File.Create(InputPath))
        using (var writer = new ArrowStreamWriter(file, schema))
        {
            writer.WriteStart();
            foreach (long first in new[] { negative ? long.MinValue : long.MaxValue, negative ? -1L : 1L })
            {
                using var batch = new RecordBatch(schema, [new Int64Array.Builder().Append(first)
                    .AppendRange(Enumerable.Repeat(0L, 63)).Build()], 64);
                writer.WriteRecordBatch(batch);
            }
            writer.WriteEnd();
        }
        QueryMetrics? metrics = null;
        Assert.Throws<OverflowException>(() => Read(Bind("SELECT sum(v) AS s,min(v) AS lo,avg(v) AS a FROM t",
            new EngineOptions(), m => metrics = m)));
        Assert.Equal(64, metrics!.MultiAggregateRows);
        Assert.Equal(192, metrics.MultiAggregateMetricUpdates);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void CancellationAfterFusedInputReleasesLiveAccumulatorState()
    {
        const int length = 10003;
        var schema = new Schema([new Field("v", Int64Type.Default, false)], null);
        using var input = new Int64Array.Builder().AppendRange(Enumerable.Range(0, length).Select(i => (long)i)).Build();
        using var cancellation = new CancellationTokenSource();
        var options = new EngineOptions(BatchSize: length);
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse("SELECT sum(v) AS s,min(v) AS lo,max(v) AS hi,avg(v) AS a FROM t"));
        while (plan.GetProperty("op").GetString() != "aggregate") plan = plan.GetProperty("input");
        var aggregate = typeof(QueryEngine).Assembly.GetType("QEngine.RelationalOps", true)!
            .GetMethod("Aggregate", BindingFlags.Static | BindingFlags.NonPublic, [typeof(JsonElement), typeof(Relation), typeof(EngineOptions)])!
            .CreateDelegate<Func<JsonElement, Relation, EngineOptions, Relation>>();
        var execute = typeof(QueryEngine).Assembly.GetType("QEngine.QueryResources", true)!
            .GetMethod("Execute", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>>>();
        var query = aggregate(plan, new Relation(schema, Source), options);
        QueryMetrics? metrics = null;
        Assert.Throws<OperationCanceledException>(() =>
        {
            foreach (var batch in execute(query, options, cancellation.Token, m => metrics = m)) batch.Dispose();
        });
        Assert.Equal(length, metrics!.MultiAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);

        IEnumerable<RecordBatch> Source(CancellationToken token)
        {
            yield return new RecordBatch(schema, [input.Slice(0, length)], length);
            cancellation.Cancel();
            token.ThrowIfCancellationRequested();
        }
    }

    [Fact]
    public void MetricLimitBoundsScratchAndRetainsFallback()
    {
        Write(173);
        string sql = "SELECT " + string.Join(",", Enumerable.Range(0, 129).Select(i => $"min(i) AS m{i}")) + " FROM t";
        QueryMetrics? metrics = null;
        var options = new EngineOptions();
        Assert.Equal(Read(Bind(sql, options with { FuseMultiAggregate = false })), Read(Bind(sql, options, m => metrics = m)));
        Assert.Equal(0, metrics!.MultiAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("sum(i) AS s,sum(i) AS s2,count(i) AS n", 0)]
    [InlineData("avg(i) AS a,avg(i) AS a2,count(i) AS n", 0)]
    [InlineData("sum(i) AS s,avg(i) AS a,count(i) AS n", 0)]
    [InlineData("sum(i) AS s,min(i) AS lo,sum(l) AS independent,count(*) AS n", 3)]
    public void SharedSingleReductionAndIndependentColumnsPreserveOriginalResults(string definitions, int fusedMetrics)
    {
        Write(391);
        string sql = $"SELECT {definitions} FROM t";
        var options = new EngineOptions(BatchSize: 31);
        QueryMetrics? metrics = null;
        Assert.Equal(Read(Bind(sql, options with { FuseMultiAggregate = false })), Read(Bind(sql, options, m => metrics = m)));
        if (fusedMetrics == 0) Assert.Equal(0, metrics!.MultiAggregateRows);
        else Assert.True(metrics!.MultiAggregateRows > 0);
        Assert.Equal(metrics.MultiAggregateRows * fusedMetrics, metrics.MultiAggregateMetricUpdates);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("mixed")]
    [InlineData("ordered-metric")]
    [InlineData("ordered-groups")]
    [InlineData("low-memory")]
    [InlineData("short-runs")]
    [InlineData("singleton-column")]
    [InlineData("count-only")]
    public void IneligibleCasesRetainOriginalReducers(string mode)
    {
        Write(391, shortGroups: mode == "short-runs");
        string sql = mode switch
        {
            "mixed" => "SELECT sum(i) AS s,min(i) AS m,avg(d) AS a FROM t",
            "ordered-metric" => "SELECT sum(i) AS s,min(i) AS m,min_by(l,k) AS o FROM t",
            "ordered-groups" or "short-runs" => "SELECT k,sum(i) AS s,min(i) AS m,count(*) AS n FROM t GROUP BY k",
            "singleton-column" => "SELECT sum(i) AS s,min(l) AS m FROM t",
            "count-only" => "SELECT count(i) AS n,count(i) AS n2,count(*) AS n3 FROM t",
            _ => "SELECT sum(i) AS s,min(i) AS m,count(*) AS n FROM t"
        };
        var options = new EngineOptions(BatchSize: 31,
            SpillDirectory: mode == "ordered-groups" ? Path.Combine(root.FullName, "spill") : null);
        QueryMetrics? reference = null;
        var expected = Read(Bind(sql, options with { FuseMultiAggregate = false }, m => reference = m));
        if (mode == "low-memory") options = options with { MaxMemoryBytes = reference!.PeakMemoryBytes };
        QueryMetrics? metrics = null;
        Assert.Equal(expected, Read(Bind(sql, options, m => metrics = m)));
        Assert.Equal(0, metrics!.MultiAggregateRows);
        Assert.Equal(0, metrics.MultiAggregateMetricUpdates);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EmptyInputAndCancellationReleaseAccounts(bool cancel)
    {
        Write(cancel ? 173 : 0);
        QueryMetrics? metrics = null;
        var query = Bind($"SELECT {IntegerMetrics} FROM t", new EngineOptions(), m => metrics = m);
        if (cancel)
        {
            using var source = new CancellationTokenSource();
            source.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => Read(query, source.Token));
        }
        else Assert.Equal("0|0|null|null|null|null|0|null|null|null|null|null|null", Assert.Single(Read(query)));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.MultiAggregateRows);
    }

    public void Dispose() => root.Delete(recursive: true);
}
