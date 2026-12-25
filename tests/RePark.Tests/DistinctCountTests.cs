using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class DistinctCountTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-distinct-count-");
    private string Input => Path.Combine(root.FullName, "input.arrows");
    private string Spill => Path.Combine(root.FullName, "spill");
    private readonly record struct Row(long? Key, string? Text, double? Value, int Tag = 0);
    private EngineOptions Options => new(BatchSize: 13, MaxStateRows: 17, MaxMemoryBytes: 64 * 1024,
        SpillDirectory: Spill, MaxSpillBytes: 32 * 1024 * 1024);

    [Theory]
    [InlineData(false, 1)]
    [InlineData(false, 19)]
    [InlineData(true, 1)]
    [InlineData(true, 19)]
    public void WholeTuplesPreserveNullsNanSignedZeroAndRepeatedCounts(bool adaptive, int batchSize)
    {
        Row[] seed = [new(null, null, null), new(null, "a", null), new(1, null, null),
            new(1, "a", double.NaN), new(1, "a", -double.NaN), new(1, "b", -0.0), new(1, "b", 0.0),
            new(2, "𐀀", double.PositiveInfinity), new(2, "\ue000", double.NegativeInfinity), new(2, "", 2)];
        var rows = Enumerable.Range(0, 37).SelectMany(i => seed.Skip(i % seed.Length).Concat(seed.Take(i % seed.Length))).ToArray();
        Write(rows, split: 23);
        const string sql = "SELECT k,count(*) AS n,count(*) AS again FROM (SELECT DISTINCT s,v,k FROM t) AS d GROUP BY k";
        var options = Options with { AdaptiveAggregation = adaptive, BatchSize = batchSize };
        QueryMetrics? baseline = null, metrics = null;
        var expected = Read(Bind(sql, options with { FuseDistinctCount = false }, m => baseline = m));
        var result = Bind(sql, options, m => metrics = m);
        Assert.False(result.Schema[1].IsNullable);
        Assert.False(result.Schema[2].IsNullable);
        Assert.Equal(expected, Read(result));
        Assert.Equal(["1|3|3", "2|3|3", "NULL|2|2"], Read(Bind(sql, options)));
        Assert.Equal(rows.Length, metrics!.DistinctCountInputRows);
        Assert.Equal(8, metrics.DistinctCountUniqueRows);
        Assert.Equal(0, baseline!.DistinctCountInputRows);
        AssertClean(metrics);
    }

    [Fact]
    public void ProjectionChainsRetainDroppedTupleColumnsAndGroupingAliases()
    {
        Write([new(1, "a", 1), new(1, "a", 1), new(1, "a", 2), new(1, "b", 1),
            new(2, null, null), new(2, null, 1), new(null, "a", null)]);
        const string sql = """
            SELECT text,key,count(*) AS n FROM
              (SELECT s AS text,k AS key FROM
                (SELECT s,k FROM (SELECT DISTINCT v,s,k FROM t) AS a) AS b) AS c
            GROUP BY text,key
            """;
        QueryMetrics? metrics = null;
        var actual = Read(Bind(sql, Options, m => metrics = m));
        Assert.Equal(Read(Bind(sql, Options with { FuseDistinctCount = false })), actual);
        Assert.Equal(["NULL|2|2", "a|1|2", "a|NULL|1", "b|1|1"], actual);
        Assert.Equal(7, metrics!.DistinctCountInputRows);
        Assert.Equal(6, metrics.DistinctCountUniqueRows);
        AssertClean(metrics);
    }

    [Fact]
    public void SingleSortReducesSpillAndBoundsManyDistinctTuplesAndGroups()
    {
        var rows = Enumerable.Range(0, 2400).Select(i => new Row(i % 601, $"s-{i % 7}", i % 11))
            .Concat(Enumerable.Range(0, 2400).Select(i => new Row(i % 601, $"s-{i % 7}", i % 11))).ToArray();
        Write(rows, split: 79);
        const string sql = "SELECT k,count(*) AS n FROM (SELECT DISTINCT s,k,v FROM t) AS d GROUP BY k";
        var options = Options with { AdaptiveAggregation = false, PartialAggregation = false };
        QueryMetrics? baseline = null, metrics = null;
        var expected = Read(Bind(sql, options with { FuseDistinctCount = false }, m => baseline = m));
        Assert.Equal(expected, Read(Bind(sql, options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.DistinctCountInputRows);
        Assert.Equal(2400, metrics.DistinctCountUniqueRows);
        Assert.True(metrics.SpillRuns > 1);
        Assert.True(metrics.SpillRuns < baseline!.SpillRuns, $"{metrics.SpillRuns} vs {baseline.SpillRuns}");
        Assert.True(metrics.SpillBytesWritten < baseline.SpillBytesWritten,
            $"{metrics.SpillBytesWritten} vs {baseline.SpillBytesWritten}");
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        AssertClean(metrics);
    }

    [Fact]
    public void EmptyInputAndUnsupportedShapesKeepTheirSchemasAndFallbacks()
    {
        Write([]);
        QueryMetrics? metrics = null;
        const string grouped = "SELECT k,count(*) AS n FROM (SELECT DISTINCT k,s FROM t) AS d GROUP BY k";
        var empty = Bind(grouped, Options, m => metrics = m);
        Assert.Empty(Read(empty));
        Assert.False(empty.Schema[1].IsNullable);
        AssertClean(metrics);
        Write([new(null, null, 0), new(1, "a", 1), new(1, "b", 1)]);
        foreach (string sql in new[] {
            "SELECT count(*) AS n FROM (SELECT DISTINCT k,s FROM t) AS d",
            "SELECT k,count(s) AS n FROM (SELECT DISTINCT k,s FROM t) AS d GROUP BY k",
            "SELECT k,count(*) AS n,min(s) AS lo FROM (SELECT DISTINCT k,s FROM t) AS d GROUP BY k",
            "SELECT x,count(*) AS n FROM (SELECT k + 1 AS x FROM (SELECT DISTINCT k,s FROM t) AS d) AS p GROUP BY x" })
        {
            var expected = Read(Bind(sql, Options with { FuseDistinctCount = false }));
            Assert.Equal(expected, Read(Bind(sql, Options, m => metrics = m)));
            Assert.Equal(0, metrics!.DistinctCountInputRows);
            AssertClean(metrics);
        }
        Assert.Equal(Read(Bind(grouped, Options with { SpillDirectory = null, FuseDistinctCount = false })),
            Read(Bind(grouped, Options with { SpillDirectory = null }, m => metrics = m)));
        Assert.Equal(0, metrics!.DistinctCountInputRows);
    }

    [Fact]
    public void QuotasCancellationAndEarlyDisposalReleaseSortAndReducerState()
    {
        Write(Enumerable.Range(0, 600).Select(i => new Row(i, $"value-{i}", i)).ToArray());
        const string sql = "SELECT k,count(*) AS n FROM (SELECT DISTINCT s,k,v FROM t) AS d GROUP BY k";
        QueryMetrics? metrics = null;
        foreach (var options in new[] { Options with { MaxMemoryBytes = 128 }, Options with { MaxSpillBytes = 1 } })
        {
            Assert.Throws<StateLimitException>(() => Read(Bind(sql, options, m => metrics = m)));
            AssertClean(metrics);
        }
        foreach (bool cancel in new[] { false, true })
        {
            using var cancellation = new CancellationTokenSource();
            using (var iterator = Bind(sql, Options, m => metrics = m).Read(cancellation.Token).GetEnumerator())
            {
                Assert.True(iterator.MoveNext());
                using var first = iterator.Current;
                Assert.NotEmpty(Directory.EnumerateFileSystemEntries(Spill));
                if (cancel)
                {
                    cancellation.Cancel();
                    Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
                }
            }
            Assert.Equal(600, metrics!.DistinctCountInputRows);
            Assert.InRange(metrics.DistinctCountUniqueRows, 1, 600);
            AssertClean(metrics);
        }
    }

    private Relation Bind(string sql, EngineOptions options, Action<QueryMetrics>? completed = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = Input }, options, completed);

    private static string[] Read(Relation relation)
    {
        var rows = new List<string>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c => batch.Column(c) switch
                    {
                        Int64Array a => a.GetValue(row)?.ToString() ?? "NULL",
                        StringArray a => a.GetString(row) ?? "NULL",
                        _ => throw new InvalidOperationException()
                    })));
        return rows.Order(StringComparer.Ordinal).ToArray();
    }

    private void Write(Row[] rows, int split = 1024)
    {
        var schema = new Schema([new Field("k", Int64Type.Default, true), new Field("s", StringType.Default, true),
            new Field("v", DoubleType.Default, true), new Field("tag", Int32Type.Default, false)], null);
        using var file = File.Create(Input);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        foreach (var chunk in rows.Chunk(split))
        {
            var keys = new Int64Array.Builder();
            var text = new StringArray.Builder();
            var values = new DoubleArray.Builder();
            foreach (var row in chunk)
            {
                if (row.Key is { } key) keys.Append(key); else keys.AppendNull();
                text.Append(row.Text);
                if (row.Value is { } value) values.Append(value); else values.AppendNull();
            }
            using var batch = new RecordBatch(schema,
                [keys.Build(), text.Build(), values.Build(), new Int32Array.Builder().AppendRange(chunk.Select(r => r.Tag)).Build()], chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private void AssertClean(QueryMetrics? metrics)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
