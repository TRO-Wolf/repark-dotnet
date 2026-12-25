using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class SpillSortTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-sort-test-");
    private string Input => Path.Combine(root.FullName, "input.arrows");
    private string Spill => Path.Combine(root.FullName, "spill");
    private const string Ordered = "SELECT * FROM t ORDER BY k ASC, score DESC, id ASC";
    private const int Rows = 137;
    private static int? Key(int id) => id % 7 == 0 ? null : id % 4;
    private static double? Score(int id) => (id % 9) switch { 0 => null, 1 => double.NaN, _ => id % 5 - 2.5 };

    public SpillSortTests()
    {
        Directory.CreateDirectory(Spill);
        WriteInput();
    }

    private void WriteInput(int count = Rows, int wideTail = 0, int width = 100_000)
    {
        var schema = new Schema([
            new Field("id", Int32Type.Default, false), new Field("k", Int32Type.Default, true),
            new Field("score", DoubleType.Default, true), new Field("payload", StringType.Default, false)
        ], null);
        var ids = new Int32Array.Builder();
        var keys = new Int32Array.Builder();
        var scores = new DoubleArray.Builder();
        var payloads = new StringArray.Builder();
        for (int i = 0; i < count; i++)
        {
            int id = count - i - 1;
            ids.Append(id);
            if (Key(id) is int key) keys.Append(key); else keys.AppendNull();
            if (Score(id) is double score) scores.Append(score); else scores.AppendNull();
            payloads.Append(new string('x', id < wideTail ? width : 31 + id % 11));
        }
        using var stream = File.Create(Input);
        using var writer = new ArrowStreamWriter(stream, schema);
        using var batch = new RecordBatch(schema, [ids.Build(), keys.Build(), scores.Build(), payloads.Build()], count);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private EngineOptions Options => new(BatchSize: 5, MaxStateRows: 7, MaxMemoryBytes: 24 * 1024,
        SpillDirectory: Spill, MaxSpillBytes: 2 * 1024 * 1024);

    private Relation Bind(string sql, EngineOptions options, Action<QueryMetrics> done) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)), new Dictionary<string, string>
        {
            ["t"] = Input
        }, options, done);

    // Explicitly match ascending null keys and descending NaN > numeric > null scores.
    private static IEnumerable<int> Expected() => Enumerable.Range(0, Rows).OrderBy(Key)
        .ThenByDescending(id => Score(id) is double score && double.IsNaN(score) ? 2 : Score(id).HasValue ? 1 : 0)
        .ThenByDescending(Score).ThenBy(id => id);

    private static List<int> ReadIds(Relation relation)
    {
        var result = new List<int>();
        foreach (var batch in relation.Read(CancellationToken.None))
        {
            using (batch)
            {
                Assert.InRange(batch.Length, 1, 5);
                var ids = (Int32Array)batch.Column(0);
                result.AddRange(ids.Values.ToArray());
            }
        }
        return result;
    }

    [Theory]
    [InlineData(7, 24 * 1024)]     // Runs bounded by rows.
    [InlineData(100_000, 12 * 1024)] // Runs bounded by bytes.
    public void MultiPassMergePreservesOrderAndReleasesQuotas(int rowLimit, int bytes)
    {
        QueryMetrics? metrics = null;
        var options = Options with { MaxStateRows = rowLimit, MaxMemoryBytes = bytes };
        Assert.Equal(Expected(), ReadIds(Bind(Ordered, options, m => metrics = m)));
        Assert.NotNull(metrics);
        Assert.True(metrics.SpillRuns > 3);
        Assert.True(metrics.SpillBytesWritten > metrics.PeakSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, bytes);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(63, 0)]
    [InlineData(64, 128)]
    [InlineData(Rows, Rows)]
    public void DescendingRunsCheckTheCompleteBufferBeforeSkippingSort(int capacity, int checkedRows)
    {
        QueryMetrics? metrics = null;
        var options = Options with { MaxStateRows = capacity, MaxMemoryBytes = 2 << 20 };
        var actual = ReadIds(Bind("SELECT * FROM t ORDER BY id DESC", options, m => metrics = m));
        Assert.Equal(Enumerable.Range(0, Rows).Reverse(), actual);
        Assert.Equal(checkedRows, metrics!.PresortedRunRows);
        Assert.Equal(capacity < Rows, metrics.SpillRuns > 0);
        AssertClean(metrics);
    }

    [Fact]
    public void TopKChecksRetainedRowsAgainWhenTheBufferRefills()
    {
        QueryMetrics? metrics = null;
        var options = Options with { MaxStateRows = 64, MaxMemoryBytes = 2 << 20 };
        var actual = ReadIds(Bind("SELECT * FROM t ORDER BY id DESC LIMIT 7", options, m => metrics = m));
        Assert.Equal(Enumerable.Range(0, Rows).Reverse().Take(7), actual);
        Assert.Equal(128, metrics!.PresortedRunRows);
        Assert.Equal(0, metrics.SpillRuns);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData("id DESC")]
    [InlineData("id ASC")]
    [InlineData("k DESC NULLS FIRST")]
    [InlineData("score ASC NULLS LAST, k DESC")]
    [InlineData("amount DESC, id ASC")]
    public void TopKCutoffPreservesTiesAndLateWinners(string order)
    {
        WriteInput(count: 2049);
        string sql = $"""
            SELECT id, k, score, payload, CAST(k AS DECIMAL(10, 2)) AS amount
            FROM t ORDER BY {order} LIMIT 20
            """;
        var options = Options with { MaxStateRows = 1024, MaxMemoryBytes = 2 << 20 };
        QueryMetrics? reference = null, bounded = null;
        var expected = ReadIds(Bind(sql, options with { SpillDirectory = null }, m => reference = m));
        Assert.Equal(expected, ReadIds(Bind(sql, options, m => bounded = m)));
        Assert.Equal(20, expected.Count);
        AssertClean(reference);
        AssertClean(bounded);
    }

    [Fact]
    public void TopKRejectsLargeLosingPayloadBeforeCopyingIt()
    {
        WriteInput(count: 1025, wideTail: 1);
        var options = Options with { MaxStateRows = 2048, MaxMemoryBytes = 2 << 20 };
        QueryMetrics? metrics = null;
        var actual = ReadIds(Bind("SELECT * FROM t ORDER BY id DESC LIMIT 20", options, m => metrics = m));
        Assert.Equal(Enumerable.Range(1005, 20).Reverse(), actual);
        Assert.InRange(metrics!.PeakMemoryBytes, 1, 100_000);
        Assert.Equal(0, metrics.SpillRuns);
        AssertClean(metrics);
    }

    [Fact]
    public void TopKResetsTheCutoffAfterWideWinnersForceASpill()
    {
        // Small candidates establish the bound. The last 128 rows beat it,
        // but their payloads cannot fit together in one sort run.
        WriteInput(count: 1025, wideTail: 128, width: 5000);
        var options = Options with { MaxStateRows = 2048, MaxMemoryBytes = 256 << 10, MaxSpillBytes = 8 << 20 };
        QueryMetrics? metrics = null;
        var actual = ReadIds(Bind("SELECT * FROM t ORDER BY id LIMIT 20", options, m => metrics = m));
        Assert.Equal(Enumerable.Range(0, 20), actual);
        Assert.True(metrics!.SpillRuns > 1);
        AssertClean(metrics);
    }

    [Fact]
    public void DiskQuotaAndOversizedRowCleanUpPartialRuns()
    {
        QueryMetrics? metrics = null;
        var error = Assert.Throws<StateLimitException>(() => ReadIds(Bind(Ordered,
            Options with { MaxSpillBytes = 900 }, m => metrics = m)));
        Assert.Contains("maxSpillBytes", error.Message);
        AssertClean(metrics);
        WriteInput(wideTail: 1);
        error = Assert.Throws<StateLimitException>(() => ReadIds(Bind(Ordered, Options, m => metrics = m)));
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.True(metrics!.SpillRuns > 0);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ReleasingActiveMergeLeavesOutputBatchValid(bool cancel)
    {
        QueryMetrics? metrics = null;
        using var cts = new CancellationTokenSource();
        using var iter = Bind(Ordered, Options, m => metrics = m).Read(cts.Token).GetEnumerator();
        Assert.True(iter.MoveNext());
        using var output = iter.Current;
        Assert.NotEmpty(Directory.EnumerateFileSystemEntries(Spill));
        if (cancel)
        {
            cts.Cancel();
            Assert.Throws<OperationCanceledException>(() => iter.MoveNext());
        }
        iter.Dispose();
        Assert.Equal(Expected().First(), ((Int32Array)output.Column(0)).GetValue(0));
        AssertClean(metrics);
    }

    [Fact]
    public void CancellingMultipleRankingWindowsReleasesBothSorts()
    {
        const string sql = """
            SELECT id, DENSE_RANK() OVER (PARTITION BY k ORDER BY score DESC) AS r,
                ROW_NUMBER() OVER (ORDER BY id) AS seq FROM t
            """;
        QueryMetrics? metrics = null;
        using var cancel = new CancellationTokenSource();
        var plan = Bind(sql, Options with { MaxMemoryBytes = 160 * 1024 }, m => metrics = m);
        using var it = plan.Read(cancel.Token).GetEnumerator();
        Assert.True(it.MoveNext());
        using var output = it.Current;
        Assert.NotEmpty(Directory.EnumerateFileSystemEntries(Spill));
        cancel.Cancel();
        Assert.Throws<OperationCanceledException>(() => it.MoveNext());
        it.Dispose();
        int id = ((Int32Array)output.Column(0)).GetValue(0)!.Value;
        Assert.Equal(id + 1, ((Int32Array)output.Column(2)).GetValue(0));
        Assert.True(metrics!.SpillRuns > 2);
        AssertClean(metrics);
    }

    [Fact]
    public void OrderedLimitSpillsWithinByteBudgetAndZeroLimitSkipsInput()
    {
        QueryMetrics? metrics = null;
        var options = Options with { MaxStateRows = Rows, MaxMemoryBytes = 12 * 1024 };
        Assert.Equal(Expected().Take(64), ReadIds(Bind(Ordered + " LIMIT 64", options, m => metrics = m)));
        Assert.True(metrics!.SpillRuns > 0);
        AssertClean(metrics);
        var zero = Bind(Ordered + " LIMIT 0", options, m => metrics = m);
        File.Delete(Input);
        Assert.Empty(ReadIds(zero));
        Assert.Equal(0, metrics!.SpillRuns);
        AssertClean(metrics);
    }

    private void AssertClean(QueryMetrics? metrics)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
