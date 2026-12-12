using System.Collections.Concurrent;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class ResourceTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();
    private Dictionary<string, string> Sources => new() { ["t"] = path };

    private void Write(params string[] strings)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("text", StringType.Default, false)], null);
        using var output = File.Create(path);
        using var writer = new ArrowStreamWriter(output, schema);
        using var batch = new RecordBatch(schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, strings.Length)).Build(),
            new StringArray.Builder().AppendRange(strings).Build()], strings.Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(string sql, long maxBytes, Action<QueryMetrics> sink) => QueryEngine.Bind(
        JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)), Sources,
        new EngineOptions(BatchSize: 1, MaxMemoryBytes: maxBytes), sink);

    private static int Drain(Relation relation)
    {
        int count = 0;
        foreach (var batch in relation.Read(default))
            using (batch) count += batch.Length;
        return count;
    }

    [Fact]
    public void OverlappingAggregateAndTopKUseOneBudget()
    {
        Write("first", "second", "third", "fourth");
        QueryMetrics? aggregate = null, heap = null, failed = null;
        Assert.Equal(4, Drain(Bind("SELECT DISTINCT id FROM t", 65536, m => aggregate = m)));
        Assert.Equal(3, Drain(Bind("SELECT id FROM t ORDER BY id LIMIT 3", 65536, m => heap = m)));
        long justOne = Math.Max(aggregate!.PeakMemoryBytes, heap!.PeakMemoryBytes);
        var query = Bind("SELECT DISTINCT id FROM t ORDER BY id LIMIT 3", justOne, m => failed = m);
        Assert.Throws<StateLimitException>(() => Drain(query));
        Assert.Equal(0, failed!.CurrentMemoryBytes);
        Assert.InRange(failed.PeakMemoryBytes, 1, justOne);
    }

    [Theory]
    [InlineData("SELECT DISTINCT text FROM t")]
    [InlineData("SELECT MAX(text) AS maximum FROM t")]
    [InlineData("SELECT MIN(text) AS minimum FROM t GROUP BY id")]
    [InlineData("SELECT text FROM t ORDER BY text LIMIT 1")]
    [InlineData("SELECT id FROM t JOIN t USING (id,text)")]
    public void WideVariableLengthStateFailsBeforeTheRowGuard(string sql)
    {
        Write(new string('界', 8192));
        QueryMetrics? profile = null;
        var error = Assert.Throws<StateLimitException>(() => Drain(Bind(sql, 4096, m => profile = m)));
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.Equal(0, profile!.CurrentMemoryBytes);
        Assert.InRange(profile.PeakMemoryBytes, 0, 4096);
    }

    [Fact]
    public void AJoinIsChargedForSourceBuffersPinnedThroughProjection()
    {
        Write(new string('x', 32 * 1024));
        var scan = new { op = "scan", name = "t" };
        var project = new { op = "project", input = scan, columns = new[] { new { name = "id", expr = new { col = "id" } } } };
        var plan = new { op = "join", left = project, right = project, keys = new[] { "id" }, how = "inner" };
        var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), Sources, new(MaxMemoryBytes: 4096));
        Assert.Throws<StateLimitException>(() => Drain(query));
    }

    [Fact]
    public async Task ConcurrentReadsOfOneEnumerableHaveIndependentAccounts()
    {
        Write("one", "two", "three");
        const string sql = "SELECT DISTINCT text FROM t";
        QueryMetrics? reference = null;
        Assert.Equal(3, Drain(Bind(sql, 8192, record => reference = record)));
        var records = new ConcurrentBag<QueryMetrics>();
        var query = Bind(sql, reference!.PeakMemoryBytes, records.Add);
        var sequence = query.Read(default);
        var bothStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int started = 0;
        async Task Consume()
        {
            using var iter = sequence.GetEnumerator();
            Assert.True(iter.MoveNext());
            iter.Current.Dispose();
            if (Interlocked.Increment(ref started) == 2) bothStarted.SetResult();
            await bothStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            int count = 1;
            while (iter.MoveNext())
                using (iter.Current) count += iter.Current.Length;
            Assert.Equal(3, count);
        }
        await Task.WhenAll(Consume(), Consume());
        Assert.Equal(3, Drain(query));
        Assert.Equal(3, records.Count);
        Assert.All(records, m => Assert.Equal(reference, m));
    }

    [Fact]
    public void CancellationAndEarlyDisposeReleaseLiveReservations()
    {
        Write("one", "two", "three");
        var records = new List<QueryMetrics>();
        var bound = Bind("SELECT DISTINCT text FROM t", 8192, records.Add);
        using var cancel = new CancellationTokenSource();
        using (var enumerator = bound.Read(cancel.Token).GetEnumerator())
        {
            Assert.True(enumerator.MoveNext());
            enumerator.Current.Dispose();
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => enumerator.MoveNext());
        }
        using (var enumerator = bound.Read(default).GetEnumerator())
        {
            Assert.True(enumerator.MoveNext());
            enumerator.Current.Dispose();
        }
        Assert.Equal(3, Drain(bound));
        Assert.Equal(3, records.Count);
        Assert.All(records, m =>
        {
            Assert.True(m.PeakMemoryBytes > 0);
            Assert.Equal(0, m.CurrentMemoryBytes);
            Assert.Equal(0, m.CurrentSpillBytes);
        });
    }

    [Fact]
    public void CoreValidatesByteAndDirectoryOptionsBeforeBinding()
    {
        var plan = JsonSerializer.SerializeToElement(new { op = "scan", name = "t" });
        Assert.Throws<ArgumentOutOfRangeException>(() => QueryEngine.Bind(plan, Sources, new(MaxMemoryBytes: 0)));
        Assert.Throws<ArgumentOutOfRangeException>(() => QueryEngine.Bind(plan, Sources, new(MaxSpillBytes: -1)));
        Assert.Throws<ArgumentException>(() => QueryEngine.Bind(plan, Sources, new(SpillDirectory: " ")));
        foreach (int degree in new[] { 0, 9 })
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                QueryEngine.Bind(plan, Sources, new() { ExecutionParallelism = degree }));
    }

    [Theory]
    [InlineData(9, 32768, 0)]
    [InlineData(64, 131072, 4)]
    public void CancellingSpilledGroupingReleasesRunsAndKeepsReturnedBatchAlive(
        int rowLimit, int byteLimit, int residentGroups)
    {
        Write(Enumerable.Range(0, 250).Select(i => (i % 37).ToString()).ToArray());
        DirectoryInfo spill = Directory.CreateTempSubdirectory("qengine-group-test-");
        try
        {
            QueryMetrics? metrics = null;
            var sql = SqlPlanner.Parse("SELECT text, COUNT(*) AS n FROM t GROUP BY text");
            var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(sql), Sources,
                new(BatchSize: 3, MaxStateRows: rowLimit, MaxMemoryBytes: byteLimit, SpillDirectory: spill.FullName),
                m => metrics = m);
            using var cancelled = new CancellationTokenSource();
            using var iterator = query.Read(cancelled.Token).GetEnumerator();
            Assert.True(iterator.MoveNext());
            using var first = iterator.Current;
            Assert.NotEmpty(spill.EnumerateFileSystemInfos());
            cancelled.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
            Assert.NotNull(metrics);
            Assert.True(metrics.SpillRuns > 1);
            Assert.Equal(residentGroups, metrics.AggregateResidentGroups);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Empty(spill.EnumerateFileSystemInfos());
            Assert.Contains(((Int64Array)first.Column(1)).GetValue(0), new long?[] { 6, 7 });
        }
        finally { spill.Delete(recursive: true); }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ParallelAggregateReleasesShardsAndOverflowRunsOnEarlyExit(bool cancel)
    {
        Write(Enumerable.Repeat("row", 16384).ToArray());
        var spill = Directory.CreateTempSubdirectory("qengine-shards-");
        try
        {
            QueryMetrics? metrics = null;
            var sql = SqlPlanner.Parse("SELECT id, COUNT(*) AS n FROM t GROUP BY id");
            var options = new EngineOptions(BatchSize: 1024, MaxStateRows: 4096,
                MaxMemoryBytes: 8 << 20, SpillDirectory: spill.FullName) { ExecutionParallelism = 4 };
            var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(sql), Sources, options, m => metrics = m);
            using var source = new CancellationTokenSource();
            using (var iterator = query.Read(source.Token).GetEnumerator())
            {
                Assert.True(iterator.MoveNext());
                using var page = iterator.Current;
                Assert.NotEmpty(spill.EnumerateFileSystemInfos());
                if (cancel)
                {
                    source.Cancel();
                    Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
                }
                Assert.Equal(1L, ((Int64Array)page.Column(1)).GetValue(0));
            }
            Assert.NotNull(metrics);
            Assert.Equal(16384, metrics.ParallelAggregateRows);
            Assert.Equal(4, metrics.MaxAggregateWorkers);
            Assert.True(metrics.SpillRuns > 1);
            Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Empty(spill.EnumerateFileSystemInfos());
        }
        finally { spill.Delete(recursive: true); }
    }

    public void Dispose() => File.Delete(path);
}
