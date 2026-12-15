using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class EmbeddingTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();

    public EmbeddingTests() => WriteSource("value");

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ProfilingResetsOnPartialReadAndCancellation(bool enabled)
    {
        var sources = new Dictionary<string, string> { ["t"] = path };
        var reports = new List<QueryMetrics>();
        var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse("SELECT * FROM t")),
            sources, new(BatchSize: 2) { ProfileOperators = enabled }, reports.Add);
        using var cancel = new CancellationTokenSource();
        using (var reader = query.Read(cancel.Token).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            using var batch = reader.Current;
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        foreach (var batch in query.Read(default)) batch.Dispose();
        Assert.Equal(2, reports.Count);
        Assert.All(reports, report => Assert.Equal(0, report.CurrentMemoryBytes));
        Assert.All(reports, report =>
        {
            if (!enabled)
            {
                Assert.Null(report.WorkerGc);
                Assert.Null(report.WorkerJit);
                return;
            }
            var jit = Assert.IsType<WorkerJitMetrics>(report.WorkerJit);
            Assert.True(jit.CompiledMethods >= 0 && jit.CompiledILBytes >= 0 && jit.CompilationMilliseconds >= 0);
            var gc = Assert.IsType<WorkerGcMetrics>(report.WorkerGc);
            Assert.True(gc.AllocatedBytes >= report.Operators[0].InclusiveAllocatedBytes);
            Assert.True(gc.Gen0Collections >= 0 && gc.Gen1Collections >= 0 && gc.Gen2Collections >= 0);
            Assert.True(gc.PauseMilliseconds >= 0);
        });
        if (enabled)
        {
            Assert.Equal(2, reports[0].Operators[0].Rows);
            Assert.Equal(4, reports[1].Operators[0].Rows);
        }
        else Assert.All(reports, report => Assert.Empty(report.Operators));
    }

    [Fact]
    public void CompilationMetricsUseDeltasIncludingZeroWork()
    {
        var start = new WorkerJitSample(121, 4567, TimeSpan.FromMilliseconds(35));
        var end = new WorkerJitSample(123, 5167, TimeSpan.FromMilliseconds(36.5));
        Assert.Equal(new WorkerJitMetrics(2, 600, 1.5), end.Since(start));
        Assert.Equal(new WorkerJitMetrics(0, 0, 0), end.Since(end));
    }

    [Fact]
    public void HeapChangeRequiresTwoDifferentCompletedCollectionSamples()
    {
        var start = new WorkerGcSample(7, 1000, 5, 2, 1, TimeSpan.FromMilliseconds(2), 3000);
        var end = new WorkerGcSample(8, 700, 6, 3, 2, TimeSpan.FromMilliseconds(5), 5000);
        Assert.Equal(new WorkerGcMetrics(2000, 1, 1, 1, 3, -300), end.Since(start));
        Assert.Null(start.Since(start).LargeObjectHeapChangeBytes);
        Assert.Null(end.Since(default).LargeObjectHeapChangeBytes);
    }

    private void WriteSource(string name)
    {
        var schema = new Schema([new Field(name, Int64Type.Default, false)], null);
        using var output = File.Create(path);
        using var writer = new ArrowStreamWriter(output, schema);
        using var batch = new RecordBatch(schema, [new Int64Array.Builder().AppendRange([10, 20, 30, 40]).Build()], 4);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(string sql)
    {
        var sources = new Dictionary<string, string> { ["t"] = path };
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)), sources, new(BatchSize: 2));
    }

    [Fact]
    public void OutstandingProjectionOwnsItsDataAfterTheEnumeratorIsDisposed()
    {
        var relation = Bind("SELECT value AS kept FROM t WHERE value >= 20 LIMIT 2");
        using var iter = relation.Read(CancellationToken.None).GetEnumerator();
        Assert.True(iter.MoveNext());
        using var first = iter.Current;
        Assert.True(iter.MoveNext());
        using var second = iter.Current;
        iter.Dispose();

        Assert.Equal("kept", relation.Schema[0].Name);
        Assert.Equal(20L, ((Int64Array)first.Column(0)).GetValue(0));
        Assert.Equal(30L, ((Int64Array)second.Column(0)).GetValue(0));
    }

    [Fact]
    public void ScanObservesCancellationBetweenSlicesAndCanBeReadAgain()
    {
        var relation = Bind("SELECT * FROM t");
        using var cancel = new CancellationTokenSource();
        using (var iter = relation.Read(cancel.Token).GetEnumerator())
        {
            Assert.True(iter.MoveNext());
            using var first = iter.Current;
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => iter.MoveNext());
        }
        int rows = 0;
        foreach (var batch in relation.Read(CancellationToken.None))
        {
            using (batch) rows += batch.Length;
        }
        Assert.Equal(4, rows);
    }

    [Fact]
    public void ReplacedFileWithChangedSchemaFailsBeforeFirstBatch()
    {
        var relation = Bind("SELECT * FROM t");
        WriteSource("renamed");
        using var iter = relation.Read(CancellationToken.None).GetEnumerator();
        Assert.Throws<InvalidDataException>(() => iter.MoveNext());
    }

    [Fact]
    public void RejectsAmbiguousExpressionBeforeFilterSpecialization()
    {
        var scan = new { op = "scan", name = "t" };
        var plan = new { op = "filter", input = scan,
            predicate = new { op = "eq", left = new { col = "value" }, right = new { col = "value", lit = 20 } } };
        var sources = new Dictionary<string, string> { ["t"] = path };
        var error = Assert.Throws<ArgumentException>(() =>
            QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
        Assert.Contains("exactly one", error.Message);
    }

    public void Dispose() => File.Delete(path);
}
