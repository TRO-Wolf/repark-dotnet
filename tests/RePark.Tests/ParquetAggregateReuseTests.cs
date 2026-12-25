using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetAggregateReuseTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-sums-");
    private string Source => Path.Combine(root.FullName, "sums.parquet");
    private readonly List<QueryMetrics> completed = [];

    private static void Write(string path, Int128 amount)
    {
        var type = new Decimal128Type(38, 0);
        var schema = new Schema([new Field("k", Int64Type.Default, false),
            new Field("v", type, false), new Field("x", Int32Type.Default, false)], null);
        var values = new Decimal128Array.Builder(type);
        for (int i = 0; i < 64; i++) DecimalMath.Append(values, amount);
        using var writer = new FileWriter(path, schema);
        using var batch = new RecordBatch(schema, [
            new Int64Array.Builder().AppendRange(Enumerable.Range(0, 64).Select(i => i % 8L)).Build(),
            values.Build(), new Int32Array.Builder().AppendRange(Enumerable.Repeat(1, 64)).Build()], 64);
        writer.WriteRecordBatch(batch, 16);
    }

    private Relation Bind(int limit = 64, bool reuse = true)
    {
        var filter = new { op = "filter", input = new { op = "parquet", name = "t" },
            predicate = new { op = "gt", left = new { col = "x" }, right = new { lit = 0 } } };
        var sum = new { op = "aggregate", input = filter, keys = new[] { "k" },
            metrics = new[] { new { fn = "sum", column = "v", name = "total" } } };
        var plan = JsonSerializer.SerializeToElement(new { op = "union", left = sum, right = sum });
        var options = new EngineOptions(BatchSize: 2, MaxStateRows: limit, SpillDirectory: root.FullName)
            { FuseFilteredAggregate = false, ReuseParquetPages = reuse };
        return QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = Source }, options, completed.Add);
    }

    private static List<Int128> Drain(IEnumerator<RecordBatch> reader)
    {
        using (reader)
        {
            var totals = new List<Int128>();
            while (reader.MoveNext())
            {
                using var page = reader.Current;
                for (int i = 0; i < page.Length; i++)
                    totals.Add(DecimalMath.Read((Decimal128Array)page.Column(1), i)!.Value);
            }
            return totals;
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(9)]
    public void CancellationDuringCaptureOrReplayLeavesReturnedBatchesReadable(int after)
    {
        Write(Source, 3);
        var plan = Bind();
        using var cancel = new CancellationTokenSource();
        using var reader = plan.Read(cancel.Token).GetEnumerator();
        int rows = 0;
        while (true)
        {
            Assert.True(reader.MoveNext());
            rows += reader.Current.Length;
            if (rows >= after) break;
            reader.Current.Dispose();
        }
        using var retained = reader.Current;
        cancel.Cancel();
        Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        var metrics = Assert.Single(completed);
        Assert.Equal(after > 8 ? rows - 8 : 0, metrics.ParquetAggregateReuseRows);
        Assert.Equal((Int128)24, DecimalMath.Read((Decimal128Array)retained.Column(1), 0));
        Assert.Equal(16, Drain(plan.Read(default).GetEnumerator()).Count);
        Assert.Equal(8, completed[^1].ParquetAggregateReuseRows);
    }

    [Fact]
    public void InterleavedExecutionsKeepTheirOwnPinnedInput()
    {
        if (OperatingSystem.IsWindows()) return; // Open handles prevent replacement on Windows.
        Write(Source, 3);
        var plan = Bind();
        using var reader = plan.Read(default).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        var replacement = Path.Combine(root.FullName, "next.parquet");
        Write(replacement, 7);
        File.Move(replacement, Source, overwrite: true);
        Assert.Equal(Enumerable.Repeat((Int128)56, 16), Drain(plan.Read(default).GetEnumerator()));
        Assert.Equal(Enumerable.Repeat((Int128)24, 16 - first.Length), Drain(reader));
        Assert.Equal(2, completed.Count);
        Assert.All(completed, m => Assert.Equal(8, m.ParquetAggregateReuseRows));
    }

    [Fact]
    public void RefusedLaterPagesNeverPublishThePrefix()
    {
        Write(Source, 2);
        var results = Drain(Bind(limit: 5).Read(default).GetEnumerator());
        Assert.Equal(Enumerable.Repeat((Int128)16, 16), results);
        Assert.Equal(0, Assert.Single(completed).ParquetAggregateReuseRows);
    }

    [Fact]
    public void MandatoryStateCanReclaimIdleResultsButNotInterruptAReplay()
    {
        Write(Source, 1);
        var options = new EngineOptions(MaxMemoryBytes: 128 * 1024);
        using var batch = Bind().Read(default).First();
        var schema = batch.Schema;
        var plan = new Relation(schema, Test);
        Assert.Empty(QueryResources.Execute(plan, options, default, completed.Add));
        Assert.Equal(batch.Length, completed[^1].ParquetAggregateReuseRows);

        IEnumerable<RecordBatch> Test(CancellationToken token)
        {
            var resources = QueryResources.Current;
            var slot = new ParquetReusePlan.Slot(Source, schema, true) { Replays = 1 };
            var entry = resources.ParquetScans.Acquire(slot, token)!;
            long available = resources.AvailableMemoryBytes;
            var pages = ParquetPageBuffer.TryCreate(schema, options, resources)!;
            entry.Aggregate = pages;
            Assert.True(pages.TryAppend(batch, token));
            Assert.True(pages.TryAppend(batch, token));
            entry.AggregateReady = true;
            using var state = resources.MemoryAccount("Mandatory state");
            using (var replay = entry.ReplayAggregate(schema, token).GetEnumerator())
            {
                Assert.True(replay.MoveNext());
                using var retained = replay.Current;
                resources.ParquetScans.ReleaseIdlePages();
                Assert.Same(pages, entry.Aggregate);
                Assert.Equal((Int128)8, DecimalMath.Read((Decimal128Array)retained.Column(1), 0));
            }
            Assert.False(state.TryReserve(available));
            state.Reserve(available);
            Assert.Null(entry.Aggregate);
            Assert.False(entry.AggregateReady);
            yield break;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DecimalOverflowNeverPublishesResults(bool reuse)
    {
        Write(Source, Int128.MaxValue / 2);
        var plan = Bind(reuse: reuse);
        Assert.Throws<OverflowException>(() => Drain(plan.Read(default).GetEnumerator()));
        Assert.Equal(0, Assert.Single(completed).ParquetAggregateReuseRows);
    }

    public void Dispose()
    {
        root.Delete(recursive: true);
        Assert.All(completed, m =>
        {
            Assert.Equal(0, m.CurrentMemoryBytes);
            Assert.Equal(0, m.CurrentSpillBytes);
        });
    }
}
