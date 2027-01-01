using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class ParquetFilterReuseTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-filter-reuse-");
    private string Source => Path.Combine(root.FullName, "source.parquet");

    private static void Write(string path, int start)
    {
        var schema = new Schema([new Field("x", Int32Type.Default, false),
            new Field("k", Int32Type.Default, false)], null);
        using var writer = new FileWriter(path, schema);
        using var batch = new RecordBatch(schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 64).Select(i => (i + start) % 2)).Build(),
            new Int32Array.Builder().AppendRange(Enumerable.Range(start, 64)).Build()], 64);
        writer.WriteRecordBatch(batch, 16);
    }

    private Relation Bind(Action<QueryMetrics> done, long memory = 1 << 20)
    {
        var source = new { op = "parquet", name = "t" };
        var filter = new { op = "filter", input = source,
            predicate = new { op = "gt", left = new { col = "x" }, right = new { lit = 0 } } };
        var project = new { op = "project", input = filter, columns = new[] { new { name = "k", expr = new { col = "k" } } } };
        var plan = JsonSerializer.SerializeToElement(new { op = "union", left = project, right = project });
        return QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = Source },
            new EngineOptions(BatchSize: 5, MaxMemoryBytes: memory) { ParquetParallelism = 2 }, done);
    }

    private static List<int> Drain(IEnumerator<RecordBatch> iterator)
    {
        using (iterator)
        {
            var rows = new List<int>();
            while (iterator.MoveNext())
            {
                using var batch = iterator.Current;
                rows.AddRange(((Int32Array)batch.Column(0)).Values);
            }
            return rows;
        }
    }

    [Fact]
    public void PairReplayRespectsHeadroomAndRetainsIndependentSlices()
    {
        var schema = new Schema([new Field("x", Int64Type.Default, true),
            new Field("k", Int64Type.Default, false)], null);
        const int size = 1024;
        var tight = new ResourceBudget(64 * size * sizeof(long) - 1, "tight");
        using var shortAccount = new ResourceAccount(tight, "pairs");
        Assert.Null(SelectionOutput.ForPairReplay(schema, size, shortAccount));
        Assert.Equal(0, tight.Used);
        var budget = new ResourceBudget(1 << 20, "room");
        using var scratch = new ResourceAccount(budget, "pairs");
        var output = SelectionOutput.ForPairReplay(schema, size, scratch)!;
        Assert.Equal(size * sizeof(long), budget.Used);
        var rows = Enumerable.Range(0, size).Select(i => 2 * i).ToArray();
        var input = Enumerable.Range(0, 2 * size).Select(i => (long)i + 1);
        using var batch = new RecordBatch(schema, [
            new Int64Array.Builder().AppendRange(input).Build(),
            new Int64Array.Builder().AppendRange(input.Select(i => -i)).Build()], 2 * size);
        using var all = output.Gather(batch, rows, size, default);
        using var retained = (Int64Array)ArrowArrayFactory.SliceShared(all.Column(1), 3, 11);
        all.Dispose();
        using var small = output.Gather(batch, rows, 5, default);
        Assert.Equal([1L, 3L, 5L, 7L, 9L], ((Int64Array)small.Column(0)).Values.ToArray());
        Assert.Equal(-9L, ((Int64Array)small.Column(1)).GetValue(4));
        foreach (var column in small.Arrays)
            Assert.False(column.Data.Buffers[1].Span[(5 * sizeof(long))..].ContainsAnyExcept((byte)0));
        using var nullable = new RecordBatch(schema, [
            new Int64Array.Builder().AppendNull().Append(2L).Append(3L).Build(),
            new Int64Array.Builder().Append(-1L).Append(-2L).Append(-3L).Build()], 3);
        using var mixed = output.Gather(nullable, rows, 2, default);
        Assert.True(mixed.Column(0).IsNull(0));
        Assert.Equal(3L, ((Int64Array)mixed.Column(0)).GetValue(1));
        Assert.Equal(-3L, ((Int64Array)mixed.Column(1)).GetValue(1));
        using var stop = new CancellationTokenSource();
        stop.Cancel();
        Assert.Throws<OperationCanceledException>(() => output.Gather(batch, rows, 7, stop.Token));
        scratch.Dispose();
        Assert.Equal(0, budget.Used);
        Assert.Equal(-7L, retained.GetValue(0));
        Assert.Equal(-27L, retained.GetValue(10));
    }

    [Fact]
    public void InterleavedActionsKeepTheirOwnFileAndRowPositions()
    {
        if (OperatingSystem.IsWindows()) return; // Open handles prevent replacement on Windows.
        Write(Source, 0);
        var completed = new List<QueryMetrics>();
        var plan = Bind(completed.Add);
        using var first = plan.Read(default).GetEnumerator();
        Assert.True(first.MoveNext());
        using var batch = first.Current;
        string replacement = Path.Combine(root.FullName, "new.parquet");
        Write(replacement, 101);
        File.Move(replacement, Source, overwrite: true);
        var second = Drain(plan.Read(default).GetEnumerator());
        var prefix = ((Int32Array)batch.Column(0)).Values.ToArray();
        var old = prefix.Concat(Drain(first));
        var expected = Enumerable.Range(0, 64).Where(i => i % 2 == 1);
        var fresh = Enumerable.Range(101, 64).Where(i => i % 2 == 1);
        Assert.Equal(expected.Concat(expected), old);
        Assert.Equal(fresh.Concat(fresh), second);
        Assert.Equal(2, completed.Count);
        Assert.All(completed, m =>
        {
            Assert.Equal(64, m.ParquetFilterReuseRows);
            Assert.Equal(0, m.CurrentMemoryBytes);
        });
    }

    [Theory]
    [InlineData(1)]
    [InlineData(33)]
    public void CancellationReleasesPendingAndCompletedSelections(int after)
    {
        Write(Source, 0);
        QueryMetrics? metrics = null;
        var plan = Bind(done => metrics = done);
        using var cancel = new CancellationTokenSource();
        using var iterator = plan.Read(cancel.Token).GetEnumerator();
        int rows = 0;
        while (rows < after)
        {
            Assert.True(iterator.MoveNext());
            using var batch = iterator.Current;
            rows += batch.Length;
        }
        cancel.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(64, Drain(plan.Read(default).GetEnumerator()).Count);
        Assert.Equal(64, metrics.ParquetFilterReuseRows);
    }

    [Fact]
    public void InsufficientScratchBudgetUsesIndependentScans()
    {
        Write(Source, 0);
        QueryMetrics? metrics = null;
        var plan = Bind(done => metrics = done, memory: 1024);
        Assert.Equal(64, Drain(plan.Read(default).GetEnumerator()).Count);
        Assert.Equal(0, metrics!.ParquetFilterReuseRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MandatoryStateCanEvictPagesWithoutInvalidatingReaders(bool duringCapture)
    {
        Write(Source, 0);
        var options = new EngineOptions(BatchSize: 16, MaxMemoryBytes: 128 * 1024);
        var raw = ParquetScan.Bind(Source, null, null, options.BatchSize);
        var slot = new ParquetReusePlan.Slot(Source, raw.Schema, false) { Replays = 1 };
        QueryMetrics? metrics = null;
        var plan = new Relation(raw.Schema, Test);
        Assert.Empty(QueryResources.Execute(plan, options, default, result => metrics = result));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);

        IEnumerable<RecordBatch> Test(CancellationToken token)
        {
            var resources = QueryResources.Current;
            var entry = resources.ParquetScans.Acquire(slot, token)!;
            entry.StartPages(raw.Schema, options, slot.Replays);
            var prefix = Assert.IsType<ParquetPagePrefix>(entry.Prefix);
            using var state = resources.MemoryAccount("Required operator state");
            int count = 0;
            foreach (var batch in prefix.Capture(raw).Read(token))
            {
                using (batch) count += batch.Length;
                if (duringCapture && count == 16) state.Reserve(options.MaxMemoryBytes);
            }
            Assert.Equal(64, count);
            entry.Seal(token);
            if (!duringCapture)
            {
                Assert.True(entry.Ready);
                Assert.False(state.TryReserve(options.MaxMemoryBytes));
                Assert.Same(prefix, entry.Prefix);
                using (var reader = prefix.Read(token).GetEnumerator())
                {
                    Assert.True(reader.MoveNext());
                    using var first = reader.Current;
                    Assert.Throws<StateLimitException>(() => state.Reserve(options.MaxMemoryBytes));
                    Assert.Equal(16, first.Length);
                    Assert.Same(prefix, entry.Prefix);
                }
                state.Reserve(options.MaxMemoryBytes);
            }
            Assert.Null(entry.Prefix);
            Assert.Equal(options.MaxMemoryBytes, state.HeldBytes);
            yield break;
        }
    }

    public void Dispose() => root.Delete(recursive: true);
}
