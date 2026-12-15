using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Array = System.Array;

namespace QEngine.Tests;

public sealed partial class ParallelIntegerPairSortTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-parallel-pairs-");
    private string Spill => Path.Combine(root.FullName, "spill");
    private static readonly Type Ops = typeof(QueryEngine).Assembly.GetType("QEngine.RelationalOps", true)!;
    private static readonly Type Resources = typeof(QueryEngine).Assembly.GetType("QEngine.QueryResources", true)!;
    private static readonly MethodInfo Sort = Ops.GetMethod("SortDistinctTuples", BindingFlags.Static | BindingFlags.NonPublic)!;
    private static readonly Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>> Execute =
        Resources.GetMethod("Execute", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>>>();
    private static readonly Schema Schema = new([
        new Field("k", Int32Type.Default, true), new Field("v", Int64Type.Default, true)
    ], null);
    private readonly record struct Row(long? Key, long? Value);
    private EngineOptions Options => new(BatchSize: 4093, MaxStateRows: 1_000_000,
        MaxMemoryBytes: 128 * 1024 * 1024, SpillDirectory: Spill, MaxSpillBytes: 128 * 1024 * 1024)
        { ExecutionParallelism = 4 };

    [Theory]
    [InlineData(2, 67001, 0)]
    [InlineData(3, 100003, 1)]
    [InlineData(4, 131079, 0)]
    [InlineData(5, 170003, 1)]
    [InlineData(8, 270007, 0)]
    public void UnevenParallelPartitionsMatchSerialAndNullableTupleOrder(int workers, int count, int first)
    {
        var rows = Rows(count);
        var options = Options with { ExecutionParallelism = workers };
        QueryMetrics? serial = null, parallel = null;
        var expected = Read(Sorted(rows, options with { ExecutionParallelism = 1 }, m => serial = m, first));
        var actual = Read(Sorted(rows, options, m => parallel = m, first));
        Assert.Equal(first == 0 ? rows.OrderBy(r => r.Key).ThenBy(r => r.Value) : rows.OrderBy(r => r.Value).ThenBy(r => r.Key), actual);
        Assert.Equal(expected, actual);
        Assert.Equal(0, serial!.ParallelSortRows);
        Assert.Equal(count, parallel!.ParallelSortRows);
        Assert.Equal(workers, parallel.MaxSortWorkers);
        // One generation buffer and one scratch array, both with 24-byte pairs.
        Assert.True(parallel.PeakMemoryBytes >= 2L * 24 * count + workers * 8192L);
        AssertClean(parallel, options);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TiesAcrossEveryMergeBoundaryRetainAllIdenticalTuples(bool nulls)
    {
        Row row = nulls ? new(null, null) : new(int.MinValue, long.MaxValue);
        var rows = Enumerable.Repeat(row, 131079).ToArray();
        QueryMetrics? metrics = null;
        var actual = Read(Sorted(rows, Options, m => metrics = m));
        Assert.Equal(rows, actual);
        Assert.Equal(rows.Length, metrics!.ParallelSortRows);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void ParallelSpillRunsAndSerialTailMatchSerialMerge(int first)
    {
        var rows = Rows(300009);
        var options = Options with { MaxStateRows = 65537 };
        QueryMetrics? metrics = null;
        var expected = Read(Sorted(rows, options with { ExecutionParallelism = 1 }, _ => { }, first));
        Assert.Equal(expected, Read(Sorted(rows, options, m => metrics = m, first)));
        Assert.Equal(4L * options.MaxStateRows, metrics!.ParallelSortRows);
        Assert.Equal(2, metrics.MaxSortWorkers);
        Assert.True(metrics.SpillRuns >= 5);
        AssertClean(metrics, options);
    }

    [Fact]
    public void ScratchPressureFallsBackWithoutExceedingSharedBudget()
    {
        var rows = Rows(65543);
        var options = Options with { MaxStateRows = rows.Length, MaxMemoryBytes = 8 * 1024 * 1024 };
        QueryMetrics? metrics = null;
        var actual = Read(Sorted(rows, options, m => metrics = m, pressureBytes: 5 * 1024 * 1024));
        Assert.Equal(rows.OrderBy(r => r.Key).ThenBy(r => r.Value), actual);
        Assert.Equal(0, metrics!.ParallelSortRows);
        AssertClean(metrics, options);

        // With 4 MiB free, compact pairs fit both arrays and worker state.
        Assert.Equal(actual, Read(Sorted(rows, options, m => metrics = m, pressureBytes: 4 * 1024 * 1024)));
        Assert.Equal(rows.Length, metrics!.ParallelSortRows);
        AssertClean(metrics, options);
        Read(Sorted(rows[..1023], options, m => metrics = m));
        Assert.Equal(0, metrics!.ParallelSortRows);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyDisposalAndCancellationReleaseParallelRunsAndKeepOutputValid(bool cancel)
    {
        var rows = Rows(200003);
        var options = Options with { MaxStateRows = 65537 };
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Sorted(rows, options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        Assert.NotEmpty(Directory.EnumerateFileSystemEntries(Spill));
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        var expected = rows.OrderBy(r => r.Key).ThenBy(r => r.Value).First();
        Assert.Equal(expected, ReadRow(output, 0));
        Assert.True(metrics!.ParallelSortRows > 0);
        AssertClean(metrics, options);
    }

    [Fact]
    public async Task CancellationDuringParallelComputationJoinsWorkersAndReleasesScratch()
    {
        var rows = Rows(1_000_000);
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        // Arm only after the last input batch. The first Task.Run worker to enter
        // this execution context cancels the query, even on a saturated thread pool
        // where a timer callback could be delayed until the entire sort finishes.
        var sorting = new AsyncLocal<bool>(change =>
        {
            if (change.ThreadContextChanged && change.CurrentValue) cancellation.Cancel();
        });
        var relation = Sorted(rows, Options, m => metrics = m, afterInput: () => sorting.Value = true);
        // A dedicated caller prevents the pool from inlining every worker in
        // the caller's own context when the runner has a single processor.
        await Task.Factory.StartNew(() =>
            Assert.Throws<OperationCanceledException>(() => Read(relation, cancellation.Token)),
            CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        Assert.Equal(rows.Length, metrics!.ParallelSortRows);
        Assert.Equal(4, metrics.MaxSortWorkers);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void SpillFailureAfterParallelComputationReleasesScratchAndPartialFiles()
    {
        var options = Options with { MaxStateRows = 65537, MaxSpillBytes = 1 };
        QueryMetrics? metrics = null;
        Assert.Throws<StateLimitException>(() => Read(Sorted(Rows(80000), options, m => metrics = m)));
        Assert.Equal(options.MaxStateRows, metrics!.ParallelSortRows);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData("k", 0)]
    [InlineData("v", 1)]
    public void FusedDistinctCountMatchesSerialWithBothIntegerKeyOrders(string key, int first)
    {
        var rows = Rows(140009);
        string path = Path.Combine(root.FullName, "input.arrows");
        using (var stream = File.Create(path))
        using (var writer = new ArrowStreamWriter(stream, Schema))
        {
            writer.WriteStart();
            foreach (var batch in Input(rows, default))
                using (batch) writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        string sql = $"SELECT {key},count(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY {key}";
        var options = Options with { MaxStateRows = 65537 };
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        QueryMetrics? serial = null, parallel = null;
        var sources = new Dictionary<string, string> { ["t"] = path };
        var expected = ReadCounts(QueryEngine.Bind(plan, sources, options with { ExecutionParallelism = 1 }, m => serial = m));
        var actual = ReadCounts(QueryEngine.Bind(plan, sources, options, m => parallel = m));
        Assert.Equal(expected, actual);
        Assert.Equal(rows.Distinct().GroupBy(r => first == 0 ? r.Key : r.Value)
            .OrderBy(g => g.Key).Select(g => new Row(g.Key, g.LongCount())), actual);
        Assert.Equal(serial!.DistinctCountUniqueRows, parallel!.DistinctCountUniqueRows);
        Assert.True(parallel.ParallelSortRows > 0);
        AssertClean(parallel, options);
    }

    private Relation Sorted(Row[] rows, EngineOptions options, Action<QueryMetrics> done, int first = 0,
        long pressureBytes = 0, Action? afterInput = null)
    {
        var keyType = Ops.GetNestedType("SortKey", BindingFlags.NonPublic)!;
        var keys = Array.CreateInstance(keyType, 2);
        keys.SetValue(Activator.CreateInstance(keyType, first, false), 0);
        keys.SetValue(Activator.CreateInstance(keyType, 1 - first, false), 1);
        var relation = new Relation(Schema, ReadSort);
        return new Relation(Schema, ct => Execute(relation, options, ct, done));

        IEnumerable<RecordBatch> ReadSort(CancellationToken token)
        {
            var current = Resources.GetProperty("Current", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;
            using var pinned = (IDisposable)Resources.GetMethod("MemoryAccount", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(current, ["Pinned upstream test state"])!;
            var input = new Relation(Schema, ReadInput);
            foreach (var batch in (IEnumerable<RecordBatch>)Sort.Invoke(null, [input, keys, options, token])!) yield return batch;

            IEnumerable<RecordBatch> ReadInput(CancellationToken ct)
            {
                foreach (var batch in Input(rows, ct)) yield return batch;
                if (pressureBytes != 0) pinned.GetType().GetMethod("Reserve", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(pinned, [pressureBytes]);
                afterInput?.Invoke();
            }
        }
    }

    private static IEnumerable<RecordBatch> Input(Row[] rows, CancellationToken token)
    {
        for (int start = 0; start < rows.Length; start += 4093)
        {
            token.ThrowIfCancellationRequested();
            int length = Math.Min(4093, rows.Length - start);
            var keys = new Int32Array.Builder();
            var values = new Int64Array.Builder();
            for (int i = start; i < start + length; i++)
            {
                if (rows[i].Key is { } key) keys.Append(checked((int)key)); else keys.AppendNull();
                if (rows[i].Value is { } value) values.Append(value); else values.AppendNull();
            }
            yield return new RecordBatch(Schema, [keys.Build(), values.Build()], length);
        }
    }

    private static Row[] Rows(int count) => Enumerable.Range(0, count).Select(i =>
    {
        uint mixed = unchecked((uint)i * 2654435761U);
        return new Row(i % 41 == 0 ? null : i % 29 == 0 ? int.MinValue : (long)(mixed % 509) - 254,
            i % 43 == 0 ? null : i % 31 == 0 ? long.MaxValue : i % 37 == 0 ? long.MinValue : (long)(mixed % 997) - 498);
    }).ToArray();

    private static List<Row> Read(Relation relation, CancellationToken token = default)
    {
        var rows = new List<Row>();
        foreach (var batch in relation.Read(token))
            using (batch)
                for (int row = 0; row < batch.Length; row++) rows.Add(ReadRow(batch, row));
        return rows;
    }

    private static Row ReadRow(RecordBatch batch, int row) =>
        new(((Int32Array)batch.Column(0)).GetValue(row), ((Int64Array)batch.Column(1)).GetValue(row));

    private static Row[] ReadCounts(Relation relation)
    {
        var rows = new List<Row>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(new(batch.Column(0) is Int32Array ints ? ints.GetValue(row) : ((Int64Array)batch.Column(0)).GetValue(row),
                        ((Int64Array)batch.Column(1)).GetValue(row)));
        return rows.OrderBy(r => r.Key).ToArray();
    }

    private void AssertClean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
