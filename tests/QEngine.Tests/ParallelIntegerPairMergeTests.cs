using System.Reflection;
using Xunit;

namespace QEngine.Tests;

public sealed partial class ParallelIntegerPairSortTests
{
    [Theory]
    [InlineData(2, 0)]
    [InlineData(3, 1)]
    [InlineData(4, 0)]
    [InlineData(5, 1)]
    [InlineData(8, 0)]
    public void SpillMergeParallelizesAcrossPagesWithoutParallelRunSorting(int workers, int first)
    {
        var rows = Rows(139117);
        var options = Options with { BatchSize = 8192, MaxStateRows = 16387, ExecutionParallelism = workers };
        QueryMetrics? serial = null, parallel = null;
        var expected = Read(Sorted(rows, options with { ExecutionParallelism = 1 }, m => serial = m, first));
        var actual = Read(Sorted(rows, options, m => parallel = m, first));
        Assert.Equal(first == 0 ? rows.OrderBy(r => r.Key).ThenBy(r => r.Value) : rows.OrderBy(r => r.Value).ThenBy(r => r.Key), actual);
        Assert.Equal(expected, actual);
        Assert.Equal(0, serial!.ParallelMergeRows);
        Assert.Equal(0, serial.MaxMergeWorkers);
        Assert.Equal(0, parallel!.ParallelSortRows);
        Assert.True(parallel.ParallelMergeRows >= options.MaxStateRows * 8L);
        Assert.Equal(workers, parallel.MaxMergeWorkers);
        AssertClean(serial, options);
        AssertClean(parallel, options);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void SpillMergeKeepsAllEqualTuplesAcrossPageAndRunBoundaries(bool nulls)
    {
        Row row = nulls ? new(null, null) : new(int.MinValue, long.MaxValue);
        var rows = Enumerable.Repeat(row, 139117).ToArray();
        var options = Options with { BatchSize = 8192, MaxStateRows = 16387 };
        QueryMetrics? metrics = null;
        Assert.Equal(rows, Read(Sorted(rows, options, m => metrics = m)));
        Assert.True(metrics!.ParallelMergeRows > 0);
        Assert.Equal(4, metrics.MaxMergeWorkers);
        AssertClean(metrics, options);
    }

    [Fact]
    public void SpillMergeDisjointRunsAndTinyPagesUseSerialWork()
    {
        var options = Options with { BatchSize = 8192, MaxStateRows = 16384 };
        var rows = Enumerable.Range(0, 8 * options.MaxStateRows)
            .Select(i => new Row(i / options.MaxStateRows == 7 ? null : 8 - i / options.MaxStateRows,
                i % 13 == 0 ? null : i % options.MaxStateRows)).ToArray();
        QueryMetrics? metrics = null;
        Assert.Equal(rows.OrderBy(r => r.Key).ThenBy(r => r.Value), Read(Sorted(rows, options, m => metrics = m)));
        Assert.Equal(0, metrics!.ParallelMergeRows);
        AssertClean(metrics, options);

        using (var iterator = Sorted(rows, options, m => metrics = m).Read(default).GetEnumerator())
        {
            Assert.True(iterator.MoveNext());
            using var batch = iterator.Current;
            iterator.Dispose();
            Assert.Equal(new Row(null, null), ReadRow(batch, 0));
            AssertClean(metrics, options);
        }

        options = options with { BatchSize = 511 };
        rows = Rows(45001);
        Assert.Equal(rows.OrderBy(r => r.Key).ThenBy(r => r.Value), Read(Sorted(rows, options, m => metrics = m)));
        Assert.Equal(0, metrics!.ParallelMergeRows);
        AssertClean(metrics, options);
    }

    [Fact]
    public void SpillMergeScratchPressureFallsBackWithinTheSharedBudget()
    {
        var rows = Rows(4 * 65537 + 4099);
        var options = Options with { BatchSize = 8192, MaxStateRows = 65537, MaxMemoryBytes = 8 * 1024 * 1024 };
        QueryMetrics? metrics = null;
        var expected = Read(Sorted(rows, options with { ExecutionParallelism = 1 }, _ => { }));
        Assert.Equal(expected, Read(Sorted(rows, options, m => metrics = m, pressureBytes: 6656 * 1024)));
        Assert.Equal(0, metrics!.ParallelMergeRows);
        AssertClean(metrics, options);
        // Leave 2 MiB for readers, both compact arrays and an Arrow output page.
        Assert.Equal(expected, Read(Sorted(rows, options, m => metrics = m, pressureBytes: 6 * 1024 * 1024)));
        Assert.True(metrics!.ParallelMergeRows > 0);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SpillMergeDisposalAndCancellationKeepReturnedBatchesValid(bool cancel)
    {
        var rows = Rows(139117);
        var options = Options with { BatchSize = 8192, MaxStateRows = 16387 };
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Sorted(rows, options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var batch = iterator.Current;
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(rows.OrderBy(r => r.Key).ThenBy(r => r.Value).First(), ReadRow(batch, 0));
        Assert.True(metrics!.ParallelMergeRows > 0);
        AssertClean(metrics, options);
    }

    [Fact]
    public void SpillMergeDiskFailureReleasesWorkersReadersAndPartialOutput()
    {
        var options = Options with { BatchSize = 8192, MaxStateRows = 16387, MaxSpillBytes = 2 * 1024 * 1024 };
        QueryMetrics? metrics = null;
        Assert.Throws<StateLimitException>(() => Read(Sorted(Rows(139117), options, m => metrics = m)));
        Assert.True(metrics!.ParallelMergeRows > 0);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SpillMergeWorkerFailureAndCancellationJoinEveryDispatchedWorker(bool cancel)
    {
        var sortType = Ops.GetNestedType("IntegerPairSort", BindingFlags.NonPublic)!;
        var workerType = sortType.GetNestedType("PairWorkers", BindingFlags.NonPublic)!;
        using var cancellation = new CancellationTokenSource();
        using var workers = (IDisposable)Activator.CreateInstance(workerType, [4, cancellation.Token])!;
        using var entered = new CountdownEvent(4);
        int active = 0, finished = 0;
        Action<int, CancellationToken> action = (index, token) =>
        {
            Interlocked.Increment(ref active);
            try
            {
                entered.Signal();
                Assert.True(entered.Wait(TimeSpan.FromSeconds(10)));
                if (index == 3)
                {
                    if (cancel) cancellation.Cancel();
                    else throw new IOException("merge worker test failure");
                }
                Assert.True(token.WaitHandle.WaitOne(TimeSpan.FromSeconds(10)));
                token.ThrowIfCancellationRequested();
            }
            finally
            {
                Interlocked.Decrement(ref active);
                Interlocked.Increment(ref finished);
            }
        };
        var error = Assert.Throws<TargetInvocationException>(() =>
            workerType.GetMethod("Run", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(workers, [4, action]));
        if (cancel) Assert.IsType<OperationCanceledException>(error.InnerException);
        else Assert.IsType<IOException>(error.InnerException);
        Assert.Equal(0, active);
        Assert.Equal(4, finished);
    }
}
