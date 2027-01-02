using Xunit;

namespace RePark.Tests;

public sealed partial class ParallelIntegerPairSortTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(8)]
    [InlineData(19)]
    public void ClusteredSingleSerialGroupOrdersOnlyTheNullableSecondField(int count)
    {
        var rows = Rows(count).Select(row => row with { Key = null }).ToArray();
        QueryMetrics? metrics = null;
        Assert.Equal(Ordered(rows, 0), Read(Sorted(rows, Options, m => metrics = m)));
        Assert.Equal(count, metrics!.ClusteredPairSortRows);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void ClusteredTinyRunsOrderEveryNullableSignedPermutation(int first)
    {
        var rows = new List<Row>();
        long low = first == 0 ? long.MinValue : int.MinValue;
        long high = first == 0 ? long.MaxValue : int.MaxValue;
        long?[] values = [null, low, -1, 0, 1, 2, high];
        int group = 0;
        for (int length = 1; length <= 7; length++)
        {
            foreach (var permutation in Permutations(values[..length]))
            {
                long? key = group == 0 ? null : first == 0 ? int.MinValue + (long)group : long.MinValue + group;
                foreach (var value in permutation) rows.Add(first == 0 ? new(key, value) : new(value, key));
                group++;
            }
        }
        QueryMetrics? metrics = null;
        int reads = 0;
        var actual = Read(Sorted(rows.ToArray(), Options, m => metrics = m, first, afterInput: () => reads++));
        Assert.Equal(Ordered(rows, first), actual);
        Assert.Equal(1, reads);
        Assert.Equal(rows.Count, metrics!.ClusteredPairSortRows);
        Assert.Equal(0, metrics.ParallelSortRows);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void ClusteredLargeGroupsMatchFullSortWithLessScratch(int first)
    {
        var rows = Rows(100003).Select((row, index) => first == 0
            ? row with { Key = index < 257 ? null : index < 10003 ? int.MinValue : int.MaxValue }
            : row with { Value = index < 257 ? null : index < 10003 ? long.MinValue : long.MaxValue }).ToArray();
        QueryMetrics? clustered = null, full = null;
        var actual = Read(Sorted(rows, Options, m => clustered = m, first));
        var expected = Read(Sorted(rows, Options with { ClusteredPairSort = false }, m => full = m, first));
        Assert.Equal(Ordered(rows, first), actual);
        Assert.Equal(expected, actual);
        Assert.Equal(rows.Length, clustered!.ClusteredPairSortRows);
        Assert.Equal(0, clustered.ParallelSortRows);
        Assert.Equal(0, full!.ClusteredPairSortRows);
        Assert.Equal(rows.Length, full.ParallelSortRows);
        Assert.True(clustered.PeakMemoryBytes < full.PeakMemoryBytes);
        AssertClean(clustered, Options);
        AssertClean(full, Options);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void ClusteredSpillBuffersMergeOverlappingKeyRanges(int first)
    {
        const int capacity = 257;
        var rows = Rows(10 * capacity + 113).Select((row, index) =>
        {
            long? key = index % capacity < 7 ? null : index % capacity / 7 - 20;
            return first == 0 ? row with { Key = key } : row with { Value = key };
        }).ToArray();
        var options = Options with { MaxStateRows = capacity, BatchSize = 31 };
        QueryMetrics? metrics = null;
        var actual = Read(Sorted(rows, options, m => metrics = m, first));
        Assert.Equal(Ordered(rows, first), actual);
        Assert.Equal(rows.Length, metrics!.ClusteredPairSortRows);
        Assert.Equal(0, metrics.ParallelSortRows);
        Assert.True(metrics.SpillRuns > 10);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void ClusteredLateKeyDisorderUsesTheFullParallelSort(int first)
    {
        var rows = Rows(100003).Select((row, index) => first == 0
            ? row with { Key = index == 100002 ? null : index / 7 }
            : row with { Value = index == 100002 ? long.MinValue : index / 7 }).ToArray();
        QueryMetrics? metrics = null;
        var actual = Read(Sorted(rows, Options, m => metrics = m, first));
        Assert.Equal(Ordered(rows, first), actual);
        Assert.Equal(0, metrics!.ClusteredPairSortRows);
        Assert.Equal(rows.Length, metrics.ParallelSortRows);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void ClusteredDetectionRestartsAfterADisorderedGenerationBuffer()
    {
        const int capacity = 257;
        var rows = Rows(2 * capacity + 19).Select((row, index) => row with
        {
            Key = index < capacity ? capacity - index : (index % capacity) / 7
        }).ToArray();
        var options = Options with { MaxStateRows = capacity };
        QueryMetrics? metrics = null;
        Assert.Equal(Ordered(rows, 0), Read(Sorted(rows, options, m => metrics = m)));
        Assert.Equal(capacity + 19, metrics!.ClusteredPairSortRows);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ClusteredSpillDisposalAndCancellationReleaseState(bool cancel)
    {
        var rows = Rows(200003).Select((row, index) => row with { Key = index / 7 }).ToArray();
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
        Assert.Equal(Ordered(rows, 0).First(), ReadRow(output, 0));
        Assert.Equal(rows.Length, metrics!.ClusteredPairSortRows);
        AssertClean(metrics, options);
    }

    [Fact]
    public void ClusteredPreSortCancellationReleasesTheGenerationBuffer()
    {
        var rows = Rows(100003).Select((row, index) => row with { Key = index / 7 }).ToArray();
        using var cancellation = new CancellationTokenSource();
        QueryMetrics? metrics = null;
        var relation = Sorted(rows, Options, m => metrics = m, afterInput: cancellation.Cancel);
        Assert.Throws<OperationCanceledException>(() => Read(relation, cancellation.Token));
        Assert.Equal(0, metrics!.ClusteredPairSortRows);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void ClusteredCancellationDuringComputationReleasesTheGenerationBuffer()
    {
        var rows = Rows(1_000_000).Select((row, index) => row with { Key = index < 7 ? 0 : 1 }).ToArray();
        using var cancellation = new CancellationTokenSource();
        QueryMetrics? metrics = null;
        var relation = Sorted(rows, Options, m => metrics = m, afterInput: () => cancellation.CancelAfter(5));
        Assert.Throws<OperationCanceledException>(() => Read(relation, cancellation.Token));
        Assert.Equal(rows.Length, metrics!.IntegerPairSortRows);
        Assert.Equal(0, metrics.ParallelSortRows);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void ClusteredSpillFailureReleasesTheGenerationBufferAndPartialFiles()
    {
        var rows = Rows(80000).Select((row, index) => row with { Key = index / 7 }).ToArray();
        var options = Options with { MaxStateRows = 65537, MaxSpillBytes = 1 };
        QueryMetrics? metrics = null;
        Assert.Throws<StateLimitException>(() => Read(Sorted(rows, options, m => metrics = m)));
        Assert.Equal(options.MaxStateRows, metrics!.ClusteredPairSortRows);
        AssertClean(metrics, options);
    }

    private static IOrderedEnumerable<Row> Ordered(IEnumerable<Row> rows, int first) => first == 0
        ? rows.OrderBy(row => row.Key).ThenBy(row => row.Value)
        : rows.OrderBy(row => row.Value).ThenBy(row => row.Key);

    private static IEnumerable<long?[]> Permutations(long?[] values, int start = 0)
    {
        if (start == values.Length)
        {
            yield return values.ToArray();
            yield break;
        }
        for (int i = start; i < values.Length; i++)
        {
            (values[start], values[i]) = (values[i], values[start]);
            foreach (var permutation in Permutations(values, start + 1)) yield return permutation;
            (values[start], values[i]) = (values[i], values[start]);
        }
    }
}
