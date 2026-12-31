using Apache.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed partial class DirectPairReductionTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void NullFreeWindowsCheckTheRetainedPrefixAndLateDisorder(bool reverse, bool regress)
    {
        // Bind emits sliced 17-row chunks. Move from a full null-key page
        // to the smallest signed key and cross several partial spill pages.
        var rows = Enumerable.Range(0, 611).Select(i =>
        {
            long? key = i < 17 ? null : long.MinValue + (i - 17) / 5;
            return reverse ? new Row(i % 3, key) : new Row(key, i % 3);
        }).ToArray();
        if (regress) rows[^1] = rows[17];
        int[] keys = [reverse ? 1 : 0];
        var options = SpillOptions;
        QueryMetrics? metrics = null;
        var result = Read(Bind(rows, PairSchema(!reverse, reverse), keys, options, m => metrics = m));
        Assert.Equal(Expected(rows, keys), result);
        Assert.True(metrics!.SpillRuns > 0);
        Assert.Equal(!regress, metrics.ReplayedPairRows > 0);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(4096, false)]
    [InlineData(4096, true)]
    [InlineData(64, false)]
    [InlineData(64, true)]
    public void OneSlicedBatchCanResumeAtGrowthAndSpillBoundaries(int capacity, bool regress)
    {
        // A single Arrow batch crosses both power-of-two growth points.
        // Spill keeps the last prefix, so its next window starts partway
        // through a group. The first new key must still check that prefix.
        var rows = Enumerable.Range(0, 2107).Select(i => new Row(
            i % 5 == 0 ? null : i % 3 == 0 ? 0 : i % 11,
            i < 7 ? null : long.MinValue + i / 7)).ToArray();
        if (regress) rows[2048] = new Row(0, null);
        rows[^1] = new Row(int.MinValue, long.MaxValue);
        var schema = PairSchema(false, true);
        var options = Options with { MaxStateRows = capacity };
        QueryMetrics? metrics = null;
        var input = new Relation(schema, ReadBatch);
        Assert.Equal(Expected(rows, [1, 1]), Read(Bind(input, [1, 1], options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.IntegerPairSortRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        Assert.Equal(capacity == 64, metrics.SpillRuns > 0);
        Assert.Equal(regress ? 0 : rows.Length, metrics.ReplayedPairRows + metrics.ClusteredDistinctCountRows);
        AssertClean(metrics, options);

        IEnumerable<RecordBatch> ReadBatch(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            using var values = Column(rows.Select(row => row.First), false, 5);
            using var keys = Column(rows.Select(row => row.Second), true, 13);
            yield return new RecordBatch(schema,
                [Slice(values, 5, rows.Length), Slice(keys, 13, rows.Length)], rows.Length);
        }
    }

    [Fact]
    public void ClusteredTinyPrefixesCompareNullZeroAndSignedExtremaExactly()
    {
        long?[] values = [null, 0, 64, 128, -64, long.MinValue, long.MaxValue];
        var random = new Random(25);
        var rows = Enumerable.Range(0, 257).SelectMany(key => Enumerable.Range(0, key % 7 + 1)
            .Select(_ => new Row(key, values[random.Next(values.Length)]))).ToArray();
        QueryMetrics? metrics = null;
        Assert.Equal(Expected(rows, [0]), Read(Bind(rows, PairSchema(false, true), [0], Options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.ClusteredDistinctCountRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(false, false, 0)]
    [InlineData(false, true, 0)]
    [InlineData(true, false, 0)]
    [InlineData(true, true, 0)]
    [InlineData(false, false, 1)]
    [InlineData(false, true, 1)]
    [InlineData(true, false, 1)]
    [InlineData(true, true, 1)]
    public void ClusteredCountsNullablePrefixesAcrossInputAndOutputBoundaries(bool wideFirst, bool wideSecond, int first)
    {
        var schema = PairSchema(wideFirst, wideSecond);
        long low = (first == 0 ? wideFirst : wideSecond) ? long.MinValue : int.MinValue;
        long high = (first == 0 ? wideFirst : wideSecond) ? long.MaxValue : int.MaxValue;
        long lowValue = (first == 0 ? wideSecond : wideFirst) ? long.MinValue : int.MinValue;
        long highValue = (first == 0 ? wideSecond : wideFirst) ? long.MaxValue : int.MaxValue;
        long?[] keys = [null, low, -1, 0, 1, high];
        long?[] values = [highValue, null, lowValue, highValue, 0, null, -1];
        var rows = keys.SelectMany(key => values.Select(value => first == 0
            ? new Row(key, value) : new Row(value, key))).ToArray();
        // Every seven-row prefix crosses the 17-row Arrow batches somewhere;
        // BatchSize=1 also forces the reducer's full/retry path for each key.
        var options = Options with { BatchSize = 1, ClusteredPairSort = false };
        QueryMetrics? metrics = null, control = null;
        foreach (int[] grouped in new int[][] { [first], [first, first] })
        {
            Assert.Equal(Expected(rows, grouped), Read(Bind(rows, schema, grouped, options, m => metrics = m)));
            Assert.Equal(Read(Bind(rows, schema, grouped, options with { ClusteredDistinctCount = false }, m => control = m)),
                Read(Bind(rows, schema, grouped, options, m => metrics = m)));
            Assert.Equal(rows.Length, metrics!.ClusteredDistinctCountRows);
            Assert.Equal(rows.Length, metrics.TypedDistinctCountRows);
            Assert.Equal(rows.Length, metrics.DirectPairReductionRows);
            Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
            Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
            Assert.Equal(0, control!.ClusteredDistinctCountRows);
            Assert.Equal(0, metrics.ClusteredPairSortRows);
            Assert.Equal(0, metrics.SpillRuns);
            AssertClean(metrics, options);
            AssertClean(control, options);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void ClusteredLongPrefixesUseBoundedFallbackAndPreserveEveryDistinctValue(int first)
    {
        long?[] values = Enumerable.Range(0, 1237).Select(i => i % 31 == 0 ? null : (long?)(i % 149)).Reverse().ToArray();
        var rows = new long?[] { null, -1, 7 }.SelectMany(key => values.Select(value => first == 0
            ? new Row(key, value) : new Row(value, key))).ToArray();
        var options = Options with { BatchSize = 1 };
        QueryMetrics? metrics = null;
        Assert.Equal(Expected(rows, [first]), Read(Bind(rows, PairSchema(true, true), [first], options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.ClusteredDistinctCountRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        Assert.Equal(0, metrics.SpillRuns);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(0, 17)]
    [InlineData(0, 83)]
    [InlineData(1, 17)]
    [InlineData(1, 83)]
    public void ClusteredRegressionAtBatchBoundaryOrFinalRowUsesExactSort(int first, int regression)
    {
        var rows = Enumerable.Range(0, 84).Select(i =>
        {
            long? key = i == regression ? null : i / 7;
            long? value = i % 3 == 0 ? null : i % 5;
            return first == 0 ? new Row(key, value) : new Row(value, key);
        }).ToArray();
        QueryMetrics? metrics = null;
        Assert.Equal(Expected(rows, [first]), Read(Bind(rows, PairSchema(true, false), [first], Options, m => metrics = m)));
        Assert.Equal(0, metrics!.ClusteredDistinctCountRows);
        Assert.Equal(rows.Length, metrics.TypedDistinctCountRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void BothGroupedFieldsDisabledDirectAndSpilledPrefixesRetainOrderedFallback()
    {
        var rows = Enumerable.Range(0, 611).Select(i => new Row(i / 71, i % 23 == 0 ? null : i % 29)).ToArray();
        var schema = PairSchema(false, true);
        foreach (var (keys, options) in new (int[], EngineOptions)[]
        {
            ([0, 1, 0], Options),
            ([0], Options with { DirectPairReduction = false }),
            ([0], Options with { ClusteredDistinctCount = false }),
            // The same key and tuple straddle multiple generation buffers.
            ([0], Options with { MaxStateRows = 64, BatchSize = 1 }),
            ([0], Options with { MaxMemoryBytes = 64 * 1024, BatchSize = 1 })
        })
        {
            QueryMetrics? metrics = null;
            Assert.Equal(Expected(rows, keys), Read(Bind(rows, schema, keys, options, m => metrics = m)));
            Assert.Equal(0, metrics!.ClusteredDistinctCountRows);
            Assert.Equal(rows.Length, metrics.TypedDistinctCountRows);
            Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
            AssertClean(metrics, options);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ClusteredCancellationAndEarlyDisposalReleaseStateAndRetainOutput(bool cancel)
    {
        var rows = Enumerable.Range(0, 2101).Select(i => new Row(i / 7, i % 7 == 0 ? null : i % 5)).ToArray();
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(rows, PairSchema(false, true), [0], Options with { BatchSize = 1 }, m => metrics = m)
            .Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        var retained = Values(output);
        Assert.Equal(1, output.Length);
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(retained, Values(output));
        Assert.InRange(metrics!.ClusteredDistinctCountRows, 1, rows.Length);
        Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
        Assert.Equal(metrics.ClusteredDistinctCountRows, metrics.TypedDistinctCountRows);
        AssertClean(metrics, Options);
    }
}
