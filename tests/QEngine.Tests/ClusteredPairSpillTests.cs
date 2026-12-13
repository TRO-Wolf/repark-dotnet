using Apache.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed partial class DirectPairReductionTests
{
    private EngineOptions SpillOptions => Options with { MaxStateRows = 64, BatchSize = 13 };

    private static Row[] ClusteredRows(int keys, int first = 0)
    {
        // Neither the 17-row input batches nor the 64-row sort buffer
        // align with these groups. Duplicates straddle both boundaries.
        long?[] values = [null, 5, -3, null, -3, 0, 5];
        return Enumerable.Range(0, keys).SelectMany(i =>
        {
            long? key = i == 0 ? null : i - 15;
            return values.Select(value => first == 0 ? new Row(key, value) : new Row(value, key));
        }).ToArray();
    }

    [Theory]
    [InlineData(false, false, 0)]
    [InlineData(false, true, 1)]
    [InlineData(true, false, 1)]
    [InlineData(true, true, 0)]
    public void ReplaysCompleteGroupsAcrossManyRuns(bool wideFirst, bool wideSecond, int first)
    {
        var rows = ClusteredRows(191, first);
        var schema = PairSchema(wideFirst, wideSecond);
        foreach (int[] keys in new int[][] { [first], [first, first], [first, 1 - first] })
        {
            QueryMetrics? actual = null, baseline = null;
            var options = SpillOptions with { BatchSize = 1 };
            var expected = Read(Bind(rows, schema, keys, options with { ClusteredDistinctCount = false }, m => baseline = m));
            var result = Read(Bind(rows, schema, keys, options, m => actual = m));
            Assert.Equal(Expected(rows, keys), result);
            Assert.Equal(expected, result);
            Assert.Equal(0, baseline!.ReplayedPairRows);
            Assert.True(baseline.SpillRuns > 8);
            Assert.Equal(1, actual!.SpillRuns);
            Assert.Equal(rows.Length, actual.ReplayedPairRows);
            Assert.Equal(rows.Length, actual.ClusteredPairSortRows);
            Assert.Equal(rows.Length, actual.TypedDistinctCountRows);
            Assert.Equal(rows.Distinct().LongCount(), actual.DistinctCountUniqueRows);
            Assert.Equal(0, actual.DirectPairReductionRows);
            Assert.Equal(wideFirst || wideSecond ? rows.Length : 0, actual.NarrowedPairSpillRows);
            AssertClean(actual, options);
            AssertClean(baseline, options);
        }
    }

    [Theory]
    [InlineData("null")]
    [InlineData("revisit")]
    [InlineData("width")]
    [InlineData("large")]
    [InlineData("many")]
    public void ClosedPrefixMergesWithDisorderedOrIncompatibleTail(string shape)
    {
        var rows = ClusteredRows(89).ToList();
        switch (shape)
        {
            case "null": rows.Add(new(null, 5)); break;
            case "revisit": rows.Add(new(-9, 71)); break;
            case "width": rows.Add(new(long.MaxValue, long.MinValue)); break;
            case "large": rows.AddRange(Enumerable.Range(0, 600).Select(i => new Row(100, i % 17))); break;
            case "many": rows.AddRange(ClusteredRows(800).Reverse()); break;
        }
        QueryMetrics? metrics = null;
        var input = rows.ToArray();
        var actual = Read(Bind(input, PairSchema(true, true), [0], SpillOptions, m => metrics = m));
        Assert.Equal(Expected(input, [0]), actual);
        Assert.Equal(0, metrics!.ReplayedPairRows);
        Assert.True(metrics.SpillRuns >= 2);
        Assert.Equal(input.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        AssertClean(metrics, SpillOptions);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ClosingOneRunReleasesDiskAndPreservesReturnedArrowBatch(bool cancel)
    {
        QueryMetrics? metrics = null;
        using var stop = new CancellationTokenSource();
        var rows = ClusteredRows(190);
        using var reader = Bind(rows, PairSchema(true, true), [0], SpillOptions, m => metrics = m)
            .Read(stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        if (cancel)
        {
            stop.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.Equal("NULL|4|4", Values(first)[0]);
        Assert.InRange(metrics!.ReplayedPairRows, 1, rows.Length - 1);
        AssertClean(metrics, SpillOptions);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MemoryPressureOrInputFailureAfterOpeningPrefixCleansUp(bool fail)
    {
        var rows = ClusteredRows(50);
        var schema = PairSchema(true, true);
        var options = SpillOptions;
        QueryMetrics? metrics = null;
        var relation = Bind(new Relation(schema, Input), [0], options, m => metrics = m);
        if (fail)
        {
            using var reader = relation.Read(default).GetEnumerator();
            var error = Assert.Throws<InvalidDataException>(() => reader.MoveNext());
            Assert.Equal("late input failure", error.Message);
        }
        else
        {
            Assert.Equal(Expected(rows, [0]), Read(relation));
            Assert.True(metrics!.SpillRuns > 1);
        }
        Assert.Equal(0, metrics!.ReplayedPairRows);
        AssertClean(metrics, options);

        IEnumerable<RecordBatch> Input(CancellationToken ct)
        {
            using var pressure = QueryResources.Current.MemoryAccount("pair input");
            yield return Page(rows.Take(100));
            // The stream must be open, and no output may have escaped yet.
            Assert.Single(Directory.EnumerateFiles(Spill, "*.arrows", SearchOption.AllDirectories));
            if (fail) throw new InvalidDataException("late input failure");
            pressure.Reserve(QueryResources.Current.AvailableMemoryBytes - (512 << 10));
            ct.ThrowIfCancellationRequested();
            yield return Page(rows.Skip(100));
        }

        RecordBatch Page(IEnumerable<Row> values)
        {
            var chunk = values.ToArray();
            return new RecordBatch(schema, [Column(chunk.Select(row => row.First), true, 0),
                Column(chunk.Select(row => row.Second), true, 0)], chunk.Length);
        }
    }
}
