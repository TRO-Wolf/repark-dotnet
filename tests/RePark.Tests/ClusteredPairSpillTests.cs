using Apache.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed partial class DirectPairReductionTests
{
    private EngineOptions SpillOptions => Options with { MaxStateRows = 64, BatchSize = 13 };

    [Fact]
    public void RepeatedSortsReuseOnlyExactCapacitiesAndNeverReadStalePairs()
    {
        foreach (int limit in new[] { 8192, 4096, 4097, 8192, 4096 })
        {
            foreach (int length in new[] { limit + 777, limit / 2 + 1 })
            {
                var rows = Enumerable.Range(0, length).Select(i =>
                    new Row(i / 3, i % 19 == 0 ? null : (long)limit * length - i % 13)).ToArray();
                var options = Options with { MaxStateRows = limit, BatchSize = 257 };
                QueryMetrics? metrics = null;
                var result = Read(Bind(rows, PairSchema(false, true), [0], options, m => metrics = m));
                Assert.Equal(Expected(rows, [0]), result);
                Assert.Equal(length > limit, metrics!.SpillRuns > 0);
                Assert.Equal(length, metrics.IntegerPairSortRows);
                AssertClean(metrics, options);
            }
        }
    }

    [Fact]
    public async Task ConcurrentSortsKeepTheirOwnPairValuesAndReservations()
    {
        await Task.WhenAll(Enumerable.Range(0, 4).Select(worker => Task.Run(() =>
        {
            var options = Options with { BatchSize = 512, MaxStateRows = 8192, SpillDirectory = null };
            for (int pass = 0; pass < 3; pass++)
            {
                long offset = (worker * 10L + pass) << 32;
                var rows = Enumerable.Range(0, 5000 + worker).Select(i =>
                    new Row(offset + (i * 37) % 103, i % 41 == 0 ? null : offset + i % 7)).ToArray();
                QueryMetrics? metrics = null;
                var result = Read(Bind(rows, PairSchema(true, true), [0], options, m => metrics = m));
                Assert.Equal(Expected(rows, [0]), result);
                Assert.Equal(rows.Length, metrics!.DirectPairReductionRows);
                AssertClean(metrics, options);
            }
        })));
    }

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
    [InlineData(0)]
    [InlineData(1)]
    public void TinyGroupsKeepNullsFirstAndSignedExtremaAcrossLateMerge(int first)
    {
        long?[] values = [long.MaxValue, null, long.MinValue, -1, null, 0, long.MaxValue];
        var rows = Enumerable.Range(0, 95).Append(0).SelectMany(k =>
            values.Select(v => first == 0 ? new Row(k, v) : new Row(v, k))).ToArray();
        var options = SpillOptions;
        QueryMetrics? actual = null;
        var result = Read(Bind(rows, PairSchema(true, true), [first], options, m => actual = m));
        Assert.Equal(Expected(rows, [first]), result);
        Assert.True(actual!.ClusteredPairSortRows > 0);
        Assert.Equal(0, actual.ReplayedPairRows);
        AssertClean(actual, options);
    }

    [Theory]
    [InlineData(0, (long)int.MinValue - 1)]
    [InlineData(1, (long)int.MaxValue + 1)]
    [InlineData(0, long.MaxValue)]
    [InlineData(1, long.MinValue)]
    public void NarrowingChecksEveryBlockAndKeepsWideValuesDistinct(int first, long outside)
    {
        // The outlier appears after a full block of narrow values. Truncation
        // would collapse two distinct values in the same first-key group.
        var rows = Enumerable.Range(0, 2500).SelectMany(i =>
        {
            long value = i == 512 ? outside : i;
            long other = i == 512 ? unchecked((int)outside) : -i;
            return first == 0 ? new[] { new Row(i, value), new Row(i, other) }
                : new[] { new Row(value, i), new Row(other, i) };
        }).ToArray();
        var options = Options with { MaxStateRows = 2048, BatchSize = 701 };
        QueryMetrics? metrics = null;
        var actual = Read(Bind(rows, PairSchema(true, true), [first], options, m => metrics = m));
        Assert.Equal(Expected(rows, [first]), actual);
        Assert.True(metrics!.NarrowedPairSpillRows > 0);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    public void Int32PagesHandleCompleteDataAndLateNullsAcrossBothKeyOrders(int first, bool lateNulls)
    {
        long[] values = [int.MaxValue, 0, int.MinValue, 0, -1];
        var rows = Enumerable.Range(0, 2500).SelectMany(i => values.Select(v =>
        {
            long key = i == 0 ? int.MinValue : i == 2499 ? int.MaxValue : i - 1000;
            long? value = lateNulls && i >= 1800 && v == 0 ? null : v;
            return first == 0 ? new Row(key, value) : new Row(value, key);
        })).ToArray();
        var options = Options with { MaxStateRows = 2048, BatchSize = 701 };
        QueryMetrics? metrics = null;
        var schema = PairSchema(true, true);
        var result = Read(Bind(rows, schema, [first], options, m => metrics = m));
        Assert.Equal(Expected(rows, [first]), result);
        Assert.Equal(rows.Length, metrics!.NarrowedPairSpillRows);
        Assert.Equal(rows.Length, metrics.ReplayedPairRows);
        AssertClean(metrics, options);
        var wide = options with { NarrowPairSpill = false };
        Assert.Equal(result, Read(Bind(rows, schema, [first], wide, m => metrics = m)));
        AssertClean(metrics, wide);
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    public void ReusedSpillPagesPreserveNullsAndHandleLateDisorder(int first, bool lateDecrease)
    {
        // Each input slice has an offset. Neither the spill page nor the
        // generation buffer ends on a seven-row group boundary.
        var rows = ClusteredRows(1733, first);
        if (lateDecrease) rows[^1] = rows[10];
        var schema = PairSchema(true, true);
        var options = Options with { MaxStateRows = 2048, BatchSize = 701 };
        QueryMetrics? actual = null, reference = null;
        var expected = Read(Bind(rows, schema, [first], options with { NarrowPairSpill = false },
            m => reference = m));
        Assert.Equal(Expected(rows, [first]), expected);
        Assert.Equal(expected, Read(Bind(rows, schema, [first], options, m => actual = m)));
        Assert.True(actual!.NarrowedPairSpillRows > options.MaxStateRows);
        Assert.True(actual.SpillBytesWritten < reference!.SpillBytesWritten);
        Assert.Equal(lateDecrease ? 0 : rows.Length, actual.ReplayedPairRows);
        AssertClean(actual, options);
        AssertClean(reference, options);
    }

    [Fact]
    public void QuotaFailureDuringClusteredWriteDoesNotAffectNextReader()
    {
        var options = Options with { BatchSize = 1024, MaxStateRows = 2048 };
        var rows = ClusteredRows(1000);
        var schema = PairSchema(true, true);
        QueryMetrics? metrics = null;
        var tight = options with { MaxSpillBytes = 14 << 10 };
        var error = Assert.Throws<StateLimitException>(() =>
            Read(Bind(rows, schema, [0], tight, m => metrics = m)));
        Assert.Contains("maxSpillBytes", error.Message);
        AssertClean(metrics!, tight);
        Assert.Equal(Expected(rows, [0]), Read(Bind(rows, schema, [0], options, m => metrics = m)));
        AssertClean(metrics!, options);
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
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    public void OrderedSpillCanFinishFromTheChargedRangeBuffer(int first, bool lateMiss)
    {
        var schema = PairSchema(true, true);
        var rows = ClusteredRows(95, first);
        // The trailing group grows past the small-prefix equality path.
        Row wide = first == 0 ? new(100, long.MinValue) : new(long.MinValue, 100);
        rows = [.. rows, .. Enumerable.Repeat(wide, 13)];
        if (lateMiss) rows = [.. rows, rows[0]];
        int[] keys = [first, first];
        var input = RangedInput(schema, rows);
        QueryMetrics? metrics = null, baseline = null;
        var expected = Read(Bind(rows, schema, keys, SpillOptions, m => baseline = m));
        var actual = Read(Bind(input, keys, SpillOptions, m => metrics = m));
        Assert.Equal(Expected(rows, keys), actual);
        Assert.Equal(expected, actual);
        Assert.Equal(rows.Length, metrics!.TypedDistinctCountRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        if (lateMiss)
        {
            Assert.Equal(0, metrics.ReplayedPairRows);
            Assert.Equal(0, metrics.DirectPairReductionRows);
            Assert.True(metrics.SpillRuns > 1);
        }
        else
        {
            Assert.Equal(1, metrics.SpillRuns);
            Assert.InRange(metrics.DirectPairReductionRows, 13, SpillOptions.MaxStateRows);
            Assert.Equal(rows.Length, metrics.ReplayedPairRows + metrics.DirectPairReductionRows);
            Assert.True(metrics.SpillBytesWritten < baseline!.SpillBytesWritten);
        }
        AssertClean(metrics, SpillOptions);
        AssertClean(baseline!, SpillOptions);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RangeTailRetainsOutputAndCleansUpWhenStopped(bool cancel)
    {
        var rows = ClusteredRows(29);
        var input = RangedInput(PairSchema(true, true), rows);
        var options = SpillOptions with { BatchSize = 1 };
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var reader = Bind(input, [0], options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        for (int i = 1; i < 28; i++)
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
        }
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.Equal(["NULL|4|4"], Values(retained));
        Assert.True(metrics!.ReplayedPairRows > 0);
        Assert.True(metrics.DirectPairReductionRows > 0);
        AssertClean(metrics, options);
    }

    [Fact]
    public void RangeTailReleasesTheBufferBeforeReplayUnderMemoryPressure()
    {
        var rows = ClusteredRows(800);
        var schema = PairSchema(true, true);
        var input = RangedInput(schema, rows);
        // The 4,096-pair array fits the sorter, but is too large to hold
        // alongside the reader under the tighter budget.
        var tight = Options with { MaxMemoryBytes = 1536 << 10, BatchSize = 128 };
        QueryMetrics? small = null, roomy = null;
        var expected = Read(Bind(input, [0], tight, m => small = m));
        Assert.Equal(expected, Read(Bind(input, [0], tight with { MaxMemoryBytes = Options.MaxMemoryBytes },
            m => roomy = m)));
        Assert.Equal(rows.Length, small!.ReplayedPairRows);
        Assert.Equal(0, small.DirectPairReductionRows);
        Assert.True(roomy!.DirectPairReductionRows > 0);
        Assert.True(roomy.SpillBytesWritten < small.SpillBytesWritten);
        AssertClean(small, tight);
        AssertClean(roomy, Options);
    }

    private static Relation RangedInput(Schema schema, Row[] rows)
    {
        var range = new Relation(schema, ReadPages);
        return new Relation(schema, ReadPages) { KeyRanges = (_, _) => [range] };

        IEnumerable<RecordBatch> ReadPages(CancellationToken ct)
        {
            foreach (var chunk in rows.Chunk(17))
            {
                ct.ThrowIfCancellationRequested();
                yield return new RecordBatch(schema, [Column(chunk.Select(r => r.First), true, 0),
                    Column(chunk.Select(r => r.Second), true, 0)], chunk.Length);
            }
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
    public void ReplayKeepsPartialPagesIsolatedWhileAnotherRunFinishes(bool narrow)
    {
        var rows = ClusteredRows(1717);
        var schema = PairSchema(true, true);
        var options = Options with { MaxStateRows = 2048, BatchSize = 127, NarrowPairSpill = narrow };
        QueryMetrics? outer = null, inner = null;
        using var reader = Bind(rows, schema, [0], options, m => outer = m).Read(default).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;

        // The outer cursor is suspended mid-page. Reuse the same size
        // classes with different values, offsets and a shorter last page.
        var other = ClusteredRows(1589, 1);
        Assert.Equal(Expected(other, [1]), Read(Bind(other, schema, [1], options, m => inner = m)));
        var rest = new List<string>();
        while (reader.MoveNext())
        {
            using var batch = reader.Current;
            rest.AddRange(Values(batch));
        }
        reader.Dispose();
        Assert.Equal(Expected(rows, [0]), Values(first).Concat(rest));
        Assert.Equal(rows.Length, outer!.ReplayedPairRows);
        Assert.Equal(other.Length, inner!.ReplayedPairRows);
        Assert.Equal(narrow ? rows.Length : 0, outer.NarrowedPairSpillRows);
        AssertClean(outer, options);
        AssertClean(inner, options);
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
