using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class PartialAggregationTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-partial-aggregate-");
    private string Input => Path.Combine(root.FullName, "input.arrows");
    private string Spill => Path.Combine(root.FullName, "spill");
    private const string Query = "SELECT k,sum(amount) AS s,count(*) AS n,count(amount) AS present,count(tag) AS tags FROM t GROUP BY k";
    private readonly record struct Row(long? Key, Int128? Amount, int? Tag, long Number = 0, double Floating = 0);
    private readonly record struct Result(long? Key, Int128? Sum, long Count, long Present, long Tags);

    private EngineOptions Options => new(BatchSize: 31, MaxStateRows: 32, MaxMemoryBytes: 128 * 1024,
        SpillDirectory: Spill, MaxSpillBytes: 32 * 1024 * 1024);

    [Theory]
    [InlineData(false, 17)]
    [InlineData(false, 127)]
    [InlineData(true, 17)]
    [InlineData(true, 127)]
    public void ShortRunsReduceSpillAndPreserveNullsCountsOrderAndOriginalAdaptiveRows(bool adaptive, int batchSize)
    {
        var rows = Enumerable.Range(0, 600).SelectMany(run => Enumerable.Range(0, 3 + run % 5)
            .Select(i => new Row(run % 37 == 0 ? null : run % 149, i % 5 == 0 ? null : (Int128)(run - 300) * 11,
                i % 3 == 0 ? null : i))).Concat(Enumerable.Repeat(new Row(999, null, null), 11)).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 43);
        var options = Options with { BatchSize = batchSize, AdaptiveAggregation = adaptive };
        QueryMetrics? baseline = null, partial = null;
        var expectedOrder = Read(Bind(Query, options with { PartialAggregation = false }, m => baseline = m));
        var actual = Read(Bind(Query, options, m => partial = m));
        Assert.Equal(expectedOrder, actual);
        var expected = rows.GroupBy(r => r.Key).Select(group => new Result(group.Key,
            group.Any(r => r.Amount.HasValue) ? group.Aggregate((Int128)0, (s, r) => s + (r.Amount ?? 0)) : null,
            group.LongCount(), group.LongCount(r => r.Amount.HasValue), group.LongCount(r => r.Tag.HasValue)));
        Assert.Equal(expected.OrderBy(r => r.Key), actual.OrderBy(r => r.Key));
        Assert.Equal(adaptive ? partial!.AggregateOverflowRows : rows.Length, partial!.PartialAggregationInputRows);
        Assert.InRange(partial.PartialAggregationOutputRows, 1, partial.PartialAggregationInputRows / 2);
        Assert.Equal(baseline!.AggregateResidentGroups, partial.AggregateResidentGroups);
        Assert.Equal(baseline.AggregateResidentRows, partial.AggregateResidentRows);
        Assert.Equal(baseline.AggregateOverflowRows, partial.AggregateOverflowRows);
        if (adaptive) Assert.Equal(rows.Length, partial.AggregateResidentRows + partial.AggregateOverflowRows);
        Assert.True(partial.SpillBytesWritten < baseline.SpillBytesWritten);
        Assert.True(partial.SpillRuns > 0);
        AssertClean(partial);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void OverflowHeavyWindowsReturnToParallelRoutingWithoutLosingResidentSums(
        bool narrow, bool countFirst)
    {
        const int size = 4096;
        Int128 large = Int128.Parse("90000000000000000000000000000000000000");
        // Fill the shards, send mostly misses, then switch to resident hits.
        // The same accumulator widens on a direct update and narrows again.
        var rows = Enumerable.Range(0, size).Select(i => new Row(i, i == 0 ? large : i, null))
            // Both multiples of this stride collide with zero in the resident
            // filter. Neither is a resident key, so both must still spill.
            .Concat(Enumerable.Range(0, size).Select(i => new Row(
                i switch { 0 => 0, 1 => 131072, 2 => 262144, _ => size + i }, i == 0 ? large : -i, null)))
            .Concat(Enumerable.Range(0, size).Select(i => new Row(i % 32, i == 0 ? -large : 0, null)))
            .Concat(Enumerable.Range(0, size).Select(i => new Row(i == 1 ? null : i % 32,
                i == 0 ? -large : i == 2 ? null : 0, null))).ToArray();
        Write(rows, new Decimal128Type(38, 2), split: size, narrowKeys: narrow);
        string sql = countFirst ? "SELECT k,count(amount) AS n,sum(amount) AS s FROM t GROUP BY k"
            : "SELECT k,sum(amount) AS s,count(amount) AS n FROM t GROUP BY k";
        var options = Options with { BatchSize = size, MaxStateRows = 4096, MaxMemoryBytes = 16 << 20,
            ExecutionParallelism = 4, AdaptiveAggregation = true };
        List<(long? Key, Int128? Sum, long Count)> Run(bool fuse, out QueryMetrics receipt)
        {
            QueryMetrics? metrics = null;
            var result = new List<(long?, Int128?, long)>();
            foreach (var batch in Bind(sql, options with { FuseMultiAggregate = fuse }, m => metrics = m).Read(default))
            {
                using (batch)
                {
                    var keys = batch.Column(0);
                    var sums = (Decimal128Array)batch.Column(countFirst ? 2 : 1);
                    var counts = (Int64Array)batch.Column(countFirst ? 1 : 2);
                    for (int row = 0; row < batch.Length; row++)
                        result.Add((keys is Int32Array ints ? ints.GetValue(row) : ((Int64Array)keys).GetValue(row),
                            sums.IsNull(row) ? null : BinaryPrimitives.ReadInt128LittleEndian(sums.GetBytes(row)),
                            counts.GetValue(row)!.Value));
                }
            }
            AssertClean(metrics);
            receipt = metrics!;
            return result;
        }

        var actual = Run(true, out var direct);
        Assert.Equal(Run(false, out var ordinary), actual);
        Assert.Contains((0L, (Int128)0, 258L), actual);
        Assert.Contains((131072L, (Int128)(-1), 1L), actual);
        Assert.Contains((262144L, (Int128)(-2), 1L), actual);
        Assert.Equal(2 * size, direct.ParallelAggregateRows);
        Assert.Equal(4 * size, ordinary.ParallelAggregateRows);
        Assert.Equal(ordinary.AggregateOverflowRows, direct.AggregateOverflowRows);
        Assert.True(direct.SpillRuns > 0);
        // Disabling fusion also selects a different ordered spill encoding.
        Assert.True(ordinary.SpillRuns > 0);
    }

    [Fact]
    public void FrozenIntegerGroupsHandleDisjointPagesAndLateResidentHits()
    {
        // Two resident slots. A full page can miss on both sides of the
        // resident range, followed by an interior miss and a late boundary hit.
        long?[] keys = [-9, 9, 10, 11, long.MinValue, 42, long.MaxValue, -10, 0, -9, null, 9];
        var rows = keys.Select((k, i) => new Row(k, i, i)).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 4);
        QueryMetrics? metrics = null;
        var result = Read(Bind(Query, Options with { AdaptiveAggregation = true }, m => metrics = m));
        Assert.Equal(2, metrics!.AggregateResidentGroups);
        Assert.Equal(4, metrics.AggregateResidentRows);
        Assert.Equal(8, metrics.AggregateOverflowRows);
        Assert.Equal(10, result.Count);
        Assert.Contains(new Result(-9, 9, 2, 2, 2), result);
        Assert.Contains(new Result(9, 12, 2, 2, 2), result);
        Assert.Contains(new Result(null, 10, 1, 1, 1), result);
        AssertClean(metrics);
    }

    [Fact]
    public void LongRunsSplitIntoBoundedExactPartialsAcrossInputBatches()
    {
        Int128 wide = Int128.Parse("9999999999999999999999999999");
        var rows = Enumerable.Repeat(new Row(1, wide, 1), 70003)
            .Concat(Enumerable.Repeat(new Row(2, null, null), 9))
            .Concat(Enumerable.Repeat(new Row(1, -wide, 1), 70003))
            .Append(new Row(1, 7, 1)).ToArray();
        Write(rows, new Decimal128Type(28, 2), split: 70001);
        QueryMetrics? metrics = null;
        var result = Read(Bind(Query, Options with { AdaptiveAggregation = false }, m => metrics = m));
        Assert.Equal([new Result(1, 7, 140007, 140007, 140007), new Result(2, null, 9, 0, 0)], result);
        Assert.Equal(rows.Length, metrics!.PartialAggregationInputRows);
        Assert.Equal(5, metrics.PartialAggregationOutputRows);
        AssertClean(metrics);
    }

    [Fact]
    public void SingletonKeysAndUnsupportedArithmeticKeepTheOriginalPath()
    {
        Write(Enumerable.Range(0, 60).Select(i => new Row(i, i, i, i, i)).ToArray(), new Decimal128Type(15, 2));
        QueryMetrics? metrics = null;
        Read(Bind(Query, Options, m => metrics = m));
        Assert.Equal(0, metrics!.PartialAggregationInputRows);

        Write([new(1, 7, null, long.MaxValue, 1e16), new(1, null, 2, 1, 1), new(1, -2, 3, -long.MaxValue, -1e16)],
            new Decimal128Type(15, 2));
        foreach (string sql in new[] { "SELECT k,avg(amount) AS a FROM t GROUP BY k",
            "SELECT k,sum(floating) AS a FROM t GROUP BY k", "SELECT k,min(tag) AS a FROM t GROUP BY k",
            "SELECT k,tag,sum(amount) AS a FROM t GROUP BY k,tag" })
        {
            Consume(Bind(sql, Options with { AdaptiveAggregation = false }, m => metrics = m));
            Assert.Equal(0, metrics!.PartialAggregationInputRows);
            AssertClean(metrics);
        }
        Assert.Throws<OverflowException>(() => Consume(Bind("SELECT k,sum(number) AS a FROM t GROUP BY k",
            Options with { AdaptiveAggregation = false }, m => metrics = m)));
        Assert.Equal(0, metrics!.PartialAggregationInputRows);
        AssertClean(metrics);

        Int128 wide = Int128.Parse("90000000000000000000000000000000000000");
        Write([new(1, wide, null), new(1, wide, null), new(1, -wide, null)], new Decimal128Type(38, 2));
        var result = Read(Bind(Query, Options with { AdaptiveAggregation = false }, m => metrics = m));
        Assert.Equal(wide, Assert.Single(result).Sum);
        Assert.Equal(0, metrics!.PartialAggregationInputRows);
        Write([new(1, wide, null), new(1, wide, null)], new Decimal128Type(38, 2));
        Assert.Throws<OverflowException>(() => Read(Bind(Query, Options with { AdaptiveAggregation = false }, m => metrics = m)));
        AssertClean(metrics);
    }

    [Fact]
    public void CountOnlyPartialsRemainNonNullableAndRepeatedMetricsNeedEnoughReduction()
    {
        var rows = Enumerable.Range(0, 120).SelectMany(k => Enumerable.Range(0, 4)
            .Select(i => new Row(k % 13, i, i == 0 ? null : i))).ToArray();
        Write(rows, new Decimal128Type(15, 2));
        QueryMetrics? metrics = null;
        var relation = Bind("SELECT k,count(*) AS n,count(tag) AS present FROM t GROUP BY k",
            Options with { AdaptiveAggregation = false }, m => metrics = m);
        Assert.False(relation.Schema[1].IsNullable);
        Assert.False(relation.Schema[2].IsNullable);
        var counts = new Dictionary<long, (long Count, long Present)>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    counts.Add(((Int64Array)batch.Column(0)).GetValue(row)!.Value,
                        (((Int64Array)batch.Column(1)).GetValue(row)!.Value,
                            ((Int64Array)batch.Column(2)).GetValue(row)!.Value));
        foreach (var group in rows.GroupBy(r => r.Key))
            Assert.Equal((group.LongCount(), group.LongCount(r => r.Tag.HasValue)), counts[group.Key!.Value]);
        Assert.True(metrics!.PartialAggregationOutputRows < metrics.PartialAggregationInputRows);
        AssertClean(metrics);

        Write(Enumerable.Range(0, 120).SelectMany(k => Enumerable.Repeat(new Row(k, k, k), 2)).ToArray(),
            new Decimal128Type(15, 2));
        string repeated = "SELECT k," + string.Join(',', Enumerable.Range(0, 12).Select(i => $"count(tag) AS c{i}")) +
            " FROM t GROUP BY k";
        Consume(Bind(repeated, Options with { AdaptiveAggregation = false }, m => metrics = m));
        Assert.Equal(0, metrics!.PartialAggregationInputRows);
        AssertClean(metrics);

        Consume(Bind(Query, Options with { SpillDirectory = null, MaxStateRows = 128 }, m => metrics = m));
        Assert.Equal(0, metrics!.PartialAggregationInputRows);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CancellationAndEarlyDisposalReleasePartialAndSpillResources(bool cancel)
    {
        Write(Enumerable.Range(0, 400).SelectMany(k => Enumerable.Repeat(new Row(k, k, k), 4)).ToArray(),
            new Decimal128Type(15, 2));
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var reader = Bind(Query, Options with { AdaptiveAggregation = false }, m => metrics = m)
            .Read(cancellation.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var batch = reader.Current;
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.Equal(0L, ((Int64Array)batch.Column(0)).GetValue(0));
        Assert.True(metrics!.PartialAggregationInputRows > metrics.PartialAggregationOutputRows);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(false, 1, false)]
    [InlineData(true, 1, false)]
    [InlineData(false, 3, true)]
    [InlineData(true, 4, false)]
    public void SampledSumCountMatchesUnfusedWithLateNullsWideTotalsAndOverflow(bool countFirst, int workers,
        bool narrowKeys)
    {
        long minimum = narrowKeys ? int.MinValue : long.MinValue;
        Int128 wide = Int128.Parse("90000000000000000000000000000000000000");
        var rows = Enumerable.Range(0, 4096).Select(i =>
            new Row(i % 1024, i % 1024 == 0 ? i < 2048 ? wide : -wide : i, null))
            // A full nullable batch switches back to ordinary routing. Key 1
            // must update the same shard before, during and after that switch.
            .Concat(Enumerable.Range(0, 4096).Select(i => new Row(1 + i % 1023, i == 0 ? null : 1, null)))
            .Concat(Enumerable.Range(10000, 8192).Select(i => new Row(i == 10001 ? 1 : i, i, null)))
            .Concat([new Row(0, null, null), new Row(null, 1, null), new Row(minimum, null, null),
                new Row(10000, -1, null)]).ToArray();
        Write(rows, new Decimal128Type(38, 2), split: 4096, narrowKeys: narrowKeys);
        string sql = countFirst ? "SELECT k,count(amount) AS n,sum(amount) AS s FROM t GROUP BY k"
            : "SELECT k,sum(amount) AS s,count(amount) AS n FROM t GROUP BY k";
        var options = Options with
        {
            BatchSize = 4096, MaxStateRows = 4096, MaxMemoryBytes = 16 << 20,
            ExecutionParallelism = workers, AdaptiveAggregation = true
        };
        List<(long? Key, Int128? Sum, long Count)> Run(bool fuse)
        {
            QueryMetrics? metrics = null;
            var results = new List<(long?, Int128?, long)>();
            var relation = Bind(sql, options with { FuseMultiAggregate = fuse }, m => metrics = m);
            foreach (var batch in relation.Read(default))
            {
                using (batch)
                {
                    var keys = batch.Column(0);
                    var sums = (Decimal128Array)batch.Column(countFirst ? 2 : 1);
                    var counts = (Int64Array)batch.Column(countFirst ? 1 : 2);
                    for (int i = 0; i < batch.Length; i++)
                        results.Add((keys is Int32Array ints ? ints.GetValue(i) : ((Int64Array)keys).GetValue(i),
                            sums.IsNull(i) ? null : BinaryPrimitives.ReadInt128LittleEndian(sums.GetBytes(i)),
                            counts.GetValue(i)!.Value));
                }
            }
            Assert.Equal(workers == 1 ? 0 : fuse ? 4096 : 16384, metrics!.ParallelAggregateRows);
            Assert.True(metrics.AggregateResidentGroups >= 1024);
            Assert.True(metrics.AggregateOverflowRows > 0 && metrics.SpillRuns > 0);
            AssertClean(metrics);
            return results;
        }
        var actual = Run(true);
        Assert.Equal(Run(false), actual);
        Assert.Contains((0L, (Int128)0, 4L), actual);
        Assert.Contains((10000L, (Int128)9999, 2L), actual);
        Assert.Contains((minimum, null, 0L), actual);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void CancellationAfterSampledAdmissionReleasesShardsAndSpill(int workers)
    {
        var rows = Enumerable.Range(0, 4096).Select(i => new Row(i % 1024, i, i))
            .Concat(Enumerable.Range(10000, 9000).Select(i => new Row(i, i, i))).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 4096);
        var options = Options with
        {
            BatchSize = 4096, MaxStateRows = 4096, MaxMemoryBytes = 16 << 20,
            ExecutionParallelism = workers, AdaptiveAggregation = true
        };
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var reader = Bind(Query, options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var batch = reader.Current;
        Assert.True(batch.Length > 0);
        var key = ((Int64Array)batch.Column(0)).GetValue(0);
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        reader.Dispose();
        Assert.Equal(key, ((Int64Array)batch.Column(0)).GetValue(0));
        Assert.InRange(metrics!.AggregateResidentGroups, 1024, 3072);
        Assert.True(metrics.AggregateOverflowRows > 0 && metrics.SpillRuns > 0);
        AssertClean(metrics);
    }

    [Fact]
    public void SpillAndMemoryQuotaFailuresReleasePartialState()
    {
        Write(Enumerable.Range(0, 400).SelectMany(k => Enumerable.Repeat(new Row(k, k, k), 4)).ToArray(),
            new Decimal128Type(15, 2));
        QueryMetrics? metrics = null;
        foreach (var options in new[] { Options with { MaxSpillBytes = 1 }, Options with { MaxMemoryBytes = 128 } })
        {
            Assert.Throws<StateLimitException>(() => Read(Bind(Query, options with { AdaptiveAggregation = false }, m => metrics = m)));
            AssertClean(metrics);
        }
    }

    [Theory]
    [InlineData(65535)]
    [InlineData(65536)]
    [InlineData(65537)]
    public void PartialRowLimitPreservesNullKeysWideSumsAndEmptyStates(int length)
    {
        Int128 value = Int128.Parse("9999999999999999999999999999");
        var rows = Enumerable.Repeat(new Row(null, value, null), length)
            .Concat(Enumerable.Repeat(new Row(long.MinValue, null, 42), 7))
            .Concat(Enumerable.Repeat(new Row(long.MaxValue, -value, 3), 8)).ToArray();
        Write(rows, new Decimal128Type(28, 2), split: 983);
        QueryMetrics? metrics = null;
        var result = Read(Bind(Query, OrderedOptions, m => metrics = m));
        Assert.Equal(new Result(null, value * length, length, length, 0), result[0]);
        Assert.Equal(new Result(long.MinValue, null, 7, 0, 7), result[1]);
        Assert.Equal(new Result(long.MaxValue, -value * 8, 8, 8, 8), result[2]);
        Assert.Equal(3, result.Count);
        Assert.Equal(rows.Length, metrics!.PartialAggregationInputRows);
        Assert.Equal(length > 65536 ? 4 : 3, metrics.PartialAggregationOutputRows);
        Assert.Equal(length > 65536 ? 0 : 3, metrics.FinalPartialRows);
        AssertClean(metrics);
    }

    private EngineOptions OrderedOptions => Options with
    {
        BatchSize = 1024, MaxStateRows = 1024, MaxMemoryBytes = 16 << 20, AdaptiveAggregation = false
    };

    [Theory]
    [InlineData(600, false)]
    [InlineData(3000, false)]
    [InlineData(3000, true)]
    public void VerifiedPartialOrderMatchesStableSortIncludingLateRevisits(int groups, bool disorder)
    {
        IEnumerable<int> keys = Enumerable.Range(0, groups);
        if (disorder) keys = keys.Concat(Enumerable.Range(0, groups).Reverse()).Append(0);
        var rows = keys.SelectMany(k => Enumerable.Range(0, 5).Select(i =>
            new Row(k == 0 ? null : k, k == 1 || i == 2 ? null : (Int128)(k - 200) * i,
                i % 2 == 0 ? null : i))).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 719);
        QueryMetrics? baseline = null, actual = null;
        var expected = Read(Bind(Query, OrderedOptions with { PartialAggregation = false }, m => baseline = m));
        var result = Read(Bind(Query, OrderedOptions, m => actual = m));
        Assert.Equal(expected, result);
        Assert.Equal(groups, result.Count);
        Assert.Equal(0, baseline!.OrderedPartialRows);
        Assert.Equal(disorder ? 1 : 0, actual!.PartialOrderFallbacks);
        Assert.Equal(disorder ? 0 : groups, actual.FinalPartialRows);
        Assert.InRange(actual.OrderedPartialRows, disorder ? 1025 : groups, groups);
        if (!disorder) Assert.Equal(groups > 1024 ? 1 : 0, actual.SpillRuns);
        Assert.True(actual.SpillBytesWritten < baseline.SpillBytesWritten);
        AssertClean(baseline);
        AssertClean(actual);
    }

    [Theory]
    [InlineData(600, false)]
    [InlineData(3000, true)]
    public void CancellingVerifiedOutputReleasesPagesAndPreservesReturnedBatch(int groups, bool spill)
    {
        Write(Enumerable.Range(0, groups).SelectMany(k => Enumerable.Repeat(new Row(k, 11, k), 5)).ToArray(),
            new Decimal128Type(15, 2));
        QueryMetrics? metrics = null;
        using var ct = new CancellationTokenSource();
        using var reader = Bind(Query, OrderedOptions, m => metrics = m).Read(ct.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        ct.Cancel();
        Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        reader.Dispose();
        Assert.Equal(groups, metrics!.FinalPartialRows);
        Assert.Equal(spill, metrics.SpillRuns > 0);
        AssertClean(metrics);
        Assert.Equal(0L, ((Int64Array)first.Column(0)).GetValue(0));
        Assert.Equal(5L, ((Int64Array)first.Column(2)).GetValue(0));
        Assert.Equal((Int128)55, BinaryPrimitives.ReadInt128LittleEndian(((Decimal128Array)first.Column(1)).GetBytes(0)));
    }

    [Theory]
    [InlineData(600, false)]
    [InlineData(3000, true)]
    public void FinalDecimalPagesRetainScaleAndPrecisionAfterReaderDisposal(int groups, bool spill)
    {
        var rows = Enumerable.Range(0, groups).SelectMany(k =>
            Enumerable.Repeat(new Row(k, k == 300 ? null : -17, k), 6)).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 719);
        QueryMetrics? metrics = null;
        var output = Bind(Query, OrderedOptions, m => metrics = m).Read(default).ToArray();
        try
        {
            Assert.Equal(groups, metrics!.FinalPartialRows);
            Assert.Equal(spill, metrics.SpillRuns > 0);
            AssertClean(metrics);
            int index = 0;
            foreach (var batch in output)
            {
                var values = (Decimal128Array)batch.Column(1);
                var type = (Decimal128Type)values.Data.DataType;
                Assert.Equal(25, type.Precision);
                Assert.Equal(2, type.Scale);
                for (int i = 0; i < batch.Length; i++, index++)
                {
                    Assert.Equal(index == 300, values.IsNull(i));
                    if (index != 300)
                        Assert.Equal((Int128)(-102), BinaryPrimitives.ReadInt128LittleEndian(values.GetBytes(i)));
                }
            }
            Assert.Equal(groups, index);
        }
        finally
        {
            foreach (var batch in output) batch.Dispose();
        }
    }

    [Fact]
    public void DirectFinalizationChecksDeclaredPrecisionAfterSpill()
    {
        // Deliberately malformed IPC. The raw coefficient fits the wide
        // intermediate but exceeds the SUM output's declared precision.
        var rows = Enumerable.Range(0, 1100).SelectMany(k =>
            Enumerable.Repeat(new Row(k, k == 1099 ? (Int128.One << 90) : 1, k), 5)).ToArray();
        Write(rows, new Decimal128Type(15, 2));
        foreach (bool partial in new[] { false, true })
        {
            QueryMetrics? metrics = null;
            var options = OrderedOptions with { PartialAggregation = partial };
            Assert.Throws<OverflowException>(() => Consume(Bind(Query, options, m => metrics = m)));
            Assert.Equal(partial ? 1100 : 0, metrics!.FinalPartialRows);
            AssertClean(metrics);
        }
    }

    [Fact]
    public void RepeatedKeySpanningDiskPagesStillMergesWideDecimalPartials()
    {
        Int128 unit = Int128.One << 92;
        var rows = Enumerable.Range(0, 1279).SelectMany(k => Enumerable.Repeat(new Row(k, -unit, 1), 5))
            .Concat(Enumerable.Repeat(new Row(1279, unit, 1), 65539)).ToArray();
        Write(rows, new Decimal128Type(28, 4), split: 829);
        QueryMetrics? metrics = null;
        var result = Read(Bind(Query, OrderedOptions, m => metrics = m));
        Assert.Equal(1280, result.Count);
        Assert.Equal(unit * 65539, result[^1].Sum);
        Assert.Equal(1281, metrics!.OrderedPartialRows);
        Assert.Equal(0, metrics.FinalPartialRows);
        Assert.Equal(1, metrics.SpillRuns);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void LargerDecimalSumPagesMatchSmallPagesAcrossSlicesAndSpill(bool narrow, bool disorder)
    {
        const string sql = "SELECT k,sum(amount) AS s FROM t GROUP BY k";
        const int groups = 8500;
        var options = OrderedOptions with { MaxStateRows = 8192 };
        long first = narrow ? int.MinValue : long.MinValue;
        long last = narrow ? int.MaxValue : long.MaxValue;
        Int128 wide = Int128.Parse("999999999999999999999999999");
        var rows = Enumerable.Repeat(new Row(null, 11, null), 5)
            .Concat(Enumerable.Repeat(new Row(first, null, null), 5))
            .Concat(Enumerable.Range(0, groups).SelectMany(key => Enumerable.Range(0, 5)
                .Select(i => new Row(key, i == 2 ? null : wide * (i - 3), null))))
            .Concat(Enumerable.Repeat(new Row(last, wide, null), disorder ? 65539 : 7));
        if (disorder) rows = rows.Append(new Row(null, -3, null)).Append(new Row(last, -wide, null));
        // The source pages exceed the logical batch size, so later logical
        // slices have nonzero key, value and validity offsets.
        Write(rows.ToArray(), new Decimal128Type(28, 4), split: 1379, narrowKeys: narrow);
        QueryMetrics? small = null, large = null;
        var reference = Bind(sql, options with { BatchDecimalExpressions = false }, m => small = m);
        var candidate = Bind(sql, options, m => large = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        var result = ReadSums(candidate);
        Assert.Equal(ReadSums(reference), result);
        Assert.Equal(groups + 3, result.Count);
        Assert.Equal(((long?)null, (Int128?)(disorder ? 52 : 55)), result[0]);
        Assert.Equal(((long?)first, (Int128?)null), result[1]);
        Assert.Equal(((long?)last, (Int128?)(wide * (disorder ? 65538 : 7))), result[^1]);
        Assert.Equal(small!.PartialAggregationInputRows, large!.PartialAggregationInputRows);
        Assert.Equal(groups + (disorder ? 6 : 3), large.PartialAggregationOutputRows);
        Assert.Equal(disorder ? 1 : 0, large.PartialOrderFallbacks);
        Assert.Equal(disorder ? 0 : groups + 3, large.FinalPartialRows);
        Assert.True(large.SpillRuns > 0);
        if (!disorder) Assert.True(large.SpillBytesWritten < small.SpillBytesWritten);
        AssertClean(small);
        AssertClean(large);

        List<(long? Key, Int128? Sum)> ReadSums(Relation relation)
        {
            var output = new List<(long?, Int128?)>();
            foreach (var batch in relation.Read(default))
                using (batch)
                {
                    var keys = batch.Column(0);
                    var sums = (Decimal128Array)batch.Column(1);
                    for (int i = 0; i < batch.Length; i++)
                        output.Add((keys is Int32Array ints ? ints.GetValue(i) : ((Int64Array)keys).GetValue(i),
                            sums.IsNull(i) ? null : BinaryPrimitives.ReadInt128LittleEndian(sums.GetBytes(i))));
                }
            return output;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SingleDecimalRunCarriesAcrossCompleteAndNullablePages(bool narrow)
    {
        const string sql = "SELECT k,sum(amount) AS s FROM t GROUP BY k";
        // One full output page ends exactly at a 65,536-row partial split.
        var rows = Enumerable.Range(0, 255).SelectMany(k => Enumerable.Repeat(new Row(k, -1, null), 3))
            .Concat(Enumerable.Range(0, 65539).Select(i => new Row(255, i is 1 or 65537 ? null : 2, null)))
            .Append(new Row(256, null, null)).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 333, narrowKeys: narrow);
        QueryMetrics? metrics = null;
        var plan = Bind(sql, OrderedOptions, m => metrics = m);
        var sums = new List<Int128?>();
        foreach (var batch in plan.Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    sums.Add(DecimalMath.Read((Decimal128Array)batch.Column(1), i));
        Assert.Equal(Enumerable.Repeat<Int128?>(-3, 255).Concat([131074, null]), sums);
        Assert.Equal(rows.Length, metrics!.PartialAggregationInputRows);
        Assert.Equal(258, metrics.PartialAggregationOutputRows);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void CompleteDecimalPagesSurvivePoolReuseAndLateDisorder(bool narrow)
    {
        const string sql = "SELECT k,sum(amount) AS s FROM t GROUP BY k";
        const int groups = 4500;
        var options = OrderedOptions with { BatchSize = 1024, MaxStateRows = 2048 };
        var rows = Enumerable.Range(0, groups).SelectMany(k =>
            Enumerable.Repeat(new Row(k - 100, k - 25, null), 4)).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 1337, narrowKeys: narrow);
        QueryMetrics? metrics = null;
        var plan = Bind(sql, options, m => metrics = m);
        using var first = RetainFirstPage(plan);
        AssertClean(metrics);
        Consume(plan);
        Assert.True(metrics!.SpillRuns > 0);
        Assert.Equal(groups, metrics.FinalPartialRows);
        AssertClean(metrics);
        Check(first, 7);

        Write([.. rows, new Row(-100, -23, null)], new Decimal128Type(15, 2), split: 1337, narrowKeys: narrow);
        int index = 0;
        foreach (var page in Bind(sql, options, m => metrics = m).Read(default))
        {
            using (page)
            {
                Check(page, index, true);
                index += page.Length;
            }
        }
        Assert.Equal(groups, index);
        Assert.Equal(1, metrics!.PartialOrderFallbacks);
        AssertClean(metrics);
        Check(first, 7);

        static RecordBatch RetainFirstPage(Relation plan)
        {
            using var reader = plan.Read(default).GetEnumerator();
            Assert.True(reader.MoveNext());
            // The IPC reader owns one backing allocation for all columns.
            // Keep it alive throughout the lifetime of the retained slice.
            using var owner = new BatchOwner(reader.Current);
            return owner.Slice(7, 100);
        }

        static void Check(RecordBatch page, int start, bool extra = false)
        {
            for (int i = 0; i < page.Length; i++)
            {
                long k = start + i;
                var key = page.Column(0) is Int32Array ints ? ints.GetValue(i) : ((Int64Array)page.Column(0)).GetValue(i);
                Assert.Equal(k - 100, key);
                Assert.Equal((Int128)((k - 25) * 4 - (extra && k == 0 ? 23 : 0)),
                    DecimalMath.Read((Decimal128Array)page.Column(1), i));
            }
        }
    }

    [Fact]
    public void DecimalSumPartialsCheckFinalPrecisionAndCleanUpQuotaFailure()
    {
        const string sql = "SELECT k,sum(amount) AS s FROM t GROUP BY k";
        var options = OrderedOptions with { MaxStateRows = 8192 };
        var rows = Enumerable.Range(0, 8500).SelectMany(k =>
            Enumerable.Repeat(new Row(k, k == 8499 ? (Int128.One << 90) : 1, k), 5)).ToArray();
        Write(rows, new Decimal128Type(15, 2));
        QueryMetrics? metrics = null;
        Assert.Throws<OverflowException>(() => Consume(Bind(sql, options, m => metrics = m)));
        Assert.Equal(8500, metrics!.FinalPartialRows);
        Assert.Equal(1, metrics.SpillRuns);
        AssertClean(metrics);
        Assert.Throws<StateLimitException>(() => Consume(Bind(sql,
            options with { MaxSpillBytes = 1 }, m => metrics = m)));
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(1, false, false, 32768)]
    [InlineData(4, true, false, 32768)]
    [InlineData(4, false, true, 10000)]
    [InlineData(1, true, true, 8200)]
    [InlineData(4, true, false, 10000)]
    public void DenseDecimalSumCountSeparatesLateMissesNullsAndSignedEdges(
        int workers, bool countFirst, bool narrow, int rowLimit)
    {
        // The 6,142-key span needs the expanded range at the two smaller limits.
        long min = narrow ? int.MinValue : long.MinValue;
        long max = narrow ? int.MaxValue : long.MaxValue;
        long first = countFirst ? max - 6141 : min;
        long outside = countFirst ? min : max;
        Int128 large = Int128.Parse("90000000000000000000000000000000000000");
        var rows = Enumerable.Range(0, 8192).Select(i =>
            new Row(first + i % 2048 * 3, i % 2048 == 0 ? i < 4096 ? large : -large : i, null))
            .Concat([new Row(null, null, null), new Row(outside, 7, null), new Row(first + 1, null, null),
                new Row(outside, 2, null), new Row(first, 11, null), new Row(1, 13, null), new Row(null, null, null)])
            .ToArray();
        Write(rows, new Decimal128Type(38, 2), split: 4096, narrowKeys: narrow);
        string sql = countFirst ? "SELECT k,count(amount) AS n,sum(amount) AS s FROM t GROUP BY k"
            : "SELECT k,sum(amount) AS s,count(amount) AS n FROM t GROUP BY k";
        var options = Options with { BatchSize = 4096, MaxStateRows = rowLimit, MaxMemoryBytes = 16 << 20,
            ExecutionParallelism = workers, AdaptiveAggregation = true };
        QueryMetrics? dense = null, general = null;
        var candidate = Bind(sql, options, m => dense = m);
        var reference = Bind(sql, options with { FuseMultiAggregate = false }, m => general = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        var actual = ReadPairs(candidate);
        Assert.Equal(ReadPairs(reference), actual);
        Assert.Contains((first, (Int128?)11, 5L), actual);
        Assert.Contains((outside, (Int128?)9, 2L), actual);
        Assert.Contains((null, null, 0L), actual);
        Assert.Contains((first + 1, null, 0L), actual);
        Assert.Equal(2050, dense!.AggregateResidentGroups);
        Assert.Equal(3, dense.AggregateOverflowRows);
        Assert.Equal(rows.Length, dense.AggregateResidentRows + dense.AggregateOverflowRows);
        Assert.InRange(dense.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        AssertClean(dense);
        AssertClean(general);

        (long? Key, Int128? Amount, long Count)[] ReadPairs(Relation relation)
        {
            var results = new List<(long? Key, Int128? Amount, long Count)>();
            foreach (var batch in relation.Read(default))
                using (batch)
                {
                    var keys = batch.Column(0);
                    var sums = (Decimal128Array)batch.Column(countFirst ? 2 : 1);
                    var counts = (Int64Array)batch.Column(countFirst ? 1 : 2);
                    for (int i = 0; i < batch.Length; i++)
                        results.Add((keys is Int32Array ints ? ints.GetValue(i) : ((Int64Array)keys).GetValue(i),
                            sums.IsNull(i) ? null : BinaryPrimitives.ReadInt128LittleEndian(sums.GetBytes(i)),
                            counts.GetValue(i)!.Value));
                }
            return results.OrderBy(x => x.Key).ToArray();
        }
    }

    [Theory]
    [InlineData(256, 24)]  // repeated but sparse
    [InlineData(4096, 2)] // dense but no repeats
    public void ExpandedDecimalRangeRequiresCoverageAndReuse(int distinct, int stride)
    {
        // Both spans exceed half of 12,000. The small ordinary table retains
        // a late outlier in the first case. The second cannot hold every key.
        var rows = Enumerable.Range(0, 4096).Select(i => new Row(i % distinct * stride, i, null))
            .Append(new Row(long.MaxValue, 1, null)).ToArray();
        Write(rows, new Decimal128Type(15, 2), split: 4096);
        var options = Options with { BatchSize = 4096, MaxStateRows = 12000, MaxMemoryBytes = 16 << 20,
            ExecutionParallelism = 1, AdaptiveAggregation = true };
        QueryMetrics? metrics = null;
        int groups = 0;
        foreach (var batch in Bind("SELECT k,sum(amount) AS s,count(amount) AS n FROM t GROUP BY k",
            options, m => metrics = m).Read(default))
            using (batch) groups += batch.Length;
        Assert.Equal(distinct + 1, groups);
        if (distinct == 256) Assert.Equal(0, metrics!.AggregateOverflowRows);
        else Assert.True(metrics!.AggregateOverflowRows > 1);
        AssertClean(metrics);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DenseDecimalFinalizationAfterLateSpillChecksPrecisionAndReleasesState(bool overflow)
    {
        // The first page admits a dense interval. A disjoint tail must spill.
        // Check the resident total only after all ordered output has drained.
        Int128 large = Int128.Parse("90000000000000000000000000000000000000");
        var rows = Enumerable.Range(0, 4096)
            .Select(i => new Row(i % 2048 * 3, i == 0 || (i == 2048 && overflow) ? large : 1, null))
            .Concat(Enumerable.Range(0, 32768).Select(i => new Row(100000 - i, 2, null)))
            .Append(new Row(0, 5, null)).ToArray();
        Write(rows, new Decimal128Type(38, 2), split: 4096);
        var options = Options with { BatchSize = 4096, MaxStateRows = 16384, MaxMemoryBytes = 16 << 20,
            ExecutionParallelism = 4, AdaptiveAggregation = true };
        QueryMetrics? profile = null;
        var relation = Bind("SELECT k,sum(amount) AS s,count(amount) AS n FROM t GROUP BY k",
            options, m => profile = m);
        int emitted = 0;
        if (overflow) Assert.Throws<OverflowException>(Drain);
        else Drain();
        Assert.Equal(32768 + (overflow ? 0 : 2048), emitted);
        Assert.Equal(2048, profile!.AggregateResidentGroups);
        Assert.Equal(32768, profile.AggregateOverflowRows);
        Assert.True(profile.PeakSpillBytes > 0);
        AssertClean(profile);

        void Drain()
        {
            foreach (var batch in relation.Read(default))
                using (batch)
                {
                    var keys = (Int64Array)batch.Column(0);
                    var sums = (Decimal128Array)batch.Column(1);
                    var counts = (Int64Array)batch.Column(2);
                    for (int i = 0; i < batch.Length; i++, emitted++)
                    {
                        long key = emitted < 32768 ? 67233 + emitted : (emitted - 32768) * 3;
                        Assert.Equal(key, keys.GetValue(i));
                        Assert.Equal(key == 0 ? large + 6 : 2, BinaryPrimitives.ReadInt128LittleEndian(sums.GetBytes(i)));
                        Assert.Equal(key == 0 ? 3L : emitted < 32768 ? 1L : 2L, counts.GetValue(i));
                    }
                }
        }
    }

    [Fact]
    public void DenseDecimalSumCountReleasesStateOnCancellation()
    {
        var rows = Enumerable.Range(0, 16384).Select(i => new Row((i * 31) % 6500, i, null)).ToArray();
        for (int i = 2048; i < 4096; i++) rows[i] = rows[i - 2048];
        Write(rows, new Decimal128Type(15, 2), split: 4096);
        var options = Options with { BatchSize = 4096, MaxStateRows = 32768, MaxMemoryBytes = 16 << 20,
            ExecutionParallelism = 4, AdaptiveAggregation = true };
        QueryMetrics? profile = null;
        using var ct = new CancellationTokenSource();
        using var reader = Bind("SELECT k,sum(amount) AS s,count(amount) AS n FROM t GROUP BY k",
            options, m => profile = m).Read(ct.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var output = reader.Current;
        ct.Cancel();
        Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        reader.Dispose();
        Assert.Equal(6500, profile!.AggregateResidentGroups);
        Assert.Equal(0, profile.AggregateOverflowRows);
        Assert.Equal(0L, ((Int64Array)output.Column(0)).GetValue(0));
        AssertClean(profile);
    }

    [Fact]
    public void DisorderedCountPartialsFallbackToIntegerPairSort()
    {
        // Two ascending segments of repeated keys with an order drop at the boundary
        // mimic partitioned-join output feeding a GROUP BY COUNT(col).
        var rows = new List<Row>();
        for (int seg = 0; seg < 2; seg++)
        {
            for (int k = 0; k < 200; k++)
            {
                long? key = (seg == 0 && k == 0) ? null : k * 2 + seg;
                for (int r = 0; r < 4; r++)
                    rows.Add(new Row(key, null, r == 0 ? null : r));
            }
        }
        Write(rows.ToArray(), new Decimal128Type(15, 2), split: 128, narrowKeys: true);
        var options = Options with
        {
            BatchSize = 128, MaxStateRows = 4096, MaxMemoryBytes = 8 << 20,
            AdaptiveAggregation = false
        };
        QueryMetrics? metrics = null, baseline = null;
        const string sql = "SELECT k, COUNT(tag) AS c FROM t GROUP BY k";
        var actual = new Dictionary<string, long>();
        foreach (var batch in Bind(sql, options, m => metrics = m).Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                {
                    var key = ((Int32Array)batch.Column(0)).GetValue(i);
                    actual[key?.ToString() ?? "null"] = ((Int64Array)batch.Column(1)).GetValue(i)!.Value;
                }
        var expected = new Dictionary<string, long>();
        foreach (var batch in Bind(sql, options with { PartialAggregation = false }, m => baseline = m).Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                {
                    var key = ((Int32Array)batch.Column(0)).GetValue(i);
                    expected[key?.ToString() ?? "null"] = ((Int64Array)batch.Column(1)).GetValue(i)!.Value;
                }
        Assert.Equal(expected, actual);
        Assert.Equal(400, actual.Count);
        Assert.Equal(1, metrics!.PartialOrderFallbacks);
        Assert.True(metrics.IntegerPairSortRows > 0);
        AssertClean(metrics);
        AssertClean(baseline);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void DecimalExtremesKeepNullableRunsAndRecoverLateDisorder(bool narrow, bool minimum)
    {
        string function = minimum ? "min" : "max";
        string sql = $"SELECT k, {function}(amount) AS v FROM t GROUP BY k";
        Int128 large = Int128.Parse("70000000000000000000000000000000000000");
        var rows = new[] { new Row(null, null, null), new Row(null, -1, null) }
            .Concat(Enumerable.Range(0, 3200).SelectMany(i => new Row[]
            {
                new(i, null, null), new(i, i == 0 ? null : large - i, null),
                new(i, i == 0 ? null : -large + i, null)
            })).ToArray();
        var type = new Decimal128Type(38, 4);
        Write(rows, type, split: 137, narrowKeys: narrow);
        var expected = Run(false, out _);
        Assert.Equal(expected, Run(true, out var metrics));
        Assert.Equal(rows.Length, metrics.PartialAggregationInputRows);
        Assert.Equal(3201, metrics.FinalPartialRows);
        Assert.Equal(1, metrics.SpillRuns);
        Assert.Null(expected[1].Value);

        Write([.. rows, new Row(1, minimum ? -large : large, null), new Row(null, 9, null)],
            type, split: 173, narrowKeys: narrow);
        Assert.Equal(Run(false, out _), Run(true, out metrics));
        Assert.Equal(1, metrics.PartialOrderFallbacks);
        Assert.True(metrics.SpillRuns > 0);

        QueryMetrics? failed = null;
        var limited = Bind(sql, OrderedOptions with { MaxSpillBytes = 1 }, m => failed = m);
        Assert.Throws<StateLimitException>(() => Consume(limited));
        AssertClean(failed);

        List<(long? Key, Int128? Value)> Run(bool partial, out QueryMetrics metrics)
        {
            QueryMetrics? report = null;
            var plan = Bind(sql, OrderedOptions with { PartialAggregation = partial }, m => report = m);
            var output = new List<(long?, Int128?)>();
            foreach (var batch in plan.Read(default))
                using (batch)
                    for (int row = 0; row < batch.Length; row++)
                    {
                        long? k = batch.Column(0) is Int32Array ints ? ints.GetValue(row) :
                            ((Int64Array)batch.Column(0)).GetValue(row);
                        output.Add((k, DecimalMath.Read((Decimal128Array)batch.Column(1), row)));
                    }
            AssertClean(report);
            metrics = report!;
            return output;
        }
    }

    private Relation Bind(string sql, EngineOptions options, Action<QueryMetrics> completed) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = Input }, options, completed);

    private static List<Result> Read(Relation relation)
    {
        var rows = new List<Result>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                {
                    var amount = (Decimal128Array)batch.Column(1);
                    rows.Add(new Result(((Int64Array)batch.Column(0)).GetValue(row),
                        amount.IsNull(row) ? null : BinaryPrimitives.ReadInt128LittleEndian(amount.GetBytes(row)),
                        ((Int64Array)batch.Column(2)).GetValue(row)!.Value,
                        ((Int64Array)batch.Column(3)).GetValue(row)!.Value,
                        ((Int64Array)batch.Column(4)).GetValue(row)!.Value));
                }
        return rows;
    }

    private static void Consume(Relation relation)
    {
        foreach (var batch in relation.Read(default)) batch.Dispose();
    }

    private void Write(Row[] rows, Decimal128Type amountType, int split = 1024, bool narrowKeys = false)
    {
        var schema = new Schema([new Field("ignored", StringType.Default, false), new Field("amount", amountType, true),
            new Field("k", narrowKeys ? Int32Type.Default : Int64Type.Default, true), new Field("tag", Int32Type.Default, true),
            new Field("number", Int64Type.Default, false), new Field("floating", DoubleType.Default, false)], null);
        using var file = File.Create(Input);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        Span<byte> bytes = stackalloc byte[16];
        foreach (var chunk in rows.Chunk(split))
        {
            var keys = narrowKeys ? null : new Int64Array.Builder();
            var ints = narrowKeys ? new Int32Array.Builder() : null;
            var tags = new Int32Array.Builder();
            var values = new ArrowBuffer.Builder<byte>();
            var validity = new ArrowBuffer.BitmapBuilder();
            foreach (var row in chunk)
            {
                if (ints is not null) ints.Append(checked((int?)row.Key));
                else keys!.Append(row.Key);
                if (row.Tag is { } tag) tags.Append(tag); else tags.AppendNull();
                BinaryPrimitives.WriteInt128LittleEndian(bytes, row.Amount ?? 0);
                values.Append(bytes);
                validity.Append(row.Amount.HasValue);
            }
            using var batch = new RecordBatch(schema, [
                new StringArray.Builder().AppendRange(chunk.Select(_ => "unused payload")).Build(),
                new Decimal128Array(new ArrayData(amountType, chunk.Length, chunk.Count(r => !r.Amount.HasValue), 0,
                    [validity.Build(), values.Build()])), ints is not null ? ints.Build() : keys!.Build(), tags.Build(),
                new Int64Array.Builder().AppendRange(chunk.Select(r => r.Number)).Build(),
                new DoubleArray.Builder().AppendRange(chunk.Select(r => r.Floating)).Build()
            ], chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private void AssertClean(QueryMetrics? metrics)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
