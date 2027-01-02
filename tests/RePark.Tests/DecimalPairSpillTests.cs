using Apache.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    private EngineOptions SpillOptions => new(BatchSize: 13, MaxStateRows: 64,
        MaxMemoryBytes: 4 << 20, SpillDirectory: path + ".spill") { AdaptiveAggregation = false };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AdaptivePairSumsRouteLateMatchesAcrossFullBuffersAndReleaseOnCancellation(bool wide)
    {
        // Eight admitted groups, then a full 120-row overflow buffer.
        // The next hit must stay resident without triggering an early spill.
        var rows = Enumerable.Range(0, 128).Select(i => ((long?)i, (long?)-i, (Int128?)1)).ToList();
        rows.Add((0, 0, 9));
        var options = SpillOptions with { AdaptiveAggregation = true, MaxStateRows = 128 };
        QueryMetrics? metrics = null;
        Write(wide, !wide, rows.ToArray());
        var output = Read(Bind(options, x => metrics = x));
        Assert.Equal(128, output.Count);
        Assert.Contains("0|0|10", output);
        Assert.Equal(9, metrics!.AggregateResidentRows);
        Assert.Equal(120, metrics.OrderedPairDecimalRows);
        Assert.Equal(0, metrics.SpillRuns);
        AssertCleanSpill(metrics);

        rows.AddRange([(128, -128, 1), (7, -7, 11), (127, -127, 14), (null, null, null)]);
        Write(wide, !wide, rows.ToArray());
        var plan = Bind(options, x => metrics = x);
        using var stop = new CancellationTokenSource();
        using (var reader = plan.Read(stop.Token).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        AssertCleanSpill(metrics);
        output = Read(plan);
        Assert.Contains("7|-7|12", output);
        Assert.Contains("127|-127|15", output);
        Assert.Contains("||", output);
        Assert.Equal(10, metrics.AggregateResidentRows);
        Assert.Equal(rows.Count - 10, metrics.OrderedPairDecimalRows);
        Assert.True(metrics.SpillRuns > 0);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(18)]
    public void AdaptivePairOverflowIsCheckedOnBothSidesOfAdmission(int key)
    {
        var rows = Enumerable.Range(0, 256).Select(i => ((long?)i, (long?)1, (Int128?)1)).ToList();
        rows.Add((key, 1, Wide));
        Write(true, false, rows.ToArray());
        QueryMetrics? metrics = null;
        var options = SpillOptions with { AdaptiveAggregation = true, MaxStateRows = 128 };
        Assert.Throws<OverflowException>(() => Read(Bind(options, x => metrics = x)));
        AssertCleanSpill(metrics!);
    }

    [Fact]
    public void TypedAdaptiveAdmissionKeepsNullablePairsOnTheSamePathAcrossSpillRuns()
    {
        var rows = new List<(long? A, long? B, Int128? Value)>
        {
            (long.MinValue, int.MaxValue, Wide), (null, 0, 2), (0, null, 3), (null, null, null),
            (-1, 0, 5), (0, -1, 6), (-1, -1, 7), (0, 0, 8)
        };
        for (int i = 1; i <= 275; i++)
            rows.Add((i, -i, i % 7 == 0 ? (Int128?)null : i));
        rows.AddRange([(long.MinValue, int.MaxValue, Wide), (null, 0, 9), (0, null, 11),
            (long.MinValue, int.MaxValue, -Wide), (long.MinValue, int.MaxValue, -Wide), (1, -1, 8)]);
        Write(true, false, rows.ToArray());

        var options = SpillOptions with { AdaptiveAggregation = true, MaxStateRows = 128 };
        QueryMetrics? baseline = null, typed = null;
        var ordinary = Bind(options with { BatchDecimalExpressions = false }, x => baseline = x);
        var actual = Bind(options, x => typed = x);
        Assert.True(QueryEngine.SchemaMatches(ordinary.Schema, actual.Schema));
        Assert.Equal(Read(ordinary), Read(actual));
        Assert.Equal(8, typed!.AggregateResidentGroups);
        Assert.Equal(baseline!.AggregateResidentRows, typed.AggregateResidentRows);
        Assert.Equal(baseline.AggregateOverflowRows, typed.AggregateOverflowRows);
        Assert.Equal(typed.AggregateOverflowRows, typed.OrderedPairDecimalRows);
        Assert.True(typed.SpillRuns > 0);
        AssertCleanSpill(typed);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void TypedRunsMatchGeneralSortForNullableSignedPairs(bool wideLeft, bool wideRight)
    {
        long min = wideLeft ? long.MinValue : int.MinValue;
        long max = wideRight ? long.MaxValue : int.MaxValue;
        long?[] left = [null, min, -100, -1, 0, 1, 2, 31];
        long?[] right = [null, -1, 0, 7, max];
        var random = new Random(321);
        var rows = Enumerable.Range(0, 2049).Select(i =>
        {
            long? a = left[random.Next(left.Length)], b = right[random.Next(right.Length)];
            return (a, b, a == null || i % 13 == 0 ? (Int128?)null : random.Next(-5000, 5000));
        }).ToArray();
        Write(wideLeft, wideRight, rows);
        QueryMetrics? ordinary = null, typed = null;
        var baseline = Bind(SpillOptions with { BatchDecimalExpressions = false }, x => ordinary = x);
        var actual = Bind(SpillOptions, x => typed = x);
        Assert.True(QueryEngine.SchemaMatches(baseline.Schema, actual.Schema));
        Assert.Equal(Read(baseline), Read(actual));
        Assert.Equal(0, ordinary!.OrderedPairDecimalRows);
        Assert.Equal(rows.Length, typed!.OrderedPairDecimalRows);
        Assert.True(typed.PairDecimalCombinedRows > 0);
        Assert.True(typed.SpillRuns > 8);
        AssertCleanSpill(typed);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(-1)]
    public void WideTotalsCancelAfterTwoLevelsOfConsolidation(int sign)
    {
        // The first eight runs subtotal beyond Int128 and the next 56
        // contain narrow totals. The compensating run arrives after the
        // 64th run was consolidated. All three limbs must survive IPC.
        var rows = new (long? A, long? B, Int128? Value)[64 * 64 + 18];
        for (int i = 0; i < 16; i++)
        {
            rows[(i / 2) * 64 + i % 2] = (1, 2, sign * Wide);
            rows[4096 + i] = (1, 2, -sign * Wide);
        }
        rows[512] = (1, 2, long.MinValue);
        rows[1024] = (1, 2, long.MaxValue);
        rows[^1] = (1, 2, 8);
        Write(true, true, rows);
        QueryMetrics? metrics = null;
        Assert.Equal(["||", "1|2|7"], Read(Bind(SpillOptions, x => metrics = x)));
        Assert.Equal(rows.Length, metrics!.OrderedPairDecimalRows);
        Assert.True(metrics.SpillRuns > 64);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(131)]
    public void EightReadersBoundFramesWithoutShrinkingFinalOutput(int tail)
    {
        // Eight full runs merge directly on EOF. A nonempty tail first makes
        // them carry to the next level, then merges that run with the tail.
        const int size = 8192;
        var rows = new (long? A, long? B, Int128? Value)[8 * size + tail];
        for (int i = 0; i < rows.Length; i++)
            rows[i] = (-123, size - 1 - i % size, i < size ? Wide : i < 2 * size ? -Wide : 1);
        Write(false, true, rows);

        QueryMetrics? metrics = null;
        var options = SpillOptions with { BatchSize = size, MaxStateRows = size, MaxMemoryBytes = 64 << 20 };
        using var batch = Assert.Single(Bind(options, x => metrics = x).Read(default));
        Assert.Equal(size, batch.Length);
        var keys = (Int64Array)batch.Column(1);
        var totals = (Decimal128Array)batch.Column(2);
        for (int row = 0; row < size; row++)
        {
            Assert.Equal((long)row, keys.GetValue(row));
            Assert.Equal((Int128)(row >= size - tail ? 7 : 6), DecimalMath.Read(totals, row));
        }
        Assert.Equal(rows.Length, metrics!.OrderedPairDecimalRows);
        Assert.Equal(tail == 0 ? 8 : 10, metrics.SpillRuns);
        Assert.InRange(metrics.PeakMemoryBytes, 1, 4L << 20);
        AssertCleanSpill(metrics);

        // Refuse the final byte of the run set or the intermediate carry.
        // Completed inputs and a partially written run must all be removed.
        var tight = options with { MaxSpillBytes = metrics.PeakSpillBytes - 1 };
        QueryMetrics? failed = null;
        var error = Assert.Throws<StateLimitException>(() => Read(Bind(tight, x => failed = x)));
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.True(failed!.SpillRuns >= 7);
        AssertCleanSpill(failed);
    }

    [Fact]
    public void FinalDecimalOverflowAfterSpillCleansUp()
    {
        var rows = new (long? A, long? B, Int128? Value)[137];
        rows[0] = (1, 1, Wide);
        rows[^1] = (1, 1, 1);
        Write(true, false, rows);
        foreach (bool typed in new[] { false, true })
        {
            QueryMetrics? metrics = null;
            var options = SpillOptions with { BatchDecimalExpressions = typed };
            Assert.Throws<OverflowException>(() => Read(Bind(options, x => metrics = x)));
            Assert.True(metrics!.SpillRuns > 0);
            AssertCleanSpill(metrics);
        }
    }

    [Theory]
    [InlineData(64)]
    [InlineData(65)]
    [InlineData(1536)]
    public void CancellationAndRetainedBatchSurviveRunBoundary(int count)
    {
        var rows = new (long? A, long? B, Int128? Value)[count];
        for (int i = 0; i < count; i++) rows[i] = (0, count - i, -i);
        Write(false, true, rows);
        QueryMetrics? metrics = null;
        using var stop = new CancellationTokenSource();
        using var reader = Bind(SpillOptions, x => metrics = x).Read(stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        stop.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        reader.Dispose();
        Assert.Equal(1, ((Int64Array)first.Column(1)).GetValue(0));
        Assert.Equal((Int128)(1 - count), DecimalMath.Read((Decimal128Array)first.Column(2), 0));
        Assert.Equal(count > 64, metrics!.SpillRuns > 0);
        AssertCleanSpill(metrics);
    }

    private void AssertCleanSpill(QueryMetrics metrics, long? maxMemoryBytes = null)
    {
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, maxMemoryBytes ?? SpillOptions.MaxMemoryBytes);
        if (Directory.Exists(SpillOptions.SpillDirectory))
        {
            Assert.Empty(Directory.EnumerateFileSystemEntries(SpillOptions.SpillDirectory));
            Directory.Delete(SpillOptions.SpillDirectory);
        }
    }
}
