using Apache.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed partial class PairDecimalGroupTests
{
    private EngineOptions SpillOptions => new(BatchSize: 13, MaxStateRows: 64,
        MaxMemoryBytes: 4 << 20, SpillDirectory: path + ".spill") { AdaptiveAggregation = false };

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

    private void AssertCleanSpill(QueryMetrics metrics)
    {
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, SpillOptions.MaxMemoryBytes);
        if (Directory.Exists(SpillOptions.SpillDirectory))
        {
            Assert.Empty(Directory.EnumerateFileSystemEntries(SpillOptions.SpillDirectory));
            Directory.Delete(SpillOptions.SpillDirectory);
        }
    }
}
