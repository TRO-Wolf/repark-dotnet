using Apache.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DecimalRunsFitBothKeyShapesUnderTheGenerationByteBudget(bool withCount)
    {
        // A quarter of 1,152 KiB allows 288 KiB for generation. 4,096
        // compact rows fit, but padding each row to 80 bytes forces a run.
        const int size = 4096;
        var rows = new (long? A, long? B, Int128? Value)[size];
        for (int i = 0; i < size; i++)
            rows[i] = (i == 0 ? null : size - i, i % 3 == 0 ? null : i, i % 7 == 0 ? null : -i);
        Write(true, true, rows);
        var options = SpillOptions with { BatchSize = 128, MaxStateRows = size, MaxMemoryBytes = 1152 << 10 };
        Relation Plan(EngineOptions settings, Action<QueryMetrics> done) =>
            withCount ? SumCount(settings, done) : Bind(settings, done);
        var reference = Plan(options with { BatchDecimalExpressions = false }, _ => { });
        QueryMetrics? report = null;
        var candidate = Plan(options, m => report = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        Assert.Equal(Read(reference), Read(candidate));
        Assert.Equal(0, report!.SpillRuns);
        AssertCleanSpill(report, options.MaxMemoryBytes);
    }

    [Fact]
    public void AlternatingLimitsInOneSizeClassStillSpillAtTheExactRowLimit()
    {
        // Each limit shares the same idle slot. A larger array would admit too
        // many groups, and a smaller one would force a premature spill.
        foreach (int size in new[] { 4095, 2051, 3072, 4096 })
        {
            var options = SpillOptions with { MaxStateRows = size, BatchSize = 1024, MaxMemoryBytes = 64 << 20 };
            foreach (int extra in new[] { 0, 1 })
            {
                var rows = new (long? A, long? B, Int128? Value)[size + extra];
                for (int i = 0; i < rows.Length; i++)
                    rows[i] = (size - i, i, extra == 0 ? -i : null);
                Write(true, true, rows);
                QueryMetrics? report = null;
                var result = Read(Bind(options, m => report = m));
                Assert.Equal(rows.Length, result.Count);
                Assert.Equal(extra == 0 ? $"1|{size - 1}|{1 - size}" : $"0|{size}|", result[0]);
                Assert.Equal(extra == 0 ? 0 : 2, report!.SpillRuns);
                AssertCleanSpill(report, options.MaxMemoryBytes);
            }
        }
    }

    [Theory]
    [InlineData(false, 2048)]
    [InlineData(true, 2048)]
    [InlineData(false, 2111)]
    [InlineData(true, 2111)]
    public void DecimalRunsPreserveExactCapacityAcrossGrowthCarryAndRetry(bool withCount, int size)
    {
        // Eight full runs force a carry while the generation buffer is still live.
        // Make the first two partials wide and cancel them before final output.
        var rows = new (long? A, long? B, Int128? Value)[8 * size + 19];
        for (int i = 0; i < rows.Length; i++)
        {
            int key = i % size;
            rows[i] = (key == 0 ? null : key - 1000, key % 5 == 0 ? null : key,
                key % 7 == 0 ? null : i < size ? Wide : i < 2 * size ? -Wide : -3);
        }
        Write(true, true, rows);
        var options = SpillOptions with { BatchSize = 2048, MaxStateRows = size, MaxMemoryBytes = 64 << 20 };
        Relation Plan(EngineOptions settings, Action<QueryMetrics> done) =>
            withCount ? SumCount(settings, done) : Bind(settings, done);
        var reference = Plan(options with { BatchDecimalExpressions = false }, _ => { });
        var expected = Read(reference);
        QueryMetrics? report = null;
        var candidate = Plan(options, m => report = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        Assert.Equal(expected, Read(candidate));
        Assert.Equal(10, report!.SpillRuns);
        AssertCleanSpill(report, options.MaxMemoryBytes);
        var peak = report.PeakMemoryBytes;
        var tight = options with { MaxSpillBytes = report.PeakSpillBytes - 1 };
        Assert.Throws<StateLimitException>(() => Read(Plan(tight, m => report = m)));
        AssertCleanSpill(report!, options.MaxMemoryBytes);
        Assert.Equal(expected, Read(Plan(options, m => report = m)));
        Assert.Equal(peak, report!.PeakMemoryBytes);
        AssertCleanSpill(report, options.MaxMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SuspendedDecimalOutputSurvivesAnotherReductionAndCancellation(bool spill)
    {
        const int size = 4096;
        var rows = new (long? A, long? B, Int128? Value)[spill ? 2 * size : size];
        for (int i = 0; i < rows.Length; i++)
            rows[i] = (i % size, 7000 - i % size, i % 2 == 0 ? null : i % size);
        Write(true, true, rows);
        var options = SpillOptions with { BatchSize = 1024, MaxStateRows = size, MaxMemoryBytes = 64 << 20 };
        QueryMetrics? report = null, nested = null;
        using var cancel = new CancellationTokenSource();
        using var reader = SumCount(options, m => report = m).Read(cancel.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var held = reader.Current;
        // Suspend one enumeration, run the other shape with a different key
        // layout, then resume and cancel the first with output still owned.
        var other = Read(Bind(options, m => nested = m));
        Assert.Equal(size, other.Count);
        Assert.True(reader.MoveNext());
        using (var second = reader.Current)
        {
            Assert.Equal(1024L, ((Int64Array)second.Column(0)).GetValue(0));
            Assert.True(second.Column(1).IsNull(0));
            Assert.Equal((Int128)(spill ? 2050 : 1025), DecimalMath.Read((Decimal128Array)second.Column(1), 1));
        }
        cancel.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        Assert.Equal(spill, report!.SpillRuns > 0);
        AssertCleanSpill(report, options.MaxMemoryBytes);
        AssertCleanSpill(nested!, options.MaxMemoryBytes);
        Assert.Equal(size, Read(Bind(options, m => nested = m)).Count);
        AssertCleanSpill(nested!, options.MaxMemoryBytes);
        Assert.Equal((Int128)(spill ? 2 : 1), DecimalMath.Read((Decimal128Array)held.Column(1), 1));
        Assert.Equal(spill ? 2L : 1L, ((Int64Array)held.Column(2)).GetValue(1));
    }
}
