using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void CompactRunsNarrowInt64KeysOnlyOnDisk(bool withCount)
    {
        // The first eight files carry into a ninth. The last file exercises
        // the final merge. Keep input and result types fixed across runs.
        const int size = 1024;
        var options = SpillOptions with { MaxStateRows = size, BatchSize = 257 };
        long Run(long offset, long amount)
        {
            var rows = new (long? A, long? B, Int128? Value)[size * 9];
            for (int i = 0; i < rows.Length; i++)
            {
                int key = i % size;
                rows[i] = (key == 0 ? null : offset + key, key % 17 == 0 ? null : -key,
                    key % 19 == 0 ? null : amount);
            }
            Write(true, true, rows);
            QueryMetrics? metrics = null;
            var ordinary = options with { BatchDecimalExpressions = false };
            var reference = withCount ? SumCount(ordinary, _ => { }) : Bind(ordinary, _ => { });
            var candidate = withCount ? SumCount(options, m => metrics = m) : Bind(options, m => metrics = m);
            Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
            Assert.Equal(Read(reference), Read(candidate));
            Assert.Equal(10, metrics!.SpillRuns);
            AssertCleanSpill(metrics);
            return metrics.SpillBytesWritten;
        }

        long small = Run(-512, -7);
        Assert.True(small < Run(int.MaxValue, -7));
        Assert.True(small < Run(-512, (long)int.MaxValue + 1));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void CarriesWithMixedKeyWidthsRestoreNullsAndSignedExtremes(bool withCount)
    {
        // One complete carry fits Int32 keys. The next contains one file
        // with a key just outside the range and must keep its full width.
        const int size = 64;
        var rows = new (long? A, long? B, Int128? Value)[size * 17];
        for (int i = 0; i < rows.Length; i++)
        {
            int run = i / size;
            int key = i % size;
            rows[i] = key switch
            {
                0 => (null, null, null),
                1 => (int.MinValue, int.MaxValue, run < 8 ? int.MaxValue : 7),
                2 => (int.MaxValue, int.MinValue, run < 8 ? int.MinValue : -7),
                3 => (0, null, run < 8 ? null : 0),
                4 when run is 9 or 16 => withCount
                    ? ((long)int.MinValue - 1, 1, -3)
                    : (4, (long)int.MaxValue + 1, -3),
                5 when run == 16 => (long.MaxValue, long.MinValue, (long)int.MaxValue + 1),
                _ => (key, -key, run % 2 == 0 ? 1 : -1)
            };
        }
        Write(true, true, rows);
        QueryMetrics? metrics = null;
        var ordinary = SpillOptions with { BatchDecimalExpressions = false };
        var reference = withCount ? SumCount(ordinary, _ => { }, countFirst: true) : Bind(ordinary, _ => { });
        var candidate = withCount ? SumCount(SpillOptions, m => metrics = m, countFirst: true)
            : Bind(SpillOptions, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        Assert.Equal(Read(reference), Read(candidate));
        Assert.Equal(19, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BatchCachedMergeAndDirectPageBuilderPreserveBitBoundariesAndMixedSignSums(bool withCount)
    {
        // Exercise InitValidity byte boundaries (indices 0, 7, 8, 9, 15, 16, last),
        // multi-page cursor reloads (> 2048 rows/run transitioning between null-free and nullable pages),
        // and compact Int32 runs merging with narrow Int64 and wide >Int128 runs for the same keys.
        const int size = 2100;
        var options = SpillOptions with { MaxStateRows = size, BatchSize = 257, MaxMemoryBytes = 16 << 20 };
        var rows = new (long? A, long? B, Int128? Value)[size * 9];
        for (int run = 0; run < 9; run++)
        {
            int baseIdx = run * size;
            for (int k = 0; k < size; k++)
            {
                long? a = k switch
                {
                    0 => null,
                    7 => -7,
                    8 => null,
                    9 => 9,
                    15 => int.MinValue,
                    16 => int.MaxValue,
                    2099 => run == 8 ? (long)int.MaxValue + 1 : 2099,
                    _ => k
                };
                long? b = withCount ? null : k switch
                {
                    0 => null,
                    7 => null,
                    8 => 8,
                    9 => null,
                    15 => int.MaxValue,
                    16 => int.MinValue,
                    2099 => run == 8 ? (long)int.MinValue - 1 : -2099,
                    _ => -k
                };
                Int128? v = k switch
                {
                    0 => run % 2 == 0 ? null : -1,
                    7 => null, // all-null group across every run
                    8 => run < 4 ? int.MinValue : (run == 8 ? (Int128)long.MinValue : -1),
                    9 => run < 4 ? int.MaxValue : (run == 8 ? Wide : (run == 7 ? -Wide : 5)),
                    15 => -3, // negative sum only from compact runs
                    16 => run == 8 ? (long)int.MaxValue + 100 : int.MaxValue,
                    2050 => run == 0 ? null : 11, // null only in second spill page (> 2048)
                    2099 => run == 8 ? -42 : 42,
                    _ => (k + run) % 31 == 0 ? null : (run % 2 == 0 ? k : -k)
                };
                rows[baseIdx + k] = (a, b, v);
            }
        }
        Write(true, true, rows);
        QueryMetrics? metrics = null;
        var ordinary = options with { BatchDecimalExpressions = false };
        var reference = withCount ? SumCount(ordinary, _ => { }) : Bind(ordinary, _ => { });
        var candidate = withCount ? SumCount(options, m => metrics = m) : Bind(options, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        Assert.Equal(Read(reference), Read(candidate));
        Assert.Equal(10, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(true, 10, 11)]   // 1 carry + 1 level0 + tail = 3 <= 8 -> skips tail consolidation
    [InlineData(false, 10, 11)]
    [InlineData(true, 15, 16)]   // 1 carry + 6 level0 + tail = 8 == FanIn -> merges all 8 directly
    [InlineData(true, 16, 18)]   // 1 carry + 7 level0 + tail = 9 > FanIn -> consolidates 8, then merges 2
    [InlineData(false, 16, 18)]
    public void DirectFinalMergeAvoidsRedundantTailConsolidationWithinFanIn(
        bool withCount, int initialRuns, int expectedSpillRuns)
    {
        const int size = 64;
        var rows = new (long? A, long? B, Int128? Value)[size * initialRuns];
        for (int run = 0; run < initialRuns; run++)
        {
            for (int k = 0; k < size; k++)
            {
                rows[run * size + k] = k switch
                {
                    0 => (null, null, run % 2 == 0 ? null : 1),
                    1 => (int.MinValue, int.MaxValue, run == 0 ? Wide : run == initialRuns - 1 ? -Wide : 3),
                    2 when run == initialRuns - 1 => withCount
                        ? ((long)int.MaxValue + 5, null, -9)
                        : (2, (long)int.MinValue - 5, -9),
                    _ => (k, -k, run % 3 == 0 ? null : (k - 32))
                };
            }
        }
        Write(true, true, rows);
        QueryMetrics? metrics = null;
        var ordinary = SpillOptions with { BatchDecimalExpressions = false };
        var reference = withCount ? SumCount(ordinary, _ => { }, countFirst: true) : Bind(ordinary, _ => { });
        var candidate = withCount ? SumCount(SpillOptions, m => metrics = m, countFirst: true)
            : Bind(SpillOptions, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        Assert.Equal(Read(reference), Read(candidate));
        Assert.Equal(expectedSpillRuns, metrics!.SpillRuns);
        AssertCleanSpill(metrics);

        var tight = SpillOptions with { MaxSpillBytes = metrics.PeakSpillBytes - 1 };
        Assert.Throws<StateLimitException>(() => Read(withCount
            ? SumCount(tight, m => metrics = m, countFirst: true)
            : Bind(tight, m => metrics = m)));
        AssertCleanSpill(metrics);
    }
}
