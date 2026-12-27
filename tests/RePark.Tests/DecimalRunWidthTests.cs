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
}
