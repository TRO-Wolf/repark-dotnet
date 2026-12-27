using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(1024)]
    [InlineData(65536)]
    [InlineData(65537)]
    public void PairPermutationKeepsEverySourceRowAcrossIndexWidths(int size)
    {
        // A rotation by an odd offset is one long cycle for a power of two.
        // Include the highest possible low 16 bits and both 24-bit maxima.
        var rows = new (long? A, long? B, Int128? Value)[size];
        for (int i = 0; i < size; i++)
        {
            int rank = (i + 157) % size;
            long a = long.MinValue + (rank == size - 1 ? 0xffffff : rank / 64);
            long b = long.MaxValue - 0xffffff + (rank == size - 1 ? 0xffffff : rank % 64);
            rows[i] = (a, b, rank % 317 == 0 ? null : i - size / 2);
        }
        Write(true, true, rows);
        var options = SpillOptions with { MaxStateRows = size, MaxMemoryBytes = 64 << 20, BatchSize = 1024 };
        QueryMetrics? metrics = null;
        var actual = Read(Bind(options, x => metrics = x));
        Assert.Equal(size, actual.Count);
        for (int i = 0; i < size; i++)
        {
            var row = rows[(i + size - 157) % size];
            Assert.Equal($"{row.A}|{row.B}|{row.Value}", actual[i]);
        }
        Assert.Equal(size, metrics!.OrderedPairDecimalRows);
        Assert.Equal(0, metrics.SpillRuns);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void PairRunsKeepDuplicatesAndTotalsWhenLastKeyForcesFallback(int variant)
    {
        const int size = 1024;
        var rows = new (long? A, long? B, Int128? Value)[size * 9];
        for (int i = 0; i < rows.Length; i++)
        {
            int key = (i * 713) % 811;
            rows[i] = (key % 27 - 13, key / 27 - 15, key % 19 == 0 ? null : i);
        }
        rows[0] = rows[1] = (-1, 99, Wide);
        rows[^2] = rows[^3] = (-1, 99, -Wide);
        rows[size - 1] = variant switch
        {
            1 => (null, 1, -1),
            2 => (long.MaxValue, -3, 2),
            3 => (-1, (1L << 24) - 15, 3),
            _ => (13, -7, null)
        };
        Write(true, true, rows);
        var options = SpillOptions with { MaxStateRows = size, BatchSize = 101 };
        QueryMetrics? metrics = null;
        var ordinary = Bind(options with { BatchDecimalExpressions = false }, _ => { });
        var candidate = Bind(options, x => metrics = x);
        Assert.True(QueryEngine.SchemaMatches(ordinary.Schema, candidate.Schema));
        Assert.Equal(Read(ordinary), Read(candidate));
        Assert.True(metrics!.PairDecimalCombinedRows > 0);
        Assert.Equal(10, metrics.SpillRuns);
        AssertCleanSpill(metrics);
    }
}
