using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData("identity", false, -1450L, 1)]
    [InlineData("reverse", true, long.MinValue, 9)]
    [InlineData("cycle", true, long.MaxValue - 2898, 9)]
    [InlineData("shuffle", true, -1450L, 1)]
    public void DenseRangeOrdersNonPowerOfTwoRunsWithWideTotalsAndMissingBuckets(
        string order, bool wide, long start, int runs)
    {
        const int size = 1537, groups = 1451;
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int run = 0; run < runs; run++)
            for (int i = 0; i < size; i++)
            {
                int rank = i >= groups ? 1 : order switch
                {
                    "identity" => i,
                    "reverse" => groups - 1 - i,
                    "cycle" => (i + 1) % groups,
                    _ => (i * 397 + run * 53) % groups
                };
                Int128? amount = rank switch
                {
                    0 => run - 4,
                    1 => i < groups || i - groups < 42 ? Wide : i - groups < 85 ? -Wide : 7,
                    2 => null,
                    _ => rank % 17 == 0 && run % 3 == 0 ? null : rank * 13 + run - 4
                };
                rows.Add((rank == 0 ? null : start + 2 * (rank - 1), null, amount));
            }
        Write(wide, false, rows.ToArray());

        // The unique prefix leaves fewer than a fifth of the slots free.
        // Each full buffer must therefore be ordered before it can spill.
        // The rotated prefix is a single 1,451-row permutation cycle.
        var options = SpillOptions with { BatchSize = 257, MaxStateRows = size };
        bool countFirst = order == "reverse";
        QueryMetrics? metrics = null;
        var reference = SumCount(options with { BatchDecimalExpressions = false }, _ => { }, countFirst);
        var candidate = SumCount(options, m => metrics = m, countFirst);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        var actual = Read(candidate);
        Assert.Equal(Read(reference), actual);
        Assert.Equal(groups, actual.Count);
        Assert.Equal(countFirst ? $"{start}|{87 * runs}|{7 * runs}" : $"{start}|{7 * runs}|{87 * runs}", actual[1]);
        Assert.Equal(countFirst ? $"{start + 2}|0|" : $"{start + 2}||0", actual[2]);
        Assert.Equal(runs == 1 ? 0 : 10, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(long.MinValue)]
    [InlineData(-1007L)]
    [InlineData(long.MaxValue - 2014)]
    public void DenseRefillOrdersItsRetainedMapAfterLateGapKeysWithoutSpill(long start)
    {
        const int size = 1537, groups = 1009;
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int i = 0; i < size; i++)
        {
            int rank = (i + 1) % groups;
            rows.Add((rank == 0 ? null : start + 2 * (rank - 1), null, i % 7 == 0 ? null : i));
        }
        for (int i = 0; i < 8192; i++)
        {
            long? key = i % 97 == 0 ? null : i % 29 == 0 ? start + 2 * (i % 32) + 1
                : start + 2 * (i % (groups - 1));
            rows.Add((key, null, i % 5 == 0 ? null : -i));
        }
        Write(true, false, rows.ToArray());

        var options = SpillOptions with { BatchSize = 127, MaxStateRows = size };
        QueryMetrics? metrics = null;
        var reference = SumCount(options with { BatchDecimalExpressions = false }, _ => { }, countFirst: true);
        var candidate = SumCount(options with { MaxSpillBytes = 1 }, m => metrics = m, countFirst: true);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        var actual = Read(candidate);
        Assert.Equal(Read(reference), actual);
        Assert.Equal(groups + 32, actual.Count);
        Assert.Equal(0, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Fact]
    public void WideRefillMapKeepsLateKeysInMemory()
    {
        // A 32-bit map over this range would consume more than a fifth
        // of the compact buffer. The late keys push us past 819 groups,
        // so falling back to raw rows would spill on the next full buffer.
        var rows = new (long? A, long? B, Int128? Value)[3072];
        for (int i = 0; i < 1024; i++)
            rows[i] = (4 * (i % 800), null, 1);
        rows[0] = (3500, null, 1);
        for (int i = 1024; i < rows.Length; i++)
            rows[i] = (4 * (i % 30) + 1, null, -1);
        CheckRefill(rows, 1024, 831);
    }

    [Fact]
    public void RefillPreservesHighSlotBitsAcrossLateInsertsAndOrdering()
    {
        // Fill exactly four fifths of the buffer with distinct keys.
        // The last initial slot and the late keys need a high byte, both
        // as bucket entries and as source positions in the permutation.
        const int size = 81920;
        var rows = new (long? A, long? B, Int128? Value)[size + 1024];
        for (int i = 0; i < size; i++)
            rows[i] = (2 * (65535 - i % 65536), null, i % 5 == 0 ? null : i);
        for (int i = size; i < rows.Length; i++)
            rows[i] = (i % 4 == 0 ? null : i % 4 - 1, null, -i);
        CheckRefill(rows, size, 65538);
    }

    private void CheckRefill((long? A, long? B, Int128? Value)[] rows, int size, int groups)
    {
        Write(true, false, rows);
        var options = SpillOptions with { BatchSize = 1024, MaxStateRows = size, MaxMemoryBytes = 64 << 20 };
        QueryMetrics? metrics = null;
        var reference = SumCount(options with { BatchDecimalExpressions = false }, _ => { });
        var candidate = SumCount(options with { MaxSpillBytes = 1 }, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        var actual = Read(candidate);
        Assert.Equal(Read(reference), actual);
        Assert.Equal(groups, actual.Count);
        Assert.Equal(0, metrics!.SpillRuns);
        AssertCleanSpill(metrics, options.MaxMemoryBytes);
    }
}
