using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void DensePairOrderMatchesGeneralSortAcrossMerges(bool wideLeft, bool wideRight)
    {
        const int size = 1103;
        long left = wideLeft ? long.MinValue : -23;
        long right = wideRight ? long.MaxValue : 17;
        var rows = new (long? A, long? B, Int128? Value)[9 * size + 3];
        for (int i = 0; i < rows.Length; i++)
        {
            int key = (i * 727) % 803;
            rows[i] = (left + key % 47, right - key / 47, key % 19 == 0 ? null : i - 5000);
        }
        // The first run exceeds Int128 for this pair. Only the last, short
        // run brings the exact sum back into the output type's range.
        rows[1] = rows[2] = (left, right, Wide);
        rows[^3] = rows[^2] = (left, right, -Wide);
        rows[^1] = (left, right, 7);
        Write(wideLeft, wideRight, rows);
        var options = SpillOptions with { MaxStateRows = size, BatchSize = 197 };
        QueryMetrics? metrics = null;
        var ordinary = Bind(options with { BatchDecimalExpressions = false }, _ => { });
        var actual = Bind(options, x => metrics = x);
        Assert.True(QueryEngine.SchemaMatches(ordinary.Schema, actual.Schema));
        var expected = Read(ordinary);
        Assert.Contains($"{left}|{right}|7", expected);
        Assert.Equal(expected, Read(actual));
        Assert.Equal(rows.Length, metrics!.OrderedPairDecimalRows);
        Assert.True(metrics.PairDecimalCombinedRows > 0);
        Assert.True(metrics.SpillRuns > 8);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void LargePairBuffersKeepNullAndFullWidthKeysInOrder(bool nullable)
    {
        const int size = 1024;
        var rows = new (long? A, long? B, Int128? Value)[size];
        for (int i = 0; i < size; i++)
            rows[i] = (i % 7, i % 5, i);
        rows[^2] = nullable ? (null, 0, 31) : (0, long.MinValue, 31);
        rows[^1] = nullable ? (0, null, 47) : (0, long.MaxValue, 47);
        Write(true, true, rows);
        var options = SpillOptions with { MaxStateRows = size };
        QueryMetrics? metrics = null;
        var ordinary = Bind(options with { BatchDecimalExpressions = false }, _ => { });
        var actual = Bind(options, x => metrics = x);
        Assert.Equal(Read(ordinary), Read(actual));
        Assert.Equal(size, metrics!.OrderedPairDecimalRows);
        Assert.Equal(0, metrics.SpillRuns);
        AssertCleanSpill(metrics);
    }
}
