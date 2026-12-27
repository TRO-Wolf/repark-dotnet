using System.Text.Json;
using Apache.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    private Relation SumCount(EngineOptions options, Action<QueryMetrics> completed, bool countFirst = false,
        string count = "COUNT(v)")
    {
        string metrics = countFirst ? $"{count} AS n, SUM(v) AS s" : $"SUM(v) AS s, {count} AS n";
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            $"SELECT a,{metrics} FROM t GROUP BY a")), new Dictionary<string, string> { ["t"] = path },
            options, completed);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void MatchingCountSurvivesWideCarryNullsAndBothOutputOrders(bool wide, bool countFirst)
    {
        long edge = wide ? long.MinValue : int.MinValue;
        var rows = new (long? A, long? B, Int128? Value)[9 * 64];
        for (int i = 0; i < rows.Length; i++)
        {
            int key = i % 64;
            rows[i] = key switch
            {
                0 => (null, 4, null),
                1 => (edge, 4, (i / 64) switch { 0 or 1 => Wide, 7 or 8 => -Wide, _ => 1 }),
                2 => (0, 4, i < 8 * 64 ? null : 0),
                _ => (key, null, i % 3 == 0 ? null : -i)
            };
        }
        Write(wide, false, rows);
        QueryMetrics? metrics = null;
        var baseline = SumCount(SpillOptions with { BatchDecimalExpressions = false }, _ => { }, countFirst);
        var candidate = SumCount(SpillOptions, x => metrics = x, countFirst);
        Assert.True(QueryEngine.SchemaMatches(baseline.Schema, candidate.Schema));
        var actual = Read(candidate);
        Assert.Equal(10, metrics!.SpillRuns); // Eight input runs, their carry and the final run.
        Assert.Equal(0, metrics.OrderedPairDecimalRows);
        AssertCleanSpill(metrics);
        Assert.Equal(countFirst ? "|0|" : "||0", actual[0]);
        Assert.Equal(countFirst ? $"{edge}|9|5" : $"{edge}|5|9", actual[1]);
        Assert.Equal(countFirst ? "0|1|0" : "0|0|1", actual[2]);
        Assert.Equal(Read(baseline), actual);

        var small = SpillOptions with { MaxSpillBytes = metrics.PeakSpillBytes - 1 };
        Assert.Throws<StateLimitException>(() => Read(SumCount(small, x => metrics = x, countFirst)));
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(false, -1024L)]
    [InlineData(true, long.MinValue)]
    [InlineData(true, long.MaxValue - 2048)]
    public void DenseRunsOrderNullableKeysAndCarryTotalsAcrossPageBoundaries(bool wide, long start)
    {
        // Each run has gaps, duplicate keys and a different order. Eight
        // full runs combine before the shorter, partly disjoint final run.
        var rows = new (long? A, long? B, Int128? Value)[8 * 1024 + 719];
        for (int i = 0; i < rows.Length; i++)
        {
            int run = i / 1024;
            int key = (i * 397 + run * 53) % 859;
            rows[i] = i % 67 == 0 ? (null, null, null)
                : (start + key * 2 + run % 2, null, key % 17 == 0 ? null : i % 513 - 256);
        }
        Write(wide, false, rows);

        var options = SpillOptions with { BatchSize = 73, MaxStateRows = 1024 };
        QueryMetrics? metrics = null;
        var reference = SumCount(options with { BatchDecimalExpressions = false }, _ => { });
        var result = SumCount(options, x => metrics = x);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, result.Schema));
        Assert.Equal(Read(reference), Read(result));
        Assert.Equal(10, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Fact]
    public void DenseThenSparseAndAllNullRunsKeepFullSignedKeyRange()
    {
        var rows = new (long? A, long? B, Int128? Value)[3 * 1024];
        for (int i = 0; i < 1024; i++)
        {
            rows[i] = (i % 5, null, i);
            rows[1024 + i] = (i % 2 == 0 ? long.MinValue : long.MaxValue, null, -i);
            rows[2048 + i] = (null, null, i % 2 == 0 ? null : 1);
        }
        Write(true, false, rows);

        var options = SpillOptions with { BatchSize = 41, MaxStateRows = 1024 };
        QueryMetrics? metrics = null;
        var reference = SumCount(options with { BatchDecimalExpressions = false }, _ => { }, countFirst: true);
        var candidate = SumCount(options, x => metrics = x, countFirst: true);
        Assert.Equal(Read(reference), Read(candidate));
        Assert.Equal(3, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData("COUNT(*)")]
    [InlineData("COUNT(b)")]
    public void OtherCountsKeepTheirOwnValidity(string count)
    {
        Write(false, false, [(1, 7, null), (1, null, 1), (1, 42, null), (2, 3, null)]);
        Assert.Equal(Read(SumCount(SpillOptions with { BatchDecimalExpressions = false }, _ => { }, count: count)),
            Read(SumCount(SpillOptions, _ => { }, count: count)));
    }

    [Fact]
    public void MatchingCountChecksFinalPrecisionAndReleasesReadersAfterCancellation()
    {
        var rows = new (long? A, long? B, Int128? Value)[135];
        for (int i = 0; i < rows.Length; i++) rows[i] = (i, 0, i);
        rows[0] = (0, 0, Wide);
        rows[^1] = (0, 0, 1);
        Write(true, false, rows);
        QueryMetrics? metrics = null;
        Assert.Throws<OverflowException>(() => Read(SumCount(SpillOptions, x => metrics = x)));
        Assert.True(metrics!.SpillRuns > 0);
        AssertCleanSpill(metrics);

        rows[^1] = (0, 0, -Wide);
        Write(true, false, rows);
        using var cancel = new CancellationTokenSource();
        using var reader = SumCount(SpillOptions, x => metrics = x).Read(cancel.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        cancel.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        reader.Dispose();
        AssertCleanSpill(metrics);
        Assert.Equal(2, ((Int64Array)first.Column(2)).GetValue(0));
        Assert.Equal((Int128)0, DecimalMath.Read((Decimal128Array)first.Column(1), 0));
    }
}
