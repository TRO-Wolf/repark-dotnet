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
    [InlineData(true)]
    [InlineData(false)]
    public void FullRangeRunsPackContiguousBucketsAndLongGaps(bool contiguous)
    {
        // Exercise target == source bucket throughout a full map, then
        // an empty null bucket and gaps near the four-times range limit.
        var rows = new (long? A, long? B, Int128? Value)[3 * 1024];
        for (int i = 0; i < rows.Length; i++)
        {
            int k = (i * 359 + i / 1024) % 1024;
            long? key = contiguous && k == 0 ? null : long.MinValue + k * (contiguous ? 1L : 4L);
            rows[i] = (key, null, k % 13 == 0 ? null : i / 1024 - 1);
        }
        Write(true, false, rows);
        var options = SpillOptions with { BatchSize = 127, MaxStateRows = 1024 };
        QueryMetrics? metrics = null;
        var expected = Read(SumCount(options with { BatchDecimalExpressions = false }, _ => { }));
        var actual = Read(SumCount(options, m => metrics = m));
        Assert.Equal(1024, actual.Count);
        Assert.Equal(expected, actual);
        Assert.True(metrics!.SpillRuns >= 2);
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RefilledDenseBufferFinishesInOrderAndOnlySpillsWhenNeeded(bool extraKeys)
    {
        // Multiple full buffers collapse to the same keys. Both subtotal
        // cancellation and null counts span refills and input batches.
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int pass = 0; pass < 8; pass++)
            for (int i = 0; i < 512; i++)
            {
                int key = (i * 357 + pass) % 512;
                rows.Add(key switch
                {
                    0 => (null, null, null),
                    1 => (-1, null, pass < 4 ? Wide : -Wide),
                    _ => (key, null, pass % 2 == 0 ? null : pass)
                });
            }
        if (extraKeys)
            for (int i = 0; i < 513; i++) rows.Add((512 + i, null, i));
        Write(true, false, rows.ToArray());
        var options = SpillOptions with { BatchSize = 73, MaxStateRows = 1024 };
        QueryMetrics? metrics = null;
        var reference = SumCount(options with { BatchDecimalExpressions = false }, _ => { });
        var result = SumCount(options, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, result.Schema));
        var actual = Read(result);
        Assert.Equal(Read(reference), actual);
        Assert.Equal("||0", actual[0]);
        Assert.Equal("-1|0|8", actual[1]);
        Assert.Equal("2|16|4", actual[2]);
        Assert.Equal(extraKeys ? 2 : 0, metrics!.SpillRuns);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(long.MinValue)]
    [InlineData(-750L)]
    [InlineData(long.MaxValue - 1534)]
    public void DenseRefillReusesPositionsForLateKeysAndDuplicates(long start)
    {
        // A full 1,024-row buffer shrinks to 768 groups. Adding 96 more
        // distinct keys exceeds the refill threshold on a second raw pass,
        // but the position map can keep updating the same 864 groups.
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int i = 0; i < 1024; i++)
            rows.Add((i % 768 == 0 ? null : start + 2 * (i % 768), null, i % 5 == 0 ? null : i));
        for (int i = 0; i < 4096; i++)
            rows.Add((start + 2 * (i % 96) + 1, null, i % 7 == 0 ? null : -i));
        rows.Add((null, null, 33));
        rows.Add((start, null, 42)); // Just below the first observed key.
        Write(true, false, rows.ToArray());

        var options = SpillOptions with { BatchSize = 61, MaxStateRows = 1024 };
        QueryMetrics? metrics = null;
        var ordinary = SumCount(options with { BatchDecimalExpressions = false }, _ => { });
        var optimized = SumCount(options with { MaxSpillBytes = 1 }, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(ordinary.Schema, optimized.Schema));
        var result = Read(optimized);
        Assert.Equal(Read(ordinary), result);
        Assert.Equal(865, result.Count);
        Assert.Equal(0, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(0, 0)]
    [InlineData(0, 1)]
    [InlineData(0, 8192)]
    [InlineData(256, 0)]
    [InlineData(1024, 0)]
    public void DenseRefillHandsBackItsTailForNewKeysAndMergesFullRuns(int duplicates, int extra)
    {
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int i = 0; i < 1024; i++) rows.Add((2 * (i % 768), null, i));
        // Every 256 repeats the original buffer could compact to 768
        // groups again, leaving room for another 256 distinct keys.
        for (int i = 0; i < duplicates; i++) rows.Add((2 * (i % 768), null, i));
        // The map reaches its capacity before all 256 free slots have
        // been used. Give them back without prematurely writing a run.
        for (int i = 0; i < 256; i++) rows.Add((2 * i + 1, null, -i));
        for (int i = 0; i < extra; i++)
        {
            int row = i % 1536;
            int key = row < 1024 ? 2 * (row % 768) : 2 * ((row - 1024) % 256) + 1;
            rows.Add((key, null, i % 5 == 0 ? null : i));
        }
        Write(false, false, rows.ToArray());
        var options = SpillOptions with { MaxStateRows = 1024, BatchSize = 47 };
        QueryMetrics? metrics = null;
        var ordinary = SumCount(options with { BatchDecimalExpressions = false }, _ => { }, countFirst: true);
        if (extra == 0) options = options with { MaxSpillBytes = 1 };
        var optimized = SumCount(options, m => metrics = m, countFirst: true);
        Assert.Equal(Read(ordinary), Read(optimized));
        Assert.Equal(extra > 0, metrics!.SpillRuns > 0);
        AssertCleanSpill(metrics);
    }

    [Fact]
    public void RefilledRangeCannotWrapFromMaximumToMinimumKey()
    {
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int i = 0; i < 1500; i++) rows.Add((long.MaxValue - i % 700, null, i));
        rows.Add((long.MinValue, null, 1));
        rows.Add((long.MinValue + 1, null, null));
        rows.Add((long.MaxValue, null, -10));
        Write(true, false, rows.ToArray());
        var options = SpillOptions with { BatchSize = 39, MaxStateRows = 1024 };
        QueryMetrics? metrics = null;
        var result = Read(SumCount(options, m => metrics = m));
        Assert.Equal(Read(SumCount(options with { BatchDecimalExpressions = false }, _ => { })), result);
        Assert.Equal($"{long.MinValue}|1|1", result[0]);
        Assert.Equal(0, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Fact]
    public void RefilledRangeReleasesItsIndexAcrossCarriesAndHonorsSpillLimit()
    {
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int pass = 0; pass < 12; pass++)
        {
            for (int i = 0; i < 2048; i++) rows.Add((2 * (i % 701), null, i));
            for (int i = 0; i < 701; i++) rows.Add((2 * i + 1, null, i % 7 == 0 ? null : -i));
        }
        Write(false, false, rows.ToArray());
        var options = SpillOptions with { BatchSize = 113, MaxStateRows = 1024 };
        QueryMetrics? metrics = null;
        var result = Read(SumCount(options, m => metrics = m));
        Assert.Equal(Read(SumCount(options with { BatchDecimalExpressions = false }, _ => { })), result);
        Assert.Equal(1402, result.Count);
        Assert.True(metrics!.SpillRuns > 8);
        AssertCleanSpill(metrics);

        var tight = options with { MaxSpillBytes = metrics.PeakSpillBytes - 1 };
        Assert.Throws<StateLimitException>(() => Read(SumCount(tight, m => metrics = m)));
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
    [InlineData(false, 1)]
    [InlineData(true, -1)]
    public void CompactPartialsWidenBeforeAddingAndPreserveMissingKeys(bool countFirst, int sign)
    {
        // Eight runs of Int32 partials overflow that width in the first carry.
        // A separate Int64 run forces the next carry past Int64, then cancels.
        const int size = 64;
        var rows = new (long? A, long? B, Int128? Value)[64 * size + 3];
        long edge = sign > 0 ? int.MaxValue : int.MinValue;
        for (int run = 0; run < 64; run++)
        {
            int offset = run * size;
            rows[offset] = (1, null, run < 8 ? edge : run == 8 ? sign * long.MaxValue : null);
            rows[offset + 1] = (2 + run, null, -sign * 11);
            rows[offset + 2] = (100, null, null);
        }
        rows[^3] = (1, null, -sign * long.MaxValue);
        rows[^2] = (null, null, 42);
        rows[^1] = (100, null, null);
        Write(true, false, rows);
        QueryMetrics? metrics = null;
        var expected = SumCount(SpillOptions with { BatchDecimalExpressions = false }, _ => { }, countFirst);
        var actual = SumCount(SpillOptions, m => metrics = m, countFirst);
        Assert.True(QueryEngine.SchemaMatches(expected.Schema, actual.Schema));
        Assert.Equal(Read(expected), Read(actual));
        Assert.True(metrics!.SpillRuns > 64);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CompactCountWindowsPreserveSparseTailsAndPartialPages(bool countFirst)
    {
        const int size = 4096;
        // A full carry spans several IPC pages. The sparse tail switches to
        // head comparisons with completed groups still in the output page.
        var rows = Enumerable.Range(0, size * 9).Select(i =>
        {
            int slot = i % size;
            long key = slot < 3100 ? (long)int.MinValue + slot : int.MaxValue - (size - 1L - slot) * 8192;
            Int128? amount = slot % 17 == 0 || i / size == 5 ? null : slot % 2 == 0 ? int.MaxValue : int.MinValue;
            return ((long?)key, (long?)null, amount);
        }).ToArray();
        Write(true, false, rows);
        var options = SpillOptions with { BatchSize = 1537, MaxStateRows = size, MaxMemoryBytes = 32 << 20 };
        QueryMetrics? metrics = null;
        var expected = SumCount(options with { BatchDecimalExpressions = false }, _ => { }, countFirst);
        var actual = SumCount(options, m => metrics = m, countFirst);
        Assert.True(QueryEngine.SchemaMatches(expected.Schema, actual.Schema));
        Assert.Equal(Read(expected), Read(actual));
        Assert.Equal(10, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CompactPagesMergeByteAndIntCountsWithIndependentNulls(bool countFirst)
    {
        // Alternate 255 and 256 non-null amounts for the null key. Each
        // private run also has all-null sums, zeros and a short last page.
        const int size = 767;
        var rows = new (long? A, long? B, Int128? Value)[3 * size];
        for (int i = 0; i < rows.Length; i++)
        {
            int slot = i % size;
            rows[i] = slot < 255 + (i / size % 2) ? (null, null, -1)
                : (slot, null, slot % 9 == 0 ? null : slot % 5 - 2);
        }
        Write(true, false, rows);
        var options = SpillOptions with { BatchSize = 73, MaxStateRows = size, MaxMemoryBytes = 32 << 20 };
        QueryMetrics? metrics = null;
        var expected = SumCount(options with { BatchDecimalExpressions = false }, _ => { }, countFirst);
        var candidate = SumCount(options, m => metrics = m, countFirst);
        Assert.True(QueryEngine.SchemaMatches(expected.Schema, candidate.Schema));
        var actual = Read(candidate);
        Assert.Equal(Read(expected), actual);
        Assert.Equal(countFirst ? "|766|-766" : "|-766|766", actual[0]);
        Assert.Contains(countFirst ? "261|0|" : "261||0", actual);
        Assert.Contains(countFirst ? "257|3|0" : "257|0|3", actual);
        Assert.Equal(3, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Fact]
    public void CompactCountsReduceSpillEvenAcrossConsolidation()
    {
        const int size = 2048;
        var options = SpillOptions with { BatchSize = size, MaxStateRows = size, MaxMemoryBytes = 32 << 20 };
        long Run(long value)
        {
            var rows = Enumerable.Range(0, size * 9)
                .Select(i => ((long?)(i % size), (long?)null, (Int128?)value)).ToArray();
            Write(false, false, rows);
            QueryMetrics? metrics = null;
            var result = Read(SumCount(options, m => metrics = m));
            Assert.Equal(size, result.Count);
            Assert.Equal($"0|{9 * value}|9", result[0]);
            Assert.Equal(10, metrics!.SpillRuns);
            AssertCleanSpill(metrics);
            return metrics.SpillBytesWritten;
        }
        Assert.True(Run(1) < Run((long)int.MaxValue + 1));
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

    [Fact]
    public void RefillIndexEarlyExitAndSlicedInputBatchesPreserveExactResults()
    {
        // A 1024-row buffer with key span 3500 (< 4 * 1024) compacts to 700 distinct keys
        // (<= 819 refillLimit), but the position map needs ~3566 ints (~300 GroupSum slots),
        // leaving limit (~724) <= refillLimit (819) so RefillIndex.Initialize exits early and
        // falls back to ordinary appending on subsequent rows (fed through a slicing filter).
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int pass = 0; pass < 3; pass++)
        {
            // Prefix rows dropped by WHERE b > 0 produce Offset != 0 sliced Arrow batches.
            for (int skip = 0; skip < 19; skip++) rows.Add((skip, 0, 999));
            for (int i = 0; i < 1024; i++)
            {
                long? key = i switch
                {
                    0 => null,
                    1 => 0,
                    2 => 3500,
                    _ => (i % 697) * 5
                };
                rows.Add((key, 1, i % 13 == 0 ? null : (pass % 2 == 0 ? i : -i)));
            }
        }
        Write(true, false, rows.ToArray());
        var options = SpillOptions with { BatchSize = 311, MaxStateRows = 1024 };
        const string sql = "SELECT a, SUM(v) AS s, COUNT(v) AS n FROM t WHERE b > 0 GROUP BY a";
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        var sources = new Dictionary<string, string> { ["t"] = path };
        QueryMetrics? metrics = null;
        var reference = QueryEngine.Bind(plan, sources, options with { BatchDecimalExpressions = false }, _ => { });
        var candidate = QueryEngine.Bind(plan, sources, options, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        Assert.Equal(Read(reference), Read(candidate));
        AssertCleanSpill(metrics!);
    }
}
