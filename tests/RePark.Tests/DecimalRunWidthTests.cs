using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void CompactCountsWidenAt256InInitialAndConsolidatedRuns(int fullRuns)
    {
        const int size = 768;
        var options = SpillOptions with { MaxStateRows = size, BatchSize = 113 };
        long Run(int nonNull)
        {
            // Keep the same keys, row counts and sums. Only the number of
            // non-null zeros changes. Eight full runs force a carry whose
            // count can exceed a byte even though every input fits.
            int copies = 256 / fullRuns;
            var rows = new (long? A, long? B, Int128? Value)[fullRuns * size + 2];
            for (int i = 0; i < fullRuns * size; i++)
            {
                int slot = i % size;
                rows[i] = slot < copies
                    ? (null, null, i / size * copies + slot < nonNull ? 0 : null)
                    : (slot, null, slot == copies ? null : -slot);
            }
            rows[^2] = (null, null, 7);
            rows[^1] = (copies, null, null);
            Write(true, false, rows);
            QueryMetrics? metrics = null;
            var reference = SumCount(options with { BatchDecimalExpressions = false }, _ => { }, countFirst: true);
            var candidate = SumCount(options, m => metrics = m, countFirst: true);
            Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
            var actual = Read(candidate);
            Assert.Equal(Read(reference), actual);
            Assert.Equal($"|{nonNull + 1}|7", actual[0]);
            Assert.Equal($"{copies}|0|", actual[1]);
            Assert.Equal(fullRuns == 8 ? 10 : 2, metrics!.SpillRuns);
            AssertCleanSpill(metrics);
            return metrics.SpillBytesWritten;
        }

        Assert.True(Run(255) < Run(256));
    }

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
    [InlineData(true, 71, 80)]   // 3 levels: [6, 0, 1] + tail = 8 == FanIn -> direct 3-level merge skipping empty level 1
    [InlineData(true, 72, 82)]   // 3 levels: [7, 0, 1] + tail = 9 > FanIn -> consolidates level 0, skips empty level 1, merges 2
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

    [Fact]
    public void DynamicPageSizingAdaptsWhenUpstreamJoinReservesMemoryDuringRead()
    {
        // Build an upstream cross join over a 1-row slice of a ~9.5 MiB Arrow batch
        // so it reserves >90% of MaxMemoryBytes on first pull while feeding a spilling
        // Decimal128(38,2) SUM+COUNT aggregation (Precision > 28 skips AggregateInputSample,
        // so DecimalGroupRuns starts with the full 10 MiB). Frozen spillRows=2048 would
        // exceed the remaining ~500 KiB during the 8-way carry.
        string rightPath = path + ".right.arrows";
        try
        {
            var rightSchema = new Apache.Arrow.Schema(
            [
                new Apache.Arrow.Field("k", Apache.Arrow.Types.Int64Type.Default, false),
                new Apache.Arrow.Field("pad", Apache.Arrow.Types.StringType.Default, false)
            ], null);
            const int dimRows = 4930;
            var pad = new string('x', 2048);
            var rk = new Apache.Arrow.Int64Array.Builder();
            var rp = new Apache.Arrow.StringArray.Builder();
            rk.Append(0);
            rp.Append("x");
            for (int i = 1; i < dimRows; i++) { rk.Append(1); rp.Append(pad); }
            using (var stream = File.Create(rightPath))
            using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(stream, rightSchema))
            using (var batch = new Apache.Arrow.RecordBatch(rightSchema, [rk.Build(), rp.Build()], dimRows))
            {
                writer.WriteStart();
                writer.WriteRecordBatch(batch);
                writer.WriteEnd();
            }

            // 10+ runs trigger an 8-way carry during input.Read() while the upstream
            // cross join retains >90% of the 10 MiB budget.
            const int factRows = 22000;
            var rows = new (long? A, long? B, Int128? Value)[factRows];
            for (int i = 0; i < factRows; i++)
                rows[i] = (i % 2200, null, (i % 7) - 3);
            Write(true, false, rows);

            var options = SpillOptions with
            {
                BatchSize = 8192,
                MaxStateRows = 4096,
                MaxMemoryBytes = 10L << 20,
                AdaptiveAggregation = false,
                ReorderJoins = false
            };
            var sources = new Dictionary<string, string> { ["t"] = path, ["d"] = rightPath };
            const string sql =
                "SELECT t.a, SUM(t.v) AS s, COUNT(t.v) AS n FROM t " +
                "CROSS JOIN (SELECT k, pad FROM d WHERE k = 0) s " +
                "WHERE t.v IS NOT NULL OR s.pad <> '' GROUP BY t.a";
            var plan = System.Text.Json.JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
            QueryMetrics? metrics = null;
            var reference = QueryEngine.Bind(plan, sources,
                options with { BatchDecimalExpressions = false, MaxMemoryBytes = 16L << 20 }, _ => { });
            var candidate = QueryEngine.Bind(plan, sources, options, m => metrics = m);
            Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
            Assert.Equal(Read(reference), Read(candidate));
            Assert.True(metrics!.SpillRuns >= 9, $"SpillRuns={metrics.SpillRuns}, PeakMemoryBytes={metrics.PeakMemoryBytes}");
            Assert.True(metrics.PeakMemoryBytes > (options.MaxMemoryBytes * 95 / 100),
                $"SpillRuns={metrics.SpillRuns}, PeakMemoryBytes={metrics.PeakMemoryBytes}");
            AssertCleanSpill(metrics, options.MaxMemoryBytes);
        }
        finally
        {
            if (File.Exists(rightPath)) File.Delete(rightPath);
        }
    }
}
