using System.Buffers.Binary;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace RePark.Tests;

public sealed class CompactStringGroupingTests(ITestOutputHelper output) : IDisposable
{
    private static readonly Decimal128Type AmountType = new(38, 2);
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-compact-groups-");
    private string Input => Path.Combine(root.FullName, "input.arrows");
    private string Spill => Path.Combine(root.FullName, "spill");
    private EngineOptions Options => new(BatchSize: 31, MaxStateRows: 1024, MaxMemoryBytes: 2 * 1024 * 1024,
        SpillDirectory: Spill, MaxSpillBytes: 32 * 1024 * 1024);
    private const string Query = """
        SELECT k1,k2,sum(amount) AS s,avg(amount) AS a,count(*) AS n,count(amount) AS p,
            sum(floating) AS f FROM t GROUP BY k1,k2
        """;
    private sealed record Row(byte[]? First, byte[]? Second, Int128? Amount, double Floating = 0, long Number = 0);
    private sealed record Result(string? First, string? Second, Int128? Sum, Int128? Avg, long Count,
        long Present, long FloatingBits);
    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    [Theory]
    [InlineData(3)]
    [InlineData(31)]
    public void ShortKeysMatchDecodedFallbackAcrossSlicesNullsAndDecimalWidening(int batchSize)
    {
        byte[]?[] keys = [Bytes("A"), Bytes(""), null, Bytes("\0"), Bytes("A\0"), Bytes("12345678"),
            Bytes("123456789"), Bytes("é"), [0xff], [0xfe], Bytes("abc"), Bytes("abcd"), Bytes("abcde"),
            Bytes("abcdef"), Bytes("abcdefg")];
        Int128 wide = Int128.Parse("90000000000000000000000000000000000000");
        Int128?[] terms = [wide, wide, -wide, -wide, 123, null];
        double[] floating = [1e16, 1, -1e16, -0.0, 2, 3];
        var rows = Enumerable.Range(0, 20).SelectMany(_ => terms.SelectMany((amount, term) =>
            keys.Select((key, i) => new Row(key, i >= 8 ? Bytes("F") : i % 3 == 0 ? null : Bytes(i % 2 == 0 ? "F" : "O"),
                i == 2 ? null : amount, floating[term])))).ToArray();
        Write(rows, split: 37);
        QueryMetrics? baseline = null, compact = null;
        var expected = Read(Bind(Query, Options with { BatchSize = batchSize, CompactStringGroups = false }, m => baseline = m));
        var actual = Read(Bind(Query, Options with { BatchSize = batchSize }, m => compact = m));
        Assert.Equal(expected, actual);
        // Distinct invalid bytes both decode to the same replacement string.
        Assert.Single(actual, r => r.First == "�" && r.Second == "F");
        Assert.True(compact!.CompactStringGroupHits > 0);
        Assert.True(compact.CompactStringGroupMisses > 0);
        long eligible = rows.LongCount(r => IsShortAscii(r.First) && IsShortAscii(r.Second));
        Assert.Equal(eligible, compact.CompactStringGroupHits + compact.CompactStringGroupMisses);
        Assert.Equal(0, baseline!.CompactStringGroupHits);
        Assert.Equal(0, baseline.CompactStringGroupMisses);
        Assert.Equal(rows.Length, compact.AggregateResidentRows);
        Assert.Equal(0, compact.AggregateBoundInputRows); // SUM(floating) uses the generic loop.
        Assert.Equal(0, compact.AggregateOverflowRows);
        AssertClean(compact);

        // The same accelerator also supports a single nullable string key.
        const string single = "SELECT k1,sum(amount) AS s FROM t GROUP BY k1";
        Assert.Equal(ConsumeValues(Bind(single, Options with { CompactStringGroups = false })),
            ConsumeValues(Bind(single, Options)));
    }

    [Theory]
    [InlineData(3)]
    [InlineData(11)]
    public void BoundDecimalInputsPreserveWideTotalsAndFinalPrecision(int batchSize)
    {
        const string sql = """
            SELECT k1,avg(amount) AS a,sum(amount) AS s,count(amount) AS p,count(*) AS n
            FROM t GROUP BY k1
            """;
        Int128 wide = Int128.Parse("90000000000000000000000000000000000000");
        Int128[] terms = [wide, wide, -wide, -wide, 125, -2];
        var keys = new byte[]?[] { Bytes("A"), Bytes("B"), null };
        Row[] rows = terms.SelectMany(term => keys.Select(key => new Row(key, null, term))).ToArray();
        Write(rows, split: 13);
        QueryMetrics? metrics = null;
        var options = Options with { BatchSize = batchSize };
        var expected = ConsumeValues(Bind(sql, options with { FuseMultiAggregate = false }, m => metrics = m));
        Assert.Equal(0, metrics!.AggregateBoundInputRows);
        AssertClean(metrics);
        Assert.Equal(expected, ConsumeValues(Bind(sql, options, m => metrics = m)));
        Assert.True(metrics.AggregateBoundInputRows > 0);
        Assert.All(expected, row =>
        {
            Assert.Equal((Int128)123, row[2]);
            Assert.Equal(6L, row[3]);
            Assert.Equal(6L, row[4]);
        });
        AssertClean(metrics);
        var tight = options with { MaxMemoryBytes = 128 << 10 };
        Assert.Equal(expected, ConsumeValues(Bind(sql, tight, m => metrics = m)));
        Assert.Equal(0, metrics.AggregateBoundInputRows);
        AssertClean(metrics);

        Write([new Row(Bytes("A"), null, wide), new Row(Bytes("A"), null, wide)], split: 1);
        Assert.Throws<OverflowException>(() => ConsumeValues(Bind(sql, options, m => metrics = m)));
        AssertClean(metrics);
    }

    [Fact]
    public void FrozenAdmissionCachesOverflowWithoutDuplicatingOrReorderingGroups()
    {
        var rows = new List<Row> { new(Bytes("A"), Bytes("F"), 1), new(Bytes("B"), Bytes("O"), 2) };
        for (int i = 0; i < 1200; i++)
        {
            string key = (i % 83).ToString();
            rows.Add(new(Bytes(key), i % 7 == 0 ? null : Bytes("F"), i % 11 == 0 ? null : i,
                (i % 3) switch { 0 => 1e16, 1 => 1, _ => -1e16 }));
            if (i % 5 == 0) rows.Add(new(Bytes("A"), Bytes("F"), -1));
        }
        rows.AddRange(Enumerable.Repeat(new Row(Bytes("overflow"), Bytes("O"), 7), 50));
        Write(rows.ToArray(), split: 53);
        var options = Options with { MaxStateRows = 32, BatchSize = 17 };
        QueryMetrics? baseline = null, compact = null;
        Assert.Equal(Read(Bind(Query, options with { CompactStringGroups = false }, m => baseline = m)),
            Read(Bind(Query, options, m => compact = m)));
        Assert.Equal(2, compact!.AggregateResidentGroups);
        Assert.Equal(baseline!.AggregateResidentRows, compact.AggregateResidentRows);
        Assert.Equal(baseline.AggregateOverflowRows, compact.AggregateOverflowRows);
        Assert.Equal(rows.Count, compact.AggregateResidentRows + compact.AggregateOverflowRows);
        Assert.True(compact.CompactStringGroupHits > 50);
        Assert.True(compact.SpillRuns > 0);
        Assert.InRange(compact.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        AssertClean(compact);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CompositeRunsRespectAllKeysAcrossOverflowAndSlicedBatches(bool spill)
    {
        const string sql = """
            SELECT number,k1,k2,sum(amount) AS s FROM t GROUP BY number,k1,k2
            ORDER BY number,k1,k2
            """;
        var wide = Int128.Parse("90000000000000000000000000000000000000");
        byte[] a = Bytes("A"), b = Bytes("B"), utf8 = Bytes("é"), empty = [];
        var rows = new List<Row> { new(a, utf8, 1), new(a, null, null) };
        for (int i = 0; i < 29; i++)
        {
            rows.AddRange([new(b, utf8, wide), new(b, utf8, wide), new(b, utf8, -wide),
                new(b, utf8, -wide), new(b, utf8, 3), new(b, utf8, null), new(a, utf8, -1),
                new(a, null, null), new(b, empty, 9), new(b, empty, 11), new(b, empty, 13, Number: 1)]);
        }
        Write(rows.ToArray(), split: 71);
        var options = Options with { SpillDirectory = spill ? Spill : null, MaxStateRows = 32, BatchSize = 23 };
        QueryMetrics? baseline = null, actual = null;
        var reference = Bind(sql, options with { CompactStringGroups = false }, m => baseline = m);
        var candidate = Bind(sql, options, m => actual = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        var expected = ConsumeValues(reference);
        Assert.Equal(expected, ConsumeValues(candidate));
        Assert.Equal(5, expected.Length);
        Assert.Contains(expected, row => Equals(row[0], 0L) && Equals(row[1], "B") &&
            Equals(row[2], "é") && Equals(row[3], (Int128)87));
        Assert.Contains(expected, row => Equals(row[0], 0L) && Equals(row[1], "A") &&
            row[2] is null && row[3] is null);
        if (spill)
        {
            Assert.Equal(2, actual!.AggregateResidentGroups);
            Assert.Equal(rows.Count - 60, actual.AggregateOverflowRows);
            Assert.Equal(baseline!.AggregateResidentRows, actual.AggregateResidentRows);
            Assert.Equal(baseline.AggregateOverflowRows, actual.AggregateOverflowRows);
            Assert.True(actual.SpillRuns > 0);
        }
        AssertClean(actual);
    }

    [Fact]
    public void OptionalCacheFallsBackOnTightBudgetsAndUnsupportedShapes()
    {
        Write(Enumerable.Repeat(new Row(Bytes("A"), Bytes("F"), 7), 30).ToArray());
        QueryMetrics? compact = null;
        var tight = Options with { MaxMemoryBytes = 128 * 1024 };
        Assert.Equal(Read(Bind(Query, tight with { CompactStringGroups = false })),
            Read(Bind(Query, tight, m => compact = m)));
        Assert.Equal(0, compact!.CompactStringGroupHits + compact.CompactStringGroupMisses);
        AssertClean(compact);
        foreach (var options in new[] { Options with { AdaptiveAggregation = false }, Options with { SpillDirectory = null } })
        {
            Read(Bind(Query, options, m => compact = m));
            Assert.Equal(0, compact!.CompactStringGroupHits + compact.CompactStringGroupMisses);
            AssertClean(compact);
        }
        ConsumeValues(Bind("SELECT k1,k2,number,count(*) AS n FROM t GROUP BY k1,k2,number", Options, m => compact = m));
        Assert.Equal(0, compact!.CompactStringGroupHits + compact.CompactStringGroupMisses);
        ConsumeValues(Bind("SELECT k1,number,count(*) AS n FROM t GROUP BY k1,number", Options, m => compact = m));
        Assert.Equal(0, compact!.CompactStringGroupHits + compact.CompactStringGroupMisses);
    }

    private const string Filtered = """
        SELECT k1,k2,SUM(amount) AS s,SUM(amount * 2) AS doubled,
            AVG(amount + 1) AS a,COUNT(amount) AS p,COUNT(*) AS n,AVG(amount) AS mean
        FROM t WHERE number > 0 GROUP BY k1,k2
        """;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void FlagPairsMatchDecodedKeysAcrossSlicesAndMixedWidthPages(bool spill)
    {
        const string sql = """
            SELECT k1,k2,SUM(amount),SUM(amount * (2 - amount)),COUNT(*)
            FROM t WHERE number > 0 GROUP BY k1,k2
            """;
        var rows = Enumerable.Range(0, 769).Select(i => new Row(
            i switch
            {
                280 => Bytes(""), 281 => Bytes("AB"), 405 => null, 612 => [0xfe], 613 => [0xff],
                _ => Bytes(i % 3 == 0 ? "A" : "N")
            }, i == 400 ? Bytes("é") : Bytes(i % 2 == 0 ? "F" : "O"),
            i - 317, Number: i % 13)).ToArray();
        Write(rows, split: 256);
        var options = Options with { BatchSize = 128, SpillDirectory = spill ? Spill : null };
        QueryMetrics? report = null;
        var baseline = Bind(sql, options with { CompactStringGroups = false });
        var actual = Bind(sql, options, m => report = m);
        Assert.True(QueryEngine.SchemaMatches(baseline.Schema, actual.Schema));
        Assert.Equal(ConsumeValues(baseline), ConsumeValues(actual));
        Assert.True(report!.CompactStringGroupHits > 600);
        AssertClean(report);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CollidingFlagPairsKeepSeparateStatesAcrossSelectedSlices(bool spill)
    {
        const string sql = """
            SELECT k1,k2,SUM(amount),AVG(amount),SUM(amount * (2 - amount)),COUNT(*)
            FROM t WHERE number > 0 GROUP BY k1,k2
            """;
        // AF/BQ and RF/AM share hint slots. Repeated runs exercise both
        // collisions and hits without allowing a cached state to cross keys.
        string[] pairs = ["AF", "BQ", "RF", "AM"];
        var rows = Enumerable.Range(0, 1543).Select(i =>
        {
            string pair = pairs[i / 3 % pairs.Length];
            return new Row(Bytes(pair[..1]), Bytes(pair[1..]), i - 771, Number: i % 17);
        }).ToArray();
        Write(rows, split: 257);
        var options = Options with { BatchSize = 128, SpillDirectory = spill ? Spill : null };
        QueryMetrics? report = null;
        var baseline = Bind(sql, options with { CompactStringGroups = false });
        var actual = Bind(sql, options, m => report = m);
        Assert.True(QueryEngine.SchemaMatches(baseline.Schema, actual.Schema));
        var expected = ConsumeValues(baseline);
        Assert.Equal(4, expected.Length);
        Assert.Equal(expected, ConsumeValues(actual));
        Assert.True(report!.CompactStringGroupHits > 800);
        Assert.True(report.CompactStringGroupMisses > 400);
        Assert.Equal(rows.LongCount(row => row.Number > 0), report.FusedAggregateSelectedRows);
        AssertClean(report);
    }

    [Theory]
    [InlineData(0, false, 2_097_152)] // empty
    [InlineData(1, true, 2_097_152)]  // sparse gather
    [InlineData(9, true, 2_097_152)]  // dense, nullable
    [InlineData(9, false, 2_097_152)] // dense, no nulls
    [InlineData(9, false, 32_768)]    // no headroom for positions
    [InlineData(10, false, 2_097_152)] // contiguous slice
    public void SelectedDecimalGroupsMatchGatherOnSlicedBatches(int tenths, bool nullable, long budget)
    {
        var rows = Enumerable.Range(0, 945).Select(i => new Row(i % 5 == 0 ? null : Bytes("A"),
            i % 7 == 0 ? Bytes("é") : Bytes("O"), nullable && i % 3 == 0 ? null : i - 501,
            Number: i % 10 < tenths ? 1 : 0)).ToArray();
        Write(rows, split: 371);
        var options = Options with { SpillDirectory = null, BatchSize = 129, MaxMemoryBytes = budget };
        QueryMetrics? actual = null;
        var reference = Bind(Filtered, options with { FuseFilteredAggregate = false });
        var candidate = Bind(Filtered, options, report => actual = report);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        Assert.Equal(ConsumeValues(reference), ConsumeValues(candidate));
        long selected = rows.LongCount(row => row.Number != 0);
        Assert.Equal(rows.Length, actual!.FusedAggregateInputRows);
        Assert.Equal(selected, actual.FusedAggregateSelectedRows);
        Assert.Equal(selected * 2, actual.BatchDecimalRows);
        if (tenths == 9 && budget == 2_097_152) Assert.True(actual.DenseSelectionRows > 800);
        else Assert.Equal(0, actual.DenseSelectionRows);
        AssertClean(actual);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void FilteredProductsReuseOnlyAnEarlierIdenticalOperand(bool reverse, bool allowSpill)
    {
        const string net = "SUM(amount * (2 - amount)) AS net";
        const string gross = "SUM(amount * (2 - amount) * (1 + amount)) AS gross";
        string metrics = reverse ? $"{gross}, {net}" : $"{net}, {gross}";
        string sql = $"SELECT k1, {metrics}, AVG(amount * (3 - amount)) AS other FROM t WHERE number > 0 GROUP BY k1";
        var rows = Enumerable.Range(0, 537).Select(i => new Row(Bytes(i % 3 == 0 ? "A" : "B"), null,
            i % 11 == 0 ? null : i - 300, Number: i % 9)).ToArray();
        Write(rows, split: 193);
        var options = Options with { SpillDirectory = allowSpill ? Spill : null, BatchSize = 51 };
        QueryMetrics? report = null, scalar = null;
        var reference = Bind(sql, options with { BatchDecimalExpressions = false }, m => scalar = m);
        var actual = Bind(sql, options, m => report = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, actual.Schema));
        Assert.Equal(ConsumeValues(reference), ConsumeValues(actual));
        long selected = rows.LongCount(row => row.Number != 0);
        Assert.Equal(selected * 3, report!.BatchDecimalRows);
        // The fused reduction supports both adjusted products and generic decimal
        // arguments regardless of whether spilling is enabled.
        int products = !reverse ? 3 : 2;
        Assert.Equal(selected * products, report.AdjustedProductRows);
        Assert.Equal(reverse ? 0 : selected, report.ReusedDecimalRows);
        Assert.Equal(0, scalar!.AdjustedProductRows);
        Assert.Equal(0, scalar.ReusedDecimalRows);
        AssertClean(report);
        AssertClean(scalar);
    }

    [Theory]
    [InlineData("SUM(amount * (2 + amount))")]
    [InlineData("SUM(amount + amount)")]
    public void ProductsNeverReuseADifferentOperandOrPartiallySpecialize(string first)
    {
        Write([new(Bytes("a"), null, -20), new(Bytes("b"), null, null), new(Bytes("a"), null, 30)]);
        string sql = $"SELECT k1, {first} AS x, SUM(amount * (2 - amount) * (1 + amount)) AS y FROM t GROUP BY k1";
        QueryMetrics? report = null;
        var actual = Bind(sql, Options, m => report = m);
        var reference = Bind(sql, Options with { BatchDecimalExpressions = false });
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, actual.Schema));
        Assert.Equal(ConsumeValues(reference), ConsumeValues(actual));
        Assert.Equal(0, report!.AdjustedProductRows);
        Assert.Equal(0, report.ReusedDecimalRows);
        AssertClean(report);
    }

    [Fact]
    public void FilteredDecimalsSkipRejectedOverflowAndCleanUpAfterErrors()
    {
        var wide = Int128.Parse("90000000000000000000000000000000000000");
        var rows = Enumerable.Range(0, 128).Select(i => new Row(Bytes("A"), Bytes("F"),
            i == 17 ? wide : 100, Number: i == 17 ? 0 : 1)).ToArray();
        Write(rows);
        var options = Options with { SpillDirectory = null, BatchSize = 128 };
        foreach (bool fuse in new[] { false, true })
        {
            QueryMetrics? report = null;
            var config = options with { FuseFilteredAggregate = fuse };
            var result = Assert.Single(ConsumeValues(Bind(Filtered, config, m => report = m)));
            Assert.Equal((Int128)25400, result[3]);
            Assert.Equal(127L, result[6]);
            AssertClean(report);
            Assert.Throws<OverflowException>(() => ConsumeValues(Bind(
                Filtered.Replace("number > 0", "number >= 0"), config, m => report = m)));
            AssertClean(report);
        }
    }

    [Fact]
    public void FilteredGroupsRespectLimitsAndReleaseTheSelectionOnFailure()
    {
        Write(Enumerable.Range(0, 128).Select(i => new Row(Bytes("A"), Bytes(i.ToString()), 100,
            Number: i % 8)).ToArray());
        QueryMetrics? report = null;
        var options = Options with { SpillDirectory = null, MaxStateRows = 4, BatchSize = 128 };
        Assert.Throws<StateLimitException>(() => ConsumeValues(Bind(Filtered, options, m => report = m)));
        Assert.Equal(112, report!.DenseSelectionRows);
        AssertClean(report);
    }

    [Fact]
    public void ArithmeticFailuresKeepOriginalRowOrderAndReleaseReservations()
    {
        Write([new(Bytes("A"), Bytes("F"), 1, Number: long.MaxValue),
            new(Bytes("A"), Bytes("F"), 1, Number: 1), new(Bytes("A"), Bytes("F"), 1, Number: -1)]);
        foreach (bool compact in new[] { false, true })
        {
            QueryMetrics? metrics = null;
            Assert.Throws<OverflowException>(() => ConsumeValues(Bind(
                "SELECT k1,k2,sum(number) AS s FROM t GROUP BY k1,k2",
                Options with { CompactStringGroups = compact }, m => metrics = m)));
            AssertClean(metrics);
        }
        Int128 wide = Int128.Parse("90000000000000000000000000000000000000");
        Write([new(Bytes("A"), Bytes("F"), wide), new(Bytes("A"), Bytes("F"), wide)]);
        QueryMetrics? failed = null;
        Assert.Throws<OverflowException>(() => Read(Bind(Query, Options, m => failed = m)));
        AssertClean(failed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyDisposalAndCancellationKeepReturnedBatchesAlive(bool cancel)
    {
        Write(Enumerable.Range(0, 40).Select(i => new Row(Bytes(i.ToString()), Bytes("F"), i)).ToArray());
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(Query, Options with { BatchSize = 3 }, m => metrics = m)
            .Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var batch = iterator.Current;
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal("0", ((StringArray)batch.Column(0)).GetString(0));
        AssertClean(metrics);
    }

    [Fact]
    public void LowCardinalityKeysAvoidPerRowManagedKeyAllocations()
    {
        const int count = 120000;
        Write(Enumerable.Range(0, count).Select(i => new Row(Bytes((i % 3) switch { 0 => "A", 1 => "N", _ => "R" }),
            Bytes(i % 2 == 0 ? "F" : "O"), i % 13)).ToArray(), split: 8192);
        var options = Options with { BatchSize = 8192 };
        for (int i = 0; i < 3; i++)
            foreach (bool enabled in new[] { false, true }) ConsumeValues(Bind(Query, options with { CompactStringGroups = enabled }));
        var baselines = new List<(long Bytes, TimeSpan Elapsed, QueryMetrics Metrics)>();
        var compacts = new List<(long Bytes, TimeSpan Elapsed, QueryMetrics Metrics)>();
        for (int i = 0; i < 5; i++)
        {
            baselines.Add(Measure(false));
            compacts.Add(Measure(true));
        }
        var baseline = baselines.OrderBy(r => r.Elapsed).ElementAt(2);
        var compact = compacts.OrderBy(r => r.Elapsed).ElementAt(2);
        output.WriteLine($"120000 rows: baseline {baseline.Elapsed.TotalMilliseconds:F2} ms / {baseline.Bytes} allocated bytes; " +
            $"compact {compact.Elapsed.TotalMilliseconds:F2} ms / {compact.Bytes} allocated bytes");
        Assert.True(baseline.Bytes - compact.Bytes > count * 64L);
        Assert.True(compact.Metrics.CompactStringGroupHits > count * 0.95);

        (long Bytes, TimeSpan Elapsed, QueryMetrics Metrics) Measure(bool enabled)
        {
            QueryMetrics? metrics = null;
            var relation = Bind(Query, options with { CompactStringGroups = enabled }, m => metrics = m);
            long start = GC.GetAllocatedBytesForCurrentThread();
            var timer = Stopwatch.StartNew();
            ConsumeValues(relation);
            timer.Stop();
            return (GC.GetAllocatedBytesForCurrentThread() - start, timer.Elapsed, metrics!);
        }
    }

    private Relation Bind(string sql, EngineOptions options, Action<QueryMetrics>? completed = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = Input }, options, completed);

    private static bool IsShortAscii(byte[]? value) => value is null || value.Length <= 8 && value.All(b => b < 128);
    private static Int128? Coefficient(Decimal128Array array, int row) => array.IsNull(row)
        ? null : BinaryPrimitives.ReadInt128LittleEndian(array.GetBytes(row));

    private static List<Result> Read(Relation relation)
    {
        var rows = new List<Result>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(new(((StringArray)batch.Column(0)).GetString(row), ((StringArray)batch.Column(1)).GetString(row),
                        Coefficient((Decimal128Array)batch.Column(2), row), Coefficient((Decimal128Array)batch.Column(3), row),
                        ((Int64Array)batch.Column(4)).GetValue(row)!.Value, ((Int64Array)batch.Column(5)).GetValue(row)!.Value,
                        BitConverter.DoubleToInt64Bits(((DoubleArray)batch.Column(6)).GetValue(row)!.Value)));
        return rows;
    }

    private static object?[][] ConsumeValues(Relation relation)
    {
        var rows = new List<object?[]>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(batch.Arrays.Select(array => array switch
                    {
                        StringArray s => (object?)s.GetString(row),
                        Int64Array i => i.GetValue(row),
                        Decimal128Array d => Coefficient(d, row),
                        DoubleArray f => f.GetValue(row),
                        _ => throw new InvalidOperationException()
                    }).ToArray());
        return rows.ToArray();
    }

    private void Write(Row[] rows, int split = 1024)
    {
        var schema = new Schema([new Field("k1", StringType.Default, true), new Field("k2", StringType.Default, true),
            new Field("amount", AmountType, true), new Field("floating", DoubleType.Default, false),
            new Field("number", Int64Type.Default, false)], null);
        using var file = File.Create(Input);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        Span<byte> bytes = stackalloc byte[16];
        foreach (var chunk in rows.Chunk(split))
        {
            var first = new StringArray.Builder();
            var second = new StringArray.Builder();
            var values = new ArrowBuffer.Builder<byte>();
            var validity = new ArrowBuffer.BitmapBuilder();
            foreach (var row in chunk)
            {
                if (row.First is { } a) first.Append(a); else first.AppendNull();
                if (row.Second is { } b) second.Append(b); else second.AppendNull();
                BinaryPrimitives.WriteInt128LittleEndian(bytes, row.Amount ?? Int128.MinValue);
                values.Append(bytes);
                validity.Append(row.Amount.HasValue);
            }
            using var batch = new RecordBatch(schema, [first.Build(), second.Build(),
                new Decimal128Array(new ArrayData(AmountType, chunk.Length, chunk.Count(r => r.Amount is null), 0,
                    [validity.Build(), values.Build()])),
                new DoubleArray.Builder().AppendRange(chunk.Select(r => r.Floating)).Build(),
                new Int64Array.Builder().AppendRange(chunk.Select(r => r.Number)).Build()], chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private void AssertClean(QueryMetrics? metrics)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
