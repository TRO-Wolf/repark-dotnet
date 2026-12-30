using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class CompositeAggregateAdmissionTests : IDisposable
{
    private static readonly Decimal128Type AmountType = new(38, 2);
    private static readonly Decimal128Type BalanceType = new(10, 2);
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-composite-admission-");
    private string Input => Path.Combine(root.FullName, "input.arrows");
    private string Spill => Path.Combine(root.FullName, "spill");
    private bool narrowKeys;
    private EngineOptions Options => new(BatchSize: 1024, MaxStateRows: 1_000_000, MaxMemoryBytes: 256 << 20,
        SpillDirectory: Spill, MaxSpillBytes: 64 << 20);
    private const string Query = "SELECT number,k1,k2,balance,SUM(amount) AS total FROM t GROUP BY number,k1,k2,balance";
    private sealed record Row(long? Number, string? First, string? Second, Int128? Amount, long? Balance = 0);

    [Theory]
    [InlineData(1, 2)]
    [InlineData(15, 17)]
    [InlineData(16, 3)]
    [InlineData(65535, 4096)]
    [InlineData(65536, 4097)]
    [InlineData(262143, 16384)]
    [InlineData(262144, 16385)]
    [InlineData(1_000_000, 0)]
    [InlineData(1_000_000, 4096)]
    [InlineData(1_000_000, 4097)]
    [InlineData(1_000_000, 16384)]
    [InlineData(1_000_000, 16385)]
    [InlineData(1_000_000, 62501)]
    public void RowAdmissionPreservesHeadroomAndBothFallbackControls(int rowLimit, int count)
    {
        var rows = Enumerable.Range(0, count).Select(i => new Row(i, "x", "y", i)).ToArray();
        Write(rows);
        var options = Options with { MaxStateRows = rowLimit };
        var actual = Run(options);
        var oldCap = Run(options with { CompactStringGroups = false });
        var general = Run(options with { AdaptiveAggregation = false });
        Assert.Equal(rows, actual.Rows);
        Assert.Equal(general.Rows, actual.Rows);
        Assert.Equal(oldCap.Rows, actual.Rows);
        int capacity = Math.Min(65536, rowLimit / 16);
        Assert.Equal(Math.Min(count, capacity), actual.Metrics.AggregateResidentGroups);
        Assert.Equal(capacity == 0 ? 0 : Math.Max(0, count - capacity), actual.Metrics.AggregateOverflowRows);
        Assert.Equal(Math.Min(count, Math.Min(4096, rowLimit / 16)), oldCap.Metrics.AggregateResidentGroups);
        Assert.Equal(0, general.Metrics.AggregateResidentGroups);
        Assert.Equal(0, general.Metrics.AggregateOverflowRows);
        if (rowLimit >= 16 && count > capacity)
            Assert.Equal(count, actual.Metrics.AggregateResidentRows + actual.Metrics.AggregateOverflowRows);
        if (rowLimit == 1_000_000) Assert.Equal(0, actual.Metrics.SpillBytesWritten);
    }

    [Theory]
    [InlineData(1024, true, 1024)]
    [InlineData(64, true, 1024)]
    [InlineData(63, true, 256)]
    [InlineData(1024, false, 256)]
    public void RepeatedFullKeysAdmitMoreGroupsAndKeepLateRevisits(int split, bool repeated, int capacity)
    {
        var rows = Enumerable.Range(0, 1200).SelectMany(i => new Row[]
        {
            new(i, "x", "z", 1), new(i, "x", repeated ? "z" : "y", 2)
        }).Concat([new Row(0, "x", "z", null), new Row(1199, "x", "z", 11)]).ToArray();
        Write(rows, split: split);
        var options = Options with { MaxStateRows = 4096, MaxMemoryBytes = 64 << 20 };
        var actual = Run(options);
        var ordinary = Run(options with { CompactStringGroups = false });
        Assert.Equal(Run(options with { AdaptiveAggregation = false }).Rows, actual.Rows);
        Assert.Equal(ordinary.Rows, actual.Rows);
        Assert.Equal(256, ordinary.Metrics.AggregateResidentGroups);
        Assert.Equal(capacity, actual.Metrics.AggregateResidentGroups);
        int resident = (repeated ? 2 : 1) * capacity + 1;
        Assert.Equal(resident, actual.Metrics.AggregateResidentRows);
        Assert.Equal(rows.Length - resident, actual.Metrics.AggregateOverflowRows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void FrozenCompositeFilterPreservesNullsCollisionsAndNegativeIds(bool narrow)
    {
        long min = narrow ? int.MinValue : long.MinValue;
        long max = narrow ? int.MaxValue : long.MaxValue;
        var rows = Enumerable.Range(0, 1024).SelectMany(i =>
        {
            long? key = i switch { 0 => null, 1 => min, 2 => max, _ => i - 512 };
            return Enumerable.Repeat(new Row(key, i == 2 ? null : "a", "b", 1), 2);
        }).Concat([new Row(9000, "a", "b", 3), new Row(null, "a", "b", 5),
            new Row(min, "a", "b", 7), new Row(max, null, "b", 11),
            new Row(min + 65536, "a", "b", 13), new Row(-3, "different", "b", 17),
            new Row(-3, "a", "b", 19), new Row(9000, "a", "b", null)]).ToArray();
        Write(rows, narrow);
        var options = Options with { MaxStateRows = 4096, MaxMemoryBytes = 64 << 20 };
        var actual = Run(options);
        Assert.Equal(Run(options with { AdaptiveAggregation = false }).Rows, actual.Rows);
        Assert.Equal(Run(options with { CompactStringGroups = false }).Rows, actual.Rows);
        Assert.Equal(1024, actual.Metrics.AggregateResidentGroups);
        Assert.Equal(2052, actual.Metrics.AggregateResidentRows);
        Assert.Equal(4, actual.Metrics.AggregateOverflowRows);
    }

    [Fact]
    public void RepeatedPrefixReleasesStateWhenDistinctSuffixExceedsSpillQuota()
    {
        var rows = Enumerable.Range(0, 1024).Select(i => new Row(i / 2, "x", "y", 1))
            .Concat(Enumerable.Range(512, 6000).Select(i => new Row(i, "x", "y", i))).ToArray();
        Write(rows);
        var options = Options with { MaxStateRows = 4096, MaxMemoryBytes = 64 << 20, MaxSpillBytes = 1 };
        QueryMetrics? metrics = null;
        var error = Assert.Throws<StateLimitException>(() => Read(Bind(options, m => metrics = m)));
        Assert.Contains("maxSpillBytes", error.Message);
        AssertClean(metrics, options);
        var retry = Run(options with { MaxSpillBytes = Options.MaxSpillBytes });
        Assert.Equal(6512, retry.Rows.Length);
        Assert.Equal(1024, retry.Metrics.AggregateResidentGroups);
        Assert.True(retry.Metrics.SpillRuns > 0);
    }

    [Fact]
    public void ExpandedCapKeepsLateResidentAndOverflowRevisitsOnTheirOriginalPaths()
    {
        var rows = Enumerable.Range(0, 16385).Select(i => new Row(i, "x", "y", 1))
            .Concat([new Row(4096, "x", "y", 7), new Row(16383, "x", "y", 11),
                new Row(16384, "x", "y", 13), new Row(null, null, null, 5)]).ToArray();
        Write(rows, split: 1023);
        var options = Options with { MaxStateRows = 262_144 };
        var actual = Run(options);
        Assert.Equal(Run(options with { AdaptiveAggregation = false }).Rows, actual.Rows);
        Assert.Equal(Run(options with { CompactStringGroups = false }).Rows, actual.Rows);
        Assert.Equal(16384, actual.Metrics.AggregateResidentGroups);
        Assert.Equal(16386, actual.Metrics.AggregateResidentRows);
        Assert.Equal(3, actual.Metrics.AggregateOverflowRows);
        Assert.Equal(16386, actual.Rows.Length);
        Assert.Contains(new Row(4096, "x", "y", 8), actual.Rows);
        Assert.Contains(new Row(16383, "x", "y", 12), actual.Rows);
        Assert.Contains(new Row(16384, "x", "y", 14), actual.Rows);
        Assert.Contains(new Row(null, null, null, 5), actual.Rows);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void OrderedSpillPreservesRepeatedKeyPayloadsAcrossRunAndBatchBoundaries(bool adaptive)
    {
        // A run of equal keys crosses both the input split and the sort cap.
        // Change one field at a time while keeping the same leading ID.
        string label = new string('界', 70);
        Row[] rows = Enumerable.Range(0, 4).Select(i => new Row(i, "seed", "", i)).Concat(
            Enumerable.Range(0, 557).Select(i =>
                new Row(42, i < 145 ? label : label + "ß", i < 280 ? "A" : i < 400 ? "B" : null,
                    i % 9 == 0 ? null : i - 50, i < 180 ? -1 : 0))).ToArray();
        Write(rows, split: 113);
        var options = Options with { BatchSize = 97, MaxStateRows = 64, AdaptiveAggregation = adaptive };
        var actual = Run(options);
        Assert.True(actual.Metrics.SpillRuns > 0);
        Assert.Equal(Run(options with { CompactStringGroups = false }).Rows, actual.Rows);
        Assert.Equal(9, actual.Rows.Length);
        foreach (var group in actual.Rows)
        {
            var selected = rows.Where(r => r with { Amount = null } == group with { Amount = null });
            Assert.Equal(selected.Aggregate((Int128)0, (sum, r) => sum + (r.Amount ?? 0)), group.Amount);
        }
    }

    [Fact]
    public void LeadingKeyFastLookupHandlesCollisionsLongUtf8AndNulls()
    {
        string longA = new string('a', 600) + "é1";
        string longB = new string('a', 600) + "é2";
        Row[] rows =
        [
            new(1, "alpha", "x", 10, 5),
            new(1, "alpha", "x", 20, 5),
            new(1, "beta", "x", 30, 5),
            new(1, "alpha", "y", 40, 5),
            new(1, "alpha", "x", 50, 9),
            new(1, "alpha", null, 60, 5),
            new(1, "alpha", null, 70, 5),
            new(2, longA, "z", 100, 1),
            new(2, longA, "z", 200, 1),
            new(2, longB, "z", 300, 1),
            new(null, "alpha", "x", 7, 5),
            new(null, "alpha", "x", 8, 5),
        ];
        Write(rows, split: 3);
        var actual = Run(Options);
        var general = Run(Options with { AdaptiveAggregation = false });
        Assert.Equal(general.Rows, actual.Rows);
        Assert.Equal(0, actual.Metrics.AggregateOverflowRows);
        Assert.Contains(new Row(1, "alpha", "x", 30, 5), actual.Rows);
        Assert.Contains(new Row(1, "beta", "x", 30, 5), actual.Rows);
        Assert.Contains(new Row(1, "alpha", "y", 40, 5), actual.Rows);
        Assert.Contains(new Row(1, "alpha", "x", 50, 9), actual.Rows);
        Assert.Contains(new Row(1, "alpha", null, 130, 5), actual.Rows);
        Assert.Contains(new Row(2, longA, "z", 300, 1), actual.Rows);
        Assert.Contains(new Row(2, longB, "z", 300, 1), actual.Rows);
        Assert.Contains(new Row(null, "alpha", "x", 15, 5), actual.Rows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ExpandedCompositeGroupsPreserveEveryKeyNullsSlicesAndWideDecimalTotals(bool narrow)
    {
        long minimum = narrow ? int.MinValue : long.MinValue;
        long maximum = narrow ? int.MaxValue : long.MaxValue;
        Int128 large = Int128.Parse("90000000000000000000000000000000000000");
        var rows = Enumerable.Range(0, 4100).Select(i => new Row(i, "x", "", i))
            .Concat(new Int128[] { large, large, -large, -large, 7 }
                .Select(value => new Row(minimum, "é", "\0", value)))
            .Concat([new Row(maximum, "", null, 3), new Row(null, null, null, null, null),
                new Row(null, null, null, null, null), new Row(0, "x", "", 5, 1),
                new Row(0, "x", "", 9, null), new Row(0, "x", "different", 13),
                new Row(0, "different", "", 17), new Row(0, "x", "", 11)])
            .ToArray();
        Write(rows, narrow, split: 37);
        var options = Options with { BatchSize = 31 };
        var actual = Run(options);
        Assert.Equal(Run(options with { AdaptiveAggregation = false }).Rows, actual.Rows);
        Assert.Equal(Run(options with { CompactStringGroups = false }).Rows, actual.Rows);
        Assert.Contains(new Row(minimum, "é", "\0", 7), actual.Rows);
        Assert.Contains(new Row(maximum, "", null, 3), actual.Rows);
        Assert.Contains(new Row(null, null, null, null, null), actual.Rows);
        Assert.Contains(new Row(0, "x", "", 11), actual.Rows);
        Assert.Contains(new Row(0, "x", "", 5, 1), actual.Rows);
        Assert.Contains(new Row(0, "x", "", 9, null), actual.Rows);
        Assert.Contains(new Row(0, "x", "different", 13), actual.Rows);
        Assert.Contains(new Row(0, "different", "", 17), actual.Rows);
        Assert.Equal(4107, actual.Rows.Length);
        Assert.Equal(4107, actual.Metrics.AggregateResidentGroups);
        Assert.Equal(rows.Length, actual.Metrics.AggregateResidentRows);
        Assert.Equal(0, actual.Metrics.AggregateOverflowRows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ByteRefusalStillFreezesAdmissionBeforeSmallKeysAndLateRevisits(bool oversizedFirst)
    {
        var small = new Row(0, "x", "y", 1);
        var wide = new Row(1, new string('w', 4096), "y", 3);
        Row[] rows = oversizedFirst
            ? [wide, small, new Row(2, "x", "y", 5), small]
            : [small, wide, new Row(2, "x", "y", 5), small, new Row(2, "x", "y", 7)];
        Write(rows, split: 2);
        var options = Options with { BatchSize = 31, MaxMemoryBytes = 64 << 10 };
        var actual = Run(options);
        Assert.Equal(Run(options with { AdaptiveAggregation = false }).Rows, actual.Rows);
        Assert.Equal(Run(options with { CompactStringGroups = false }).Rows, actual.Rows);
        Assert.Equal(oversizedFirst ? 0 : 1, actual.Metrics.AggregateResidentGroups);
        Assert.Equal(oversizedFirst ? 0 : 2, actual.Metrics.AggregateResidentRows);
        Assert.Equal(rows.Length - (oversizedFirst ? 0 : 2), actual.Metrics.AggregateOverflowRows);
        Assert.Contains(small with { Amount = 2 }, actual.Rows);
        if (!oversizedFirst) Assert.Contains(new Row(2, "x", "y", 12), actual.Rows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PrecisionErrorsReleaseExpandedResidentStateAndSpilledFallback(bool spill)
    {
        Int128 large = Int128.Parse("90000000000000000000000000000000000000");
        int hotKey = spill ? 1 : 4096;
        var rows = Enumerable.Range(0, spill ? 80 : 4100)
            .Select(i => new Row(i, "x", "y", i == hotKey ? large : i))
            .Append(new Row(hotKey, "x", "y", large)).ToArray();
        Write(rows, split: 37);
        var options = Options with { MaxStateRows = spill ? 16 : 1_000_000, BatchSize = 31 };
        foreach (var settings in new[] { options, options with { AdaptiveAggregation = false },
            options with { CompactStringGroups = false } })
        {
            QueryMetrics? metrics = null;
            Assert.Throws<OverflowException>(() => Read(Bind(settings, m => metrics = m)));
            if (spill) Assert.True(metrics!.SpillRuns > 0);
            AssertClean(metrics, settings);
        }
    }

    [Fact]
    public void QuotaFailuresReleaseResidentStateAndPartialRuns()
    {
        Write(Enumerable.Range(0, 80).Select(i => new Row(i, "x", "y", i)).ToArray());
        foreach (var options in new[] { Options with { MaxStateRows = 16, MaxSpillBytes = 1 },
            Options with { MaxMemoryBytes = 128 } })
        {
            QueryMetrics? metrics = null;
            Assert.Throws<StateLimitException>(() => Read(Bind(options, m => metrics = m)));
            AssertClean(metrics, options);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyDisposalAndCancellationReleaseSpillWhileReturnedOutputStaysValid(bool cancel)
    {
        Write(Enumerable.Range(0, 300).Select(i => new Row(i, "x", "y", i)).ToArray(), split: 37);
        var options = Options with { MaxStateRows = 32, MaxMemoryBytes = 128 << 10, BatchSize = 7 };
        QueryMetrics? metrics = null;
        using var ct = new CancellationTokenSource();
        using var reader = Bind(options, m => metrics = m).Read(ct.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var output = reader.Current;
        var expected = ReadRow(output, 0);
        if (cancel)
        {
            ct.Cancel();
            Assert.Throws<OperationCanceledException>(() =>
            {
                while (reader.MoveNext()) reader.Current.Dispose();
            });
        }
        reader.Dispose();
        Assert.Equal(expected, ReadRow(output, 0));
        Assert.True(metrics!.SpillRuns > 0);
        AssertClean(metrics, options);
    }

    [Fact]
    public void OrderedLimitKeepsLateWinnersAndBreaksRevenueTiesByTheFullKey()
    {
        // The last two rows update groups on opposite sides of the old admission cap.
        var rows = Enumerable.Range(0, 4200).Select(i => new Row(i, "x", "y", 1))
            .Concat([new Row(4199, "z", "y", 10), new Row(3, "x", "y", 9),
                new Row(4199, "x", "y", 9), new Row(4180, "x", "y", 10)]).ToArray();
        Write(rows, split: 37);
        const string sql = Query + " ORDER BY total DESC, number ASC, k1 ASC LIMIT 3";
        Row[] expected = [new(4180, "x", "y", 11), new(3, "x", "y", 10), new(4199, "x", "y", 10)];
        foreach (var options in new[] { Options, Options with { CompactStringGroups = false },
            Options with { AdaptiveAggregation = false } })
        {
            QueryMetrics? metrics = null;
            var actual = new List<Row>();
            foreach (var batch in Bind(options, m => metrics = m, sql).Read(default))
                using (batch)
                    for (int i = 0; i < batch.Length; i++) actual.Add(ReadRow(batch, i));
            Assert.Equal(expected, actual);
            AssertClean(metrics, options);
        }
    }

    private Relation Bind(EngineOptions options, Action<QueryMetrics> done, string sql = Query)
    {
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = Input }, options, done);
        var expected = new Schema([new Field("number", narrowKeys ? Int32Type.Default : Int64Type.Default, true),
            new Field("k1", StringType.Default, true), new Field("k2", StringType.Default, true),
            new Field("balance", BalanceType, true), new Field("total", AmountType, true)], null);
        Assert.True(QueryEngine.SchemaMatches(expected, relation.Schema));
        return relation;
    }

    private (Row[] Rows, QueryMetrics Metrics) Run(EngineOptions options)
    {
        QueryMetrics? metrics = null;
        var rows = Read(Bind(options, m => metrics = m));
        AssertClean(metrics, options);
        return (rows, metrics!);
    }

    private static Row[] Read(Relation relation)
    {
        var rows = new List<Row>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++) rows.Add(ReadRow(batch, row));
        return rows.OrderBy(r => r.Number).ThenBy(r => r.First, StringComparer.Ordinal)
            .ThenBy(r => r.Second, StringComparer.Ordinal).ThenBy(r => r.Balance).ToArray();
    }

    private static Row ReadRow(RecordBatch batch, int row) => new(
        batch.Column(0) is Int32Array ints ? ints.GetValue(row) : ((Int64Array)batch.Column(0)).GetValue(row),
        ((StringArray)batch.Column(1)).GetString(row), ((StringArray)batch.Column(2)).GetString(row),
        Coefficient((Decimal128Array)batch.Column(4), row), checked((long?)Coefficient((Decimal128Array)batch.Column(3), row)));

    private static Int128? Coefficient(Decimal128Array array, int row) => array.IsNull(row)
        ? null : BinaryPrimitives.ReadInt128LittleEndian(array.GetBytes(row));

    private void Write(Row[] rows, bool narrow = false, int split = 1024)
    {
        narrowKeys = narrow;
        var schema = new Schema([new Field("number", narrow ? Int32Type.Default : Int64Type.Default, true),
            new Field("k1", StringType.Default, true), new Field("k2", StringType.Default, true),
            new Field("balance", BalanceType, true), new Field("amount", AmountType, true)], null);
        using var stream = File.Create(Input);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteStart();
        foreach (var chunk in rows.Chunk(split))
        {
            var keys = narrow ? null : new Int64Array.Builder();
            var ints = narrow ? new Int32Array.Builder() : null;
            foreach (var row in chunk)
                if (ints is not null) ints.Append(checked((int?)row.Number)); else keys!.Append(row.Number);
            using var batch = new RecordBatch(schema, [ints is not null ? ints.Build() : keys!.Build(),
                new StringArray.Builder().AppendRange(chunk.Select(r => r.First)).Build(),
                new StringArray.Builder().AppendRange(chunk.Select(r => r.Second)).Build(),
                DecimalColumn(BalanceType, chunk.Select(r => (Int128?)r.Balance)),
                DecimalColumn(AmountType, chunk.Select(r => r.Amount))], chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private static Decimal128Array DecimalColumn(Decimal128Type type, IEnumerable<Int128?> source)
    {
        var values = new ArrowBuffer.Builder<byte>();
        var validity = new ArrowBuffer.BitmapBuilder();
        Span<byte> bytes = stackalloc byte[16];
        int count = 0, nulls = 0;
        foreach (var value in source)
        {
            BinaryPrimitives.WriteInt128LittleEndian(bytes, value ?? 0);
            values.Append(bytes);
            validity.Append(value.HasValue);
            count++;
            if (!value.HasValue) nulls++;
        }
        return new Decimal128Array(new ArrayData(type, count, nulls, 0, [validity.Build(), values.Build()]));
    }

    private void AssertClean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 0, options.MaxMemoryBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
