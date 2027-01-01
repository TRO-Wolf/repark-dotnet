using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class ParquetJoinPayloadTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-join-payload-");
    private readonly Dictionary<string, string> sources = [];
    private const int Rows = 32789;
    private static readonly Decimal128Type Price = new(22, 4);
    private QueryMetrics? metrics;
    private EngineOptions Options => new(BatchSize: 1024, MaxStateRows: 32768, MaxMemoryBytes: 32 << 20,
        SpillDirectory: root.FullName)
    {
        JoinStrategy = JoinStrategy.BuildRight, ReorderJoins = false, ParquetParallelism = 3,
        ProfileOperators = true
    };

    private void Write(string table, params (string Name, IArrowArray Values)[] fields)
    {
        string path = Path.Combine(root.FullName, table + ".parquet");
        sources.Add(table, path);
        var schema = new Schema(fields.Select(f => new Field(f.Name, f.Values.Data.DataType, true)), null);
        using var batch = new RecordBatch(schema, fields.Select(f => f.Values), fields[0].Values.Length);
        using var writer = new ParquetSharp.Arrow.FileWriter(path, schema);
        writer.WriteRecordBatch(batch, 4097);
    }

    private void Prepare(bool wide)
    {
        IArrowArray Keys(IEnumerable<int?> values) => wide
            ? ArrowValues.Build(Int64Type.Default, values.Select(v => (object?)(long?)v))
            : ArrowValues.Build(Int32Type.Default, values.Cast<object?>());
        var facts = Enumerable.Range(0, Rows);
        // Test nullable keys and decimals, an unmatched group, the boundary
        // between two groups, a partial last batch and duplicate build keys.
        Write("facts",
            ("id", ArrowValues.Build(Int32Type.Default, facts.Cast<object>())),
            ("part", Keys(facts.Select(i => i == Rows - 1 || i == 4096 || i == 4097 ? (int?)-8192 :
                i / 4097 == 2 ? null : i % 16384 - 8192))),
            ("price", ArrowValues.Build(Price, facts.Select(i => i % 5 == 0 ? null : (object)((Int128)i * 10000 - 50000)))),
            ("zone", ArrowValues.Build(Int32Type.Default, facts.Select(i => (object)(i % 2)))));
        var parts = Enumerable.Range(0, 16384).Append(0);
        Write("parts", ("item", Keys(parts.Select(i => (int?)(i - 8192)))),
            ("enabled", ArrowValues.Build(Int32Type.Default, parts.Select(i => (object)(i % 128 == 0 ? 0 : 1)))));
        Write("zones", ("zone", ArrowValues.Build(Int32Type.Default, [0, 1])));
    }

    private Relation Bind(bool first, EngineOptions options)
    {
        static object Table(string name) => new { op = "parquet", name };
        static object Join(object left, object right, string key) =>
            new { op = "join", how = "inner", left, right, keys = new[] { key } };
        var parts = new { op = "filter", input = Table("parts"),
            predicate = new { op = "lt", left = new { col = "enabled" }, right = new { lit = 1 } } };
        var facts = new { op = "project", input = Table("facts"), columns = new[]
        {
            new { name = "item", expr = new { col = "part" } },
            new { name = "zone", expr = new { col = "zone" } },
            new { name = "price", expr = new { col = "price" } },
            new { name = "id", expr = new { col = "id" } }
        } };
        object chain = first ? Join(Join(facts, parts, "item"), Table("zones"), "zone")
            : Join(Join(facts, Table("zones"), "zone"), parts, "item");
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(chain), sources, options, m => metrics = m);
    }

    private List<(int Id, Int128? Price)> Read(bool first, EngineOptions options)
    {
        var result = new List<(int, Int128?)>();
        var plan = Bind(first, options);
        Assert.Equal(4, Assert.IsType<Decimal128Type>(plan.Schema[2].DataType).Scale);
        foreach (var batch in plan.Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    result.Add((((Int32Array)batch.Column(3)).GetValue(i)!.Value,
                        DecimalMath.Read((Decimal128Array)batch.Column(2), i)));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
        return result;
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void SelectiveMembershipReadsOnlyMatchingPayloads(bool first, bool wide)
    {
        Prepare(wide);
        var expected = Read(first, Options with { RuntimeJoinFilters = false });
        Assert.Equal(0, metrics!.ParquetLatePredicateRows);
        Assert.Equal(expected, Read(first, Options));
        Assert.Equal(Rows, metrics!.ParquetLatePredicateRows);
        Assert.Equal(Rows * 3, metrics.ParquetLateDecodedValues + metrics.ParquetLateSkippedValues);
        Assert.True(metrics.ParquetLateReadCalls > 0);
        Assert.True(metrics.ParquetLateSkipCalls > 0);
        Assert.Contains(expected, p => p.Price is null);
        Assert.Equal(2, expected.Count(row => row.Id == Rows - 1));
        Assert.Equal(expected, Read(first, Options with { LateParquetMaterialization = false }));
        Assert.Equal(0, metrics!.ParquetLatePredicateRows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MembershipKeyReaderAndLowBudgetFallbackPreserveNullableKeys(bool wide)
    {
        Prepare(wide);
        var selection = new PayloadProbe(1, (keys, positions, _) =>
        {
            int n = 0;
            for (int i = 0; i < keys.Length; i += 101) positions[n++] = i;
            return n;
        });
        var expected = Collect(Options with { MaxMemoryBytes = 1_300_000 });
        Assert.Contains(expected, row => row.Key is null);
        long calls = metrics!.ParquetDecoderCalls;
        Assert.Equal(expected, Collect(Options));
        Assert.Equal(calls, metrics.ParquetDecoderCalls);

        List<(int Id, long? Key, Int128? Price)> Collect(EngineOptions options)
        {
            var result = new List<(int, long?, Int128?)>();
            foreach (var batch in Scan(selection, options))
                using (batch)
                    for (int row = 0; row < batch.Length; row++)
                    {
                        var key = batch.Column(1) is Int32Array ints
                            ? ints.GetValue(row) : ((Int64Array)batch.Column(1)).GetValue(row);
                        result.Add((((Int32Array)batch.Column(0)).Values[row], key,
                            DecimalMath.Read((Decimal128Array)batch.Column(2), row)));
                    }
            Assert.Equal(Rows, metrics!.ParquetLatePredicateRows);
            Assert.Equal(0, metrics.ParquetPairRows);
            Assert.Equal(0, metrics.ParquetDecimalRows);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
            return result;
        }
    }

    private IEnumerable<RecordBatch> Scan(PayloadProbe probe, EngineOptions options, CancellationToken token = default)
    {
        var source = ParquetScan.Bind(sources["facts"], null, null, options.BatchSize, parallelism: options.ParquetParallelism);
        var plan = new Relation(source.Schema, ct => source.ReadPayload!(probe, ct));
        return QueryResources.Execute(plan, options, token, m => metrics = m);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyStopDrainsReadersBeforeReleasingScratch(bool cancel)
    {
        Prepare(false);
        using var stop = new CancellationTokenSource();
        var probe = new PayloadProbe(1, (keys, positions, _) =>
        {
            positions[0] = 0;
            positions[1] = keys.Length - 1;
            return keys.Length > 1 ? 2 : 1;
        });
        using var reader = Scan(probe, Options, stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        if (cancel)
        {
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.True(metrics.ParquetLateSkipCalls > 0);
        Assert.Equal(2, retained.Length);
        Assert.Equal(1023, ((Int32Array)retained.Column(0)).GetValue(1));
        Assert.Null(DecimalMath.Read((Decimal128Array)retained.Column(2), 0));
        Assert.Equal((Int128)1023 * 10000 - 50000, DecimalMath.Read((Decimal128Array)retained.Column(2), 1));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DenseGroupOrSmallBudgetPreservesTheOrdinaryProjection(bool smallBudget)
    {
        Prepare(true);
        var options = smallBudget ? Options with { MaxMemoryBytes = 65536 } : Options;
        int calls = 0, rows = 0;
        var probe = new PayloadProbe(1, (keys, positions, _) =>
        {
            Interlocked.Increment(ref calls);
            for (int i = 0; i < keys.Length; i++) positions[i] = i;
            return keys.Length;
        });
        foreach (var batch in Scan(probe, options))
            using (batch)
                for (int i = 0; i < batch.Length; i++, rows++)
                    Assert.Equal(rows, ((Int32Array)batch.Column(0)).GetValue(i));
        Assert.Equal(Rows, rows);
        Assert.Equal(smallBudget ? 0 : 9, calls);
        Assert.Equal(0, metrics!.ParquetLatePredicateRows);
        Assert.Equal(0, metrics.ParquetLateReadCalls);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
    }

    [Fact]
    public void CancellationBeforePayloadSkipReleasesAllLanes()
    {
        Prepare(false);
        using var stop = new CancellationTokenSource();
        var probe = new PayloadProbe(1, (keys, positions, _) =>
        {
            positions[0] = keys.Length - 1;
            stop.Cancel();
            return 1;
        });
        using var reader = Scan(probe, Options, stop.Token).GetEnumerator();
        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Fact]
    public void SpilledBuildCannotLendPartialMembership()
    {
        Prepare(true);
        var options = Options with { MaxStateRows = 64 };
        var expected = Read(true, Options with { RuntimeJoinFilters = false });
        var actual = Read(true, options);
        Assert.Equal(expected.OrderBy(p => p.Id), actual.OrderBy(p => p.Id));
        Assert.Contains(metrics!.SpillJoinDecisions, d => d.BuildSpilled == true);
        Assert.Equal(0, metrics.ParquetLatePredicateRows);
        var error = Assert.Throws<StateLimitException>(() => Read(true, options with { MaxSpillBytes = 1 }));
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.Equal(0, metrics!.ParquetLatePredicateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateDirectories());
    }

    [Fact]
    public void FailedKeySelectionDoesNotRetryOrLeakQueuedBatches()
    {
        Prepare(false);
        var probe = new PayloadProbe(1, (_, _, _) => throw new InvalidDataException("selector failed"));
        using var reader = Scan(probe, Options).GetEnumerator();
        var error = Assert.Throws<InvalidDataException>(() => reader.MoveNext());
        Assert.Equal("selector failed", error.Message);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
    }

    public void Dispose() => root.Delete(recursive: true);
}
