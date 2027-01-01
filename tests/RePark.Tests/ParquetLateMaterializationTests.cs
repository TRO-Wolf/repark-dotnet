using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class ParquetLateMaterializationTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();
    private const int Rows = 1024;
    private static readonly Decimal128Type Money = new(38, 7);

    private void Write()
    {
        var fields = new Field[] {
            new("id", Int32Type.Default, false), new("text", StringType.Default, true),
            new("money", Money, true), new("day", Date32Type.Default, true),
            new("number", Int64Type.Default, true), new("flag", BooleanType.Default, true),
            new("value", DoubleType.Default, true), new("unneeded", StringType.Default, false) };
        var schema = new Schema(fields, null);
        using var batch = BatchViews.Build(schema, Rows, column => ArrowValues.Build(fields[column].DataType,
            Enumerable.Range(0, Rows).Select(row => Value(column, row))));
        using var writer = new FileWriter(path, schema);
        writer.WriteRecordBatch(batch, 257);
    }

    private static object? Value(int column, int row)
    {
        if (column is > 0 and < 7 && row % 7 == 0) return null;
        return column switch
        {
            0 => row * 17 % Rows,
            1 => $"r{row}-π-世界",
            2 => (Int128)row * 1000000000000000000L * 10000000000000L - Int128.Parse("50000000000000000000000000000000000"),
            3 => row - 10000,
            4 => long.MinValue + row,
            5 => row % 3 == 0,
            6 => (double)row / 3,
            _ => "wide unprojected field"
        };
    }

    private Relation Bind(string predicate, Action<QueryMetrics> done, bool enabled = true, int batchSize = 67,
        long memory = 4 << 20)
    {
        using var plan = JsonDocument.Parse("""
            {"op":"project","columns":[
              {"name":"text","expr":{"col":"text"}},{"name":"id","expr":{"col":"id"}},
              {"name":"money","expr":{"col":"money"}},{"name":"day","expr":{"col":"day"}},
              {"name":"number","expr":{"col":"number"}},{"name":"flag","expr":{"col":"flag"}},
              {"name":"value","expr":{"col":"value"}}],
             "input":{"op":"filter","predicate":
            """ + predicate + ",\"input\":{\"op\":\"parquet\",\"name\":\"t\"}}}");
        return QueryEngine.Bind(plan.RootElement.Clone(), new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(BatchSize: batchSize, MaxMemoryBytes: memory)
                { LateParquetMaterialization = enabled, ParquetParallelism = 2 }, done);
    }

    private static List<string> Drain(Relation relation, CancellationToken token = default)
    {
        var rows = new List<string>();
        foreach (var batch in relation.Read(token))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount)
                        .Select(column => ArrowValues.Get(batch.Column(column), row)?.ToString() ?? "NULL")));
        return rows;
    }

    private const string Selective = """{"op":"lt","left":{"col":"id"},"right":{"lit":8}}""";

    [Theory]
    [InlineData(1)]
    [InlineData(67)]
    [InlineData(4096)]
    public void SelectivePredicatesDecodeOnlySelectedPayloadValuesWithExactTypesAndNulls(int batchSize)
    {
        Write();
        QueryMetrics? baseline = null, late = null;
        var expected = Drain(Bind(Selective, result => baseline = result, enabled: false, batchSize: batchSize));
        var actual = Drain(Bind(Selective, result => late = result, batchSize: batchSize));
        Assert.Equal(expected, actual);
        Assert.Equal(8, actual.Count);
        Assert.Equal(Rows, late!.ParquetLatePredicateRows);
        Assert.Equal(8 * 6, late.ParquetLateMaterializedValues);
        Assert.True(late.ParquetLateSkippedValues > Rows * 5);
        Assert.Equal(Rows * 6, late.ParquetLateDecodedValues + late.ParquetLateSkippedValues);
        Assert.True(late.ParquetLateReadCalls > 0);
        Assert.True(late.ParquetLateSkipCalls > 0);
        Assert.True(late.ParquetLateDecodedValues >= late.ParquetLateMaterializedValues);
        Assert.Equal(0, baseline!.ParquetLateReadCalls);
        Assert.Equal(0, baseline.ParquetLateSkipCalls);
        Assert.Equal(0, baseline.ParquetLateDecodedValues);
        Assert.Equal(4, late.ParquetRowGroupsRead);
        Assert.Equal(baseline!.ParquetColumnChunksRead, late.ParquetColumnChunksRead);
        Assert.Equal(0, late.CurrentMemoryBytes);
        Assert.Equal(0, late.CurrentSpillBytes);
    }

    [Fact]
    public void UnreadPayloadSuffixDoesNotCountAsANativeSkip()
    {
        Write();
        const string first = """{"op":"lt","left":{"col":"id"},"right":{"lit":1}}""";
        QueryMetrics? metrics = null;
        Assert.Single(Drain(Bind(first, result => metrics = result, batchSize: 4096)));
        // Row zero has six null payloads. Each physical reader returns one
        // definition level and no stored values. The trailing rows are unread.
        Assert.Equal(6, metrics!.ParquetLateReadCalls);
        Assert.Equal(6, metrics.ParquetLateDecodedValues);
        Assert.Equal(6, metrics.ParquetLateMaterializedValues);
        Assert.Equal(0, metrics.ParquetLateSkipCalls);
        Assert.Equal((metrics.ParquetLatePredicateRows - 1) * 6, metrics.ParquetLateSkippedValues);
        Assert.True(metrics.ParquetLateSkippedValues > 0);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void BroadPredicatesAndSmallBudgetsUseTheExistingScan(bool broad)
    {
        Write();
        string predicate = broad ? """{"op":"ge","left":{"col":"id"},"right":{"lit":0}}""" : Selective;
        QueryMetrics? metrics = null;
        var expected = Drain(Bind(predicate, _ => { }, enabled: false));
        Assert.Equal(expected, Drain(Bind(predicate, result => metrics = result, memory: broad ? 1 << 20 : 1024)));
        Assert.Equal(0, metrics!.ParquetLatePredicateRows);
        Assert.Equal(0, metrics.ParquetLateSkippedValues);
        Assert.Equal(28, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void CancellationAndEarlyDisposalReleaseScratchAndPreserveTheYieldedBatch()
    {
        Write();
        QueryMetrics? metrics = null;
        var relation = Bind(Selective, result => metrics = result);
        using (var cancel = new CancellationTokenSource())
        using (var iterator = relation.Read(cancel.Token).GetEnumerator())
        {
            Assert.True(iterator.MoveNext());
            using var batch = iterator.Current;
            string? text = ((StringArray)batch.Column(0)).GetString(0);
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
            Assert.Equal(text, ((StringArray)batch.Column(0)).GetString(0));
        }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        using (var iterator = relation.Read(default).GetEnumerator())
        {
            Assert.True(iterator.MoveNext());
            using var batch = iterator.Current;
            iterator.Dispose();
            Assert.True(batch.Length > 0);
            Assert.NotNull(ArrowValues.Get(batch.Column(1), 0));
        }
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(8, Drain(relation).Count);
    }

    public void Dispose() => File.Delete(path);
}
