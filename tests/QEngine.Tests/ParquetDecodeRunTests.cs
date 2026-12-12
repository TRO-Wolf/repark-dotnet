using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetDecodeRunTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();
    private const int SmallGroupSize = 11;
    private const int SmallRows = 66 * SmallGroupSize + 5;

    private static string? Tag(int row) => row % 7 == 0 ? null : $"key-{row % 5}";

    private void Write(int rows = SmallRows, int groupSize = SmallGroupSize)
    {
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("tag", StringType.Default, true),
            new Field("unneeded", StringType.Default, false)], null);
        using var writer = new FileWriter(path, schema);
        using var batch = new RecordBatch(schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build(),
            new StringArray.Builder().AppendRange(Enumerable.Range(0, rows).Select(Tag)).Build(),
            new StringArray.Builder().AppendRange(Enumerable.Repeat("unprojected payload", rows)).Build()], rows);
        writer.WriteRecordBatch(batch, groupSize);
    }

    private Relation Bind(string plan, int parallelism, Action<QueryMetrics> completed, int batchSize = 17)
    {
        using var document = JsonDocument.Parse(plan);
        return QueryEngine.Bind(document.RootElement.Clone(), new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(BatchSize: batchSize) { ParquetParallelism = parallelism }, completed);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(4)]
    [InlineData(8)]
    public void ExhaustiveProjectedAggregatesUseBoundedRunsAcrossBatchBoundaries(int parallelism)
    {
        Write();
        QueryMetrics? metrics = null;
        var relation = Bind("""
            {"op":"aggregate","keys":["tag"],"metrics":[
              {"fn":"sum","column":"id","name":"total"},{"fn":"count","name":"n"}],
             "input":{"op":"parquet","name":"t"}}
            """, parallelism, m => metrics = m);
        var actual = new List<(string? Key, long Total, long Count)>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    actual.Add((((StringArray)batch.Column(0)).GetString(row),
                        ((Int64Array)batch.Column(1)).GetValue(row)!.Value,
                        ((Int64Array)batch.Column(2)).GetValue(row)!.Value));
        var expected = Enumerable.Range(0, SmallRows).GroupBy(Tag)
            .Select(group => (group.Key, group.Sum(row => (long)row), group.LongCount()));
        Assert.Equal(expected.OrderBy(row => row.Key, StringComparer.Ordinal),
            actual.OrderBy(row => row.Key, StringComparer.Ordinal));
        Assert.Equal(67, metrics!.ParquetRowGroupsRead);
        Assert.Equal(134, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetRowGroupsSkipped);
        Assert.Equal(parallelism, metrics.MaxParquetReadersPerScan);
        Assert.Equal(67, metrics.ParquetDecodeGroups);
        Assert.InRange(metrics.ParquetDecodeRuns, 1, 33);
        if (parallelism > 1) Assert.True(metrics.ParquetDecodeGroups <= 8 * metrics.ParquetDecodeRuns);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void LargeGroupsStaySeparateEvenForExhaustiveConsumers()
    {
        const int groupSize = 32769;
        const int rows = groupSize * 4;
        Write(rows, groupSize);
        QueryMetrics? metrics = null;
        var relation = Bind("""
            {"op":"aggregate","keys":[],"metrics":[{"fn":"sum","column":"id","name":"total"}],
             "input":{"op":"parquet","name":"t"}}
            """, 2, m => metrics = m);
        using var output = Assert.Single(relation.Read(default));
        Assert.Equal((long)rows * (rows - 1) / 2, ((Int64Array)output.Column(0)).GetValue(0));
        Assert.Equal(4, metrics!.ParquetRowGroupsRead);
        Assert.Equal(4, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetDecodeRuns);
        Assert.Equal(0, metrics.ParquetDecodeGroups);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void PrunedAndNonExhaustiveScansRetainSingleGroupJobs()
    {
        Write();
        QueryMetrics? metrics = null;
        var filtered = Bind("""
            {"op":"aggregate","keys":[],"metrics":[{"fn":"sum","column":"id","name":"total"}],
             "input":{"op":"filter","predicate":{"op":"ge","left":{"col":"id"},"right":{"lit":693}},
                      "input":{"op":"parquet","name":"t"}}}
            """, 4, m => metrics = m);
        using (var output = Assert.Single(filtered.Read(default)))
            Assert.Equal(Enumerable.Range(693, SmallRows - 693).Sum(row => (long)row),
                ((Int64Array)output.Column(0)).GetValue(0));
        Assert.Equal(4, metrics!.ParquetRowGroupsRead);
        Assert.Equal(63, metrics.ParquetRowGroupsSkipped);
        Assert.Equal(4, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetDecodeRuns);

        var limited = Bind("""
            {"op":"limit","count":1,"input":{"op":"project",
             "columns":[{"name":"id","expr":{"col":"id"}}],"input":{"op":"parquet","name":"t"}}}
            """, 4, m => metrics = m);
        using (var output = Assert.Single(limited.Read(default)))
            Assert.Equal(0, ((Int32Array)output.Column(0)).GetValue(0));
        Assert.InRange(metrics.ParquetRowGroupsRead, 1, 4);
        Assert.Equal(metrics.ParquetRowGroupsRead, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetDecodeRuns);
        Assert.Equal(0, metrics.ParquetDecodeGroups);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    public void Dispose() => File.Delete(path);
}
