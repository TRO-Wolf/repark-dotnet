using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetIcebergParallelTests : IDisposable
{
    private const int Rows = 257, BatchSize = 17;
    private readonly string path = Path.GetTempFileName();
    private static readonly Schema Schema = new(Enumerable.Range(0, 8).Select(i => new Field(
        i switch { 0 => "id", 1 => "ticker", _ => $"v{i}" },
        i == 1 ? StringType.Default : Int32Type.Default, i == 2,
        new Dictionary<string, string> { ["PARQUET:field_id"] = (i + 1).ToString() })), null);

    public ParquetIcebergParallelTests()
    {
        using var batch = BatchViews.Build(Schema, Rows, column => ArrowValues.Build(Schema[column].DataType,
            Enumerable.Range(0, Rows).Select(row => column == 1 ? (object?)"SYNTH" :
                column == 2 && row % 7 == 0 ? null : row + column * 1000)));
        using var writer = new FileWriter(path, Schema);
        writer.WriteRecordBatch(batch, 29);
    }

    private IcebergParquetFile Target(HashSet<int>? omitted = null) => new(
        new(path, new FileInfo(path).Length, Rows), Schema.FieldsList.Select((field, i) => (field, i))
            .ToDictionary(pair => pair.field.Name, pair => new IcebergParquetFile.Column(pair.i + 1, pair.field.IsNullable)))
        { OmittedGroups = omitted };

    private Relation Bind(int width, IcebergParquetFile? target = null, JsonElement? predicate = null) =>
        ParquetScan.Bind(path, null, predicate, BatchSize, target ?? Target(), width);

    private static List<int> Drain(Relation input, Action<QueryMetrics> done)
    {
        var ids = new List<int>();
        foreach (var batch in QueryResources.Execute(input, new(), default, done))
        {
            using (batch)
            {
                Assert.InRange(batch.Length, 1, BatchSize);
                Assert.Equal(8, batch.ColumnCount);
                for (int row = 0; row < batch.Length; row++)
                {
                    int id = ((Int32Array)batch.Column(0)).GetValue(row)!.Value;
                    ids.Add(id);
                    Assert.Equal("SYNTH", ((StringArray)batch.Column(1)).GetString(row));
                    for (int column = 2; column < batch.ColumnCount; column++)
                        Assert.Equal(column == 2 && id % 7 == 0 ? (int?)null : id + column * 1000,
                            ((Int32Array)batch.Column(column)).GetValue(row));
                }
            }
        }
        return ids;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(4)]
    public void DeleteFreeIcebergUsesBoundedReadersAndPreservesOrderNullsAndAllColumns(int width)
    {
        QueryMetrics? metrics = null;
        Assert.Equal(Enumerable.Range(0, Rows), Drain(Bind(width), result => metrics = result));
        Assert.Equal(width, metrics!.MaxParquetReadersPerScan);
        Assert.Equal(9, metrics.ParquetRowGroupsRead);
        Assert.Equal(72, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void DeleteBearingIcebergKeepsPhysicalPositionsAcrossGroups()
    {
        var target = Target();
        target.TaskDeletes = new();
        using var memory = new ResourceAccount(new ResourceBudget(4096, "test deletes"), "test deletes");
        int[] removed = [0, 28, 29, 255];
        foreach (int row in removed) target.TaskDeletes.Add(row, memory);
        QueryMetrics? metrics = null;
        Assert.Equal(Enumerable.Range(0, Rows).Except(removed), Drain(Bind(4, target), result => metrics = result));
        Assert.Equal(1, metrics!.MaxParquetReadersPerScan);
        Assert.Equal(9, metrics.ParquetRowGroupsRead);
    }

    [Fact]
    public void SparseInputsMustProveOmissionsBeforeParallelDecode()
    {
        var predicate = JsonSerializer.SerializeToElement(new { op = "ge", left = new { col = "id" }, right = new { lit = 200 } });
        QueryMetrics? metrics = null;
        Assert.Equal(Enumerable.Range(174, Rows - 174), Drain(Bind(4, Target([0]), predicate), result => metrics = result));
        Assert.Equal(3, metrics!.MaxParquetReadersPerScan);
        Assert.Equal(6, metrics.ParquetRowGroupsSkipped);
        foreach (int omitted in new[] { 6, 9 })
            Assert.Throws<InvalidDataException>(() => Drain(Bind(4, Target([omitted]), predicate), _ => { }));
        Assert.Throws<InvalidDataException>(() => Drain(Bind(4, Target([0])), _ => { }));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyDisposalAndCancellationJoinWorkersAndRetainYieldedBuffers(bool cancel)
    {
        var relation = Bind(4);
        QueryMetrics? metrics = null;
        using var stop = new CancellationTokenSource();
        using var iterator = QueryResources.Execute(relation, new(), stop.Token, result => metrics = result).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var first = iterator.Current;
        if (cancel)
        {
            stop.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(16, ((Int32Array)first.Column(0)).GetValue(16));
        Assert.Equal("SYNTH", ((StringArray)first.Column(1)).GetString(16));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(Enumerable.Range(0, Rows), Drain(relation, _ => { }));
    }

    public void Dispose() => File.Delete(path);
}
