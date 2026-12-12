using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetNestedProjectionTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();
    private sealed class TemporaryDirectory : IDisposable
    {
        public string Path { get; } = Directory.CreateTempSubdirectory("qengine-parquet-plan-").FullName;
        public void Dispose() => Directory.Delete(Path, true);
    }

    private void Write(bool changed = false)
    {
        var child = new StructType([new Field("value", Int64Type.Default, true),
            new Field(changed ? "renamed" : "unused", Int64Type.Default, true)]);
        var schema = new Schema([new Field("parent", child, true)], null);
        using var writer = new FileWriter(path, schema);
        using var batch = BatchViews.Build(schema, 3, _ => ArrowValues.Build(child,
            new object?[] { null, new object?[] { 2L, 20L }, new object?[] { 3L, 30L } }));
        writer.WriteRecordBatch(batch, 1);
    }

    private Relation Bind(int parallelism)
    {
        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "project", input = new { op = "parquet", name = "t" },
            columns = new[] { new { name = "value", expr = new { op = "getField", arg = new { col = "parent" }, field = "value" } } }
        });
        return QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(BatchSize: 1) { ParquetParallelism = parallelism });
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void NestedProjectionRevalidatesTheBoundFileSchema(int parallelism)
    {
        Write();
        var relation = Bind(parallelism);
        var values = new List<long?>();
        foreach (var batch in relation.Read(default))
            using (batch) values.Add(((Int64Array)batch.Column(0)).GetValue(0));
        Assert.Equal(new long?[] { null, 2, 3 }, values);
        Write(changed: true);
        using var reader = relation.Read(default).GetEnumerator();
        Assert.Throws<InvalidDataException>(() => reader.MoveNext());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void AliasedNestedProjectionRevalidatesUnselectedSiblings(int parallelism)
    {
        Write();
        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "project", input = new { op = "project", input = new { op = "parquet", name = "t" },
                columns = new[] { new { name = "alias", expr = new { col = "parent" } } } },
            columns = new[] { new { name = "value", expr = new { op = "getField", arg = new { col = "alias" }, field = "value" } } }
        });
        var relation = QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(BatchSize: 1) { ParquetParallelism = parallelism });
        using (var first = relation.Read(default).First()) Assert.Null(((Int64Array)first.Column(0)).GetValue(0));
        Write(changed: true);
        using var reader = relation.Read(default).GetEnumerator();
        Assert.Throws<InvalidDataException>(() => reader.MoveNext());
        // Metadata is shared only within this binding, never with another query.
        var rebound = QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(BatchSize: 1) { ParquetParallelism = parallelism });
        using var next = rebound.Read(default).First();
        Assert.Null(((Int64Array)next.Column(0)).GetValue(0));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void PreparedParquetMetadataBindsWithoutReopeningAndStillRevalidates(int parallelism)
    {
        Write();
        var prepared = ParquetScan.Prepare(path);
        var selection = new IcebergFieldSelection();
        Assert.True(selection.CollectExpression(JsonSerializer.SerializeToElement(new
            { op = "getField", arg = new { col = "parent" }, field = "value" })));
        File.Delete(path);
        var relation = ParquetScan.Bind(prepared, ["parent"], null, 1, parallelism, selection: selection);
        Write();
        using (var first = QueryResources.Execute(relation, new(), default, null).First())
            Assert.Single(Assert.IsType<StructType>(first.Schema.FieldsList[0].DataType).Fields);
        Write(changed: true);
        using var reader = QueryResources.Execute(relation, new(), default, null).GetEnumerator();
        Assert.Throws<InvalidDataException>(() => reader.MoveNext());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void PreparedSnapshotMetadataBindsWithoutReopeningAndStillRevalidates(int parallelism)
    {
        Write();
        using var directory = new TemporaryDirectory();
        string metadata = Directory.CreateDirectory(Path.Combine(directory.Path, "_qengine")).FullName;
        string fragments = Directory.CreateDirectory(Path.Combine(metadata, "fragments")).FullName;
        string versions = Directory.CreateDirectory(Path.Combine(metadata, "versions")).FullName;
        string fragment = Guid.NewGuid().ToString("N") + ".parquet";
        string fragmentPath = Path.Combine(fragments, fragment);
        File.Copy(path, fragmentPath);
        var source = ParquetScan.Prepare(path);
        using var bytes = new MemoryStream();
        using (var writer = new ArrowStreamWriter(bytes, source.Schema, leaveOpen: true))
        { writer.WriteStart(); writer.WriteEnd(); }
        string manifest = Path.Combine(versions, "00000000000000000001.json");
        File.WriteAllText(manifest, JsonSerializer.Serialize(new { format = "qengine.parquet.snapshot", formatVersion = 1,
            version = 1, parent = 0, schema = Convert.ToBase64String(bytes.ToArray()), fragments = new[] { fragment } }));
        var prepared = ParquetScan.PrepareSnapshot(manifest, 0, null);
        File.Delete(manifest);
        var relation = ParquetScan.Bind(prepared, ["parent"], null, 1, parallelism);
        using (var first = QueryResources.Execute(relation, new(), default, null).First()) Assert.Equal(1, first.Length);
        Write(changed: true);
        File.Copy(path, fragmentPath, overwrite: true);
        using var reader = QueryResources.Execute(relation, new(), default, null).GetEnumerator();
        Assert.Throws<InvalidDataException>(() => reader.MoveNext());
    }

    public void Dispose() => File.Delete(path);
}
