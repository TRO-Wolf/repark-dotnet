using Xunit;

namespace QEngine.Iceberg.Tests.Partitions;

public sealed class InitialPartitionSpecTests
{
    private const string Schema = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":10,"name":"created","required":false,"type":"timestamptz"},
          {"id":20,"name":"nested","required":false,"type":{"type":"struct","fields":[
            {"id":30,"name":"label","required":false,"type":"string"}]}},
          {"id":40,"name":"shipped","required":false,"type":"date"}]}
        """;

    [Fact]
    public void DirectBindingUsesSchemaIdsAndOneInitialSpec()
    {
        var changes = IcebergPartitionEvolution.Normalize([
            new("add", "label_trunc", "nested.label", "truncate[03]"),
            new("add", "created_day", "created", "day"),
            new("add", "shipped_month", "shipped", "month"),
            new("add", "label_bucket", "nested.label", "bucket[16]")]);
        var metadata = IcebergSnapshotCommit.InitialMetadata("file:///warehouse/one", Schema, changes);
        var spec = Assert.Single(metadata.PartitionSpecs);
        Assert.Equal(0, spec.SpecId);
        Assert.Equal(0, metadata.DefaultSpecId);
        Assert.Equal(1003, metadata.LastPartitionId);
        Assert.False(IcebergInitialPartitionSpec.HasRedundantTimeFields(spec));
        Assert.Equal([1000, 1001, 1002, 1003], spec.Fields.Select(f => f.FieldId));
        Assert.Equal([30, 10, 40, 30], spec.Fields.Select(f => f.SourceId));
        Assert.Equal(["truncate[3]", "day", "month", "bucket[16]"], spec.Fields.Select(f => f.Transform));
        var evolved = IcebergPartitionEvolution.Apply(
            IcebergSnapshotCommit.InitialMetadata("file:///warehouse/two", Schema), changes);
        Assert.Equal(evolved.PartitionSpecs.Single(p => p.SpecId == evolved.DefaultSpecId).Fields, spec.Fields);
    }

    [Theory]
    [InlineData("year", "month")]
    [InlineData("day", "hour")]
    [InlineData("hour", "year")]
    public async Task ConflictingTimeTransformsCannotStage(string first, string second)
    {
        var root = Directory.CreateTempSubdirectory("qengine-create-");
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root.FullName, ["lab"]);
            catalog.CreateNamespace("lab");
            var request = new IcebergWriteRequest(["lab", "events"], IcebergWriteMode.Create, Guid.NewGuid(), Schema,
                InitialPartition: [new("add", "a", "created", first), new("add", "b", "created", second)]);
            var error = await Assert.ThrowsAsync<ArgumentException>(() =>
                catalog.WriteAsync(request, (_, _, _, _) => throw new InvalidOperationException("Must not stage")));
            Assert.Contains("time partition", error.Message);
            Assert.False(catalog.TableExists(["lab", "events"]));
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void DuplicateTransformsAndNameCollisionsFailBeforePublication()
    {
        IcebergPartitionChange[][] invalid =
        [
            [new("add", "a", "created", "day"), new("add", "b", "created", "day")],
            [new("add", "a", "created", "day"), new("add", "a", "shipped", "year")],
            [new("add", "created", "shipped", "identity")],
            [new("add", "a", "nested", "identity")],
            [new("add", "a", "created", "void")],
            [new("remove", "created")]
        ];
        foreach (var changes in invalid)
            Assert.Throws<ArgumentException>(() => IcebergSnapshotCommit.InitialMetadata(
                "file:///warehouse/invalid", Schema, IcebergPartitionEvolution.Normalize(changes)));
    }
}
