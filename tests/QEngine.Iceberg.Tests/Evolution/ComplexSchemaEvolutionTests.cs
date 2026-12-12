using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests.Evolution;

public sealed class ComplexSchemaEvolutionTests
{
    private const string ComplexType = """
        {"type":"struct","fields":[{"name":"events","type":{"type":"list","element":{
          "type":"map","key":"string","value":{"type":"struct","fields":[
            {"name":"code","required":true,"type":"long"},{"name":"note","type":"string"}]}}}}]}
        """;

    [Fact]
    public void AddsCompleteSubtreesWithUniqueRecursiveIdsAndScopedNameMapping()
    {
        var original = NestedSchemaEvolutionTests.Metadata(root => root["properties"]!["schema.name-mapping.default"] = "[]");
        var before = original.RawJson.GetRawText();
        var result = IcebergSchemaEvolution.Apply(original,
        [
            new("add", "profile.audit", Type: ComplexType), new("move_first", "profile.audit"),
            new("add", "events.element.extra", Type: """{"type":"map","key":"long","value":{"type":"list","element":"int"}}""")
        ]);
        Assert.Equal(44, result.LastColumnId);
        Assert.Equal(Enumerable.Range(34, 11), Enumerable.Range(34, 11).Select(id => result.CurrentSchema.FindField(id)!.Id));
        Assert.Equal(34, Assert.IsType<IcebergStructType>(result.CurrentSchema.FindField(2)!.Type).Fields[0].Id);
        foreach (var id in new[] { 34, 35, 36, 38, 40, 41, 43, 44 })
            Assert.False(result.CurrentSchema.FindField(id)!.Required);
        foreach (var id in new[] { 37, 39, 42 }) Assert.True(result.CurrentSchema.FindField(id)!.Required);
        Assert.Equal("long", result.CurrentSchema.FindField(39)!.Type.Name);
        Assert.Equal("int", result.CurrentSchema.FindField(44)!.Type.Name);
        Assert.Equal("code", Mapping(result.NameMapping, 2, 34, 35, 36, 38, 39).Names.Single());
        Assert.Equal("key", Mapping(result.NameMapping, 6, 7, 41, 42).Names.Single());
        Assert.Equal("element", Mapping(result.NameMapping, 6, 7, 41, 43, 44).Names.Single());
        Assert.Equal(before, original.RawJson.GetRawText());
        Assert.Equal(original.RawJson.GetProperty("schemas")[0].GetRawText(), result.RawJson.GetProperty("schemas")[0].GetRawText());
    }

    [Fact]
    public void UsesTheHistoricalIdHighWaterMarkAndRejectsExhaustion()
    {
        var original = NestedSchemaEvolutionTests.Metadata(root => root["last-column-id"] = 100);
        var result = IcebergSchemaEvolution.Apply(original, [new("add", "audit", Type: ComplexType)]);
        Assert.Equal(101, result.CurrentSchema.Fields.Last().Id);
        Assert.Equal(107, result.LastColumnId);
        var exhausted = NestedSchemaEvolutionTests.Metadata(root => root["last-column-id"] = int.MaxValue - 201);
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(exhausted, [new("add", "audit", Type: ComplexType)]));
        Assert.Equal(int.MaxValue - 201, exhausted.LastColumnId);
    }

    [Fact]
    public void RelaxesFieldsElementsAndValuesWithoutChangingHistoricalRequirements()
    {
        var original = NestedSchemaEvolutionTests.Metadata();
        IcebergSchemaChange[] changes =
        [
            new("make_optional", "profile"), new("make_optional", "profile.score"),
            new("make_optional", "numbers.element"), new("make_optional", "totals.value")
        ];
        var result = IcebergSchemaEvolution.Apply(original, changes);
        foreach (var id in new[] { 2, 3, 20, 23 })
        {
            Assert.True(original.CurrentSchema.FindField(id)!.Required);
            Assert.False(result.CurrentSchema.FindField(id)!.Required);
            Assert.True(result.Schemas[0].FindField(id)!.Required);
        }
        Assert.Same(result, IcebergSchemaEvolution.Apply(result, changes));
        Assert.Equal(original.LastColumnId, result.LastColumnId);
        Assert.True(result.CurrentSchema.FindField(22)!.Required);
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("make_required", "profile.name")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("make_optional", "totals.key")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("make_optional", "properties.key.region")]));
        var identifiers = NestedSchemaEvolutionTests.Metadata(root => root["schemas"]![0]!["identifier-field-ids"] = new JsonArray(3));
        foreach (var path in new[] { "profile", "profile.score" })
            Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(identifiers, [new("make_optional", path)]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original,
            [new("make_optional", "profile.score"), new("drop", "profile")]));
    }

    [Theory]
    [InlineData("{broken")]
    [InlineData("""{"type":"struct","fields":[]}""")]
    [InlineData("""{"type":"struct","fields":[{"id":100,"name":"x","type":"long"}]}""")]
    [InlineData("""{"type":"struct","fields":[{"name":"x","type":"long"},{"name":"x","type":"string"}]}""")]
    [InlineData("""{"type":"struct","fields":[{"name":"literal.dot","type":"long"}]}""")]
    [InlineData("""{"type":"struct","fields":[{"name":"x","type":"long","required":"true"}]}""")]
    [InlineData("""{"type":"struct","fields":[{"name":"x","type":"long","initial-default":5}]}""")]
    [InlineData("""{"type":"list","element":"int","element-id":99}""")]
    [InlineData("""{"type":"list","element":"int","element-required":null}""")]
    [InlineData("""{"type":"map","key":"string","value":"long","key-required":false}""")]
    [InlineData("""{"type":"map","key":{"type":"struct","fields":[{"name":"x","type":"int"}]},"value":"long"}""")]
    [InlineData("""{"type":"map","key":"string"}""")]
    [InlineData("""{"type":"list","type":"list","element":"int"}""")]
    public void RejectsInvalidDescriptorsWithoutMutatingMetadata(string type)
    {
        var original = NestedSchemaEvolutionTests.Metadata();
        var before = original.RawJson.GetRawText();
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original,
            [new("add", "good", Type: "long"), new("add", "bad", Type: type)]));
        Assert.Equal(before, original.RawJson.GetRawText());
    }

    [Fact]
    public void RejectsOversizedAndDeepDescriptorsBeforeChangingMetadata()
    {
        var original = NestedSchemaEvolutionTests.Metadata();
        var before = original.RawJson.GetRawText();
        var tooDeep = JsonValue.Create("long")!.AsValue().ToJsonString();
        for (var index = 0; index < 33; index++) tooDeep = "{\"type\":\"list\",\"element\":" + tooDeep + "}";
        var wide = new JsonObject
        {
            ["type"] = "struct", ["fields"] = new JsonArray(Enumerable.Range(0, 1024).Select(index =>
                (JsonNode)new JsonObject { ["name"] = "field" + index, ["type"] = "int" }).ToArray())
        }.ToJsonString();
        foreach (var type in new[] { tooDeep, wide, new string(' ', 1_048_577) })
            Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("add", "audit", Type: type)]));

        JsonNode nested = JsonValue.Create("long")!;
        for (var index = 0; index < 20; index++)
            nested = new JsonObject { ["type"] = "struct", ["fields"] = new JsonArray(new JsonObject { ["name"] = "child", ["type"] = nested }) };
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original,
            [new("add", "chains.element.value.element.audit", Type: nested.ToJsonString())]));
        Assert.Equal(before, original.RawJson.GetRawText());
    }

    [Fact]
    public async Task CommitsCanonicalDescriptorsAndReplaysAfterReopenAndLaterChanges()
    {
        var root = Directory.CreateTempSubdirectory("qengine-complex-evolution-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["lab"]);
            catalog.CreateNamespace("lab");
            string[] identifier = ["lab", "events"];
            var directory = Directory.CreateDirectory(Path.Combine(catalog.Files.Warehouse, "lab", "events", "metadata")).FullName;
            var metadata = IcebergSnapshotCommit.InitialMetadata(new Uri(Path.GetDirectoryName(directory)!).AbsoluteUri, NestedSchemaEvolutionTests.Schema);
            var path = Path.Combine(directory, "initial.metadata.json");
            File.WriteAllText(path, metadata.RawJson.GetRawText());
            catalog.Publish(new("lab", "events", Guid.NewGuid(), "synthetic-fixture", null, new Uri(path).AbsoluteUri, metadata.TableUuid, null, 0), default);
            var request = new IcebergSchemaEvolutionRequest(identifier, Guid.NewGuid(), metadata.TableUuid, null, 0,
                [new("add", "audit", Type: ComplexType), new("make_optional", "profile.score")]);
            var receipt = await catalog.EvolveSchemaAsync(request);
            Assert.Equal(1, receipt.Rows);
            await catalog.EvolveSchemaAsync(request with { OperationId = Guid.NewGuid(), ExpectedSchemaId = 1, Changes = [new("rename", "audit", To: "history")] });
            var reopened = IcebergLocalCatalog.OpenWritable(root, ["lab"]);
            var canonical = JsonNode.Parse(ComplexType)!.ToJsonString(new JsonSerializerOptions { WriteIndented = true });
            Assert.Equal(receipt with { Replayed = true }, await reopened.EvolveSchemaAsync(request with
            {
                Changes = [new("add", "audit", Type: canonical), new("make_optional", "profile.score")]
            }));
            Assert.Equal(receipt with { Replayed = true }, reopened.ReconcileSchema(identifier, request.OperationId));
            var before = Directory.GetFiles(directory).Order(StringComparer.Ordinal).ToArray();
            await Assert.ThrowsAsync<IcebergConflictException>(() => reopened.EvolveSchemaAsync(request with { Changes = [new("add", "audit", Type: "long")] }));
            var invalid = request with { OperationId = Guid.NewGuid(), ExpectedSchemaId = 2, Changes = [new("add", "invalid", Type: """{"type":"struct","fields":[]}""")] };
            await Assert.ThrowsAsync<ArgumentException>(() => reopened.EvolveSchemaAsync(invalid));
            Assert.Null(reopened.ReconcileSchema(identifier, invalid.OperationId));
            await Assert.ThrowsAsync<IcebergConflictException>(() => reopened.EvolveSchemaAsync(request with { OperationId = Guid.NewGuid() }));
            Assert.Equal(before, Directory.GetFiles(directory).Order(StringComparer.Ordinal).ToArray());
            Assert.Equal(2, (await reopened.LoadTableAsync(identifier)).Metadata.CurrentSchemaId);
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    private static IcebergNameMapping Mapping(IReadOnlyList<IcebergNameMapping> mappings, params int[] ids)
    {
        IcebergNameMapping? result = null;
        foreach (var id in ids)
        {
            result = mappings.Single(mapping => mapping.FieldId == id);
            mappings = result.Fields;
        }
        return result!;
    }
}
