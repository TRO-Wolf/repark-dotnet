using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests.Evolution;

public sealed class NestedEvolutionMappingTests
{
    private const string Schema = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":2,"name":"details","required":false,"type":{"type":"struct","fields":[
            {"id":3,"name":"code","required":false,"type":"string"}]}},
          {"id":4,"name":"other","required":false,"type":{"type":"struct","fields":[
            {"id":5,"name":"code","required":false,"type":"string"}]}},
          {"id":6,"name":"items","required":false,"type":{"type":"list","element-id":7,"element-required":false,
            "element":{"type":"struct","fields":[{"id":8,"name":"code","required":false,"type":"string"}]}}},
          {"id":9,"name":"lookup","required":false,"type":{"type":"map","key-id":10,"key":"string",
            "value-id":11,"value-required":false,"value":{"type":"struct","fields":[
              {"id":12,"name":"code","required":false,"type":"string"}]}}}
        ]}
        """;

    private const string Mapping = """
        [{"field-id":1,"names":["id"]},
         {"field-id":2,"names":["details","old_details"],"vendor":{"parent":true},"fields":[
           {"field-id":3,"names":["code","legacy_code"],"vendor":{"leaf":[1,2]}}]},
         {"field-id":4,"names":["other"],"fields":[{"field-id":5,"names":["code"]}]},
         {"field-id":6,"names":["items"],"fields":[{"field-id":7,"names":["element"],"vendor":"element-extension","fields":[
           {"field-id":8,"names":["code","legacy_code"]}]}]},
         {"field-id":9,"names":["lookup"],"fields":[
           {"field-id":10,"names":["key"],"vendor":{"key":true}},
           {"field-id":11,"names":["value"],"fields":[{"field-id":12,"names":["code","legacy_code"]}]}]}]
        """;

    [Fact]
    public void LeavesAbsentNameMappingUntouched()
    {
        var metadata = Metadata(mapping: null);
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        var original = root.DeepClone();
        var mapping = IcebergEvolutionMapping.Load(metadata);
        mapping.Add([int.MaxValue], 100, "anything");
        mapping.Rename([int.MaxValue], 100, "before", "after");
        mapping.Save(root);
        Assert.True(JsonNode.DeepEquals(original, root));
    }

    [Theory]
    [InlineData("[]")]
    [InlineData("""
        [{"field-id":2,"names":["old_details"],"vendor":{"partial":true}},
         {"field-id":6,"names":["items"],"fields":[{"field-id":7,"names":["element"]}]},
         {"field-id":9,"names":["lookup"],"fields":[{"field-id":10,"names":["key"]}]}]
        """)]
    public void CompletesPartialStructListAndMapPathsById(string json)
    {
        var metadata = Metadata(json);
        var mapping = IcebergEvolutionMapping.Load(metadata);
        mapping.Rename([], 2, "details", "profile");
        mapping.Rename([2], 3, "code", "label");
        mapping.Rename([6, 7], 8, "code", "label");
        mapping.Rename([9, 11], 12, "code", "label");
        mapping.Add([2], 13, "extra");
        var result = Save(metadata, mapping);
        Assert.Contains("profile", Entry(result.NameMapping, 2).Names);
        Assert.Contains("details", Entry(result.NameMapping, 2).Names);
        Assert.Equal(new[] { "code", "label" }, Entry(result.NameMapping, 2, 3).Names);
        Assert.Equal(new[] { "extra" }, Entry(result.NameMapping, 2, 13).Names);
        Assert.Equal(new[] { "element" }, Entry(result.NameMapping, 6, 7).Names);
        Assert.Equal(new[] { "code", "label" }, Entry(result.NameMapping, 6, 7, 8).Names);
        Assert.Equal(new[] { "value" }, Entry(result.NameMapping, 9, 11).Names);
        Assert.Equal(new[] { "code", "label" }, Entry(result.NameMapping, 9, 11, 12).Names);
        Assert.DoesNotContain(result.NameMapping, entry => entry.FieldId is 3 or 7 or 8 or 11 or 12 or 13);
        if (json != "[]")
            Assert.True(RawEntry(result, 2).GetProperty("vendor").GetProperty("partial").GetBoolean());
    }

    [Fact]
    public void RetainsScopedHistoricalAliasesAndEveryMappingExtension()
    {
        var metadata = Metadata();
        var original = metadata.RawJson.GetRawText();
        var mapping = IcebergEvolutionMapping.Load(metadata);
        mapping.Rename([2], 3, "code", "label");
        mapping.Rename([6, 7], 8, "code", "label");
        mapping.Rename([9, 11], 12, "code", "label");
        mapping.Add([4], 13, "legacy_code");
        mapping.Add([], 14, "code");
        var result = Save(metadata, mapping);
        Assert.Equal(new[] { "code", "legacy_code", "label" }, Entry(result.NameMapping, 2, 3).Names);
        Assert.Equal(new[] { "code", "legacy_code", "label" }, Entry(result.NameMapping, 6, 7, 8).Names);
        Assert.Equal(new[] { "code", "legacy_code", "label" }, Entry(result.NameMapping, 9, 11, 12).Names);
        Assert.Equal(new[] { "legacy_code" }, Entry(result.NameMapping, 4, 13).Names);
        Assert.Equal(new[] { "code" }, Entry(result.NameMapping, 14).Names);
        Assert.True(RawEntry(result, 2).GetProperty("vendor").GetProperty("parent").GetBoolean());
        Assert.Equal("[1,2]", RawEntry(result, 2, 3).GetProperty("vendor").GetProperty("leaf").GetRawText());
        Assert.Equal("element-extension", RawEntry(result, 6, 7).GetProperty("vendor").GetString());
        Assert.True(RawEntry(result, 9, 10).GetProperty("vendor").GetProperty("key").GetBoolean());
        Assert.Equal(original, metadata.RawJson.GetRawText());
    }

    [Theory]
    [InlineData("details.code", "details.legacy_code")]
    [InlineData("items.element.code", "items.element.legacy_code")]
    [InlineData("lookup.value.code", "lookup.value.legacy_code")]
    public void PreventsHistoricalNamesFromBeingAssignedToDifferentIds(string path, string historicalPath)
    {
        var metadata = Metadata();
        var original = metadata.RawJson.GetRawText();
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(metadata,
            [new("add", historicalPath, Type: "string")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(metadata,
            [new("drop", path), new("add", path, Type: "string")]));
        var renamed = IcebergSchemaEvolution.Apply(metadata, [new("rename", path, To: "label")]);
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(renamed,
            [new("add", path, Type: "string")]));
        Assert.Equal(original, metadata.RawJson.GetRawText());
    }

    [Fact]
    public void ReservesUnassignedAliasesAndRejectsIdsUnderAnotherParent()
    {
        var metadata = Metadata("""
            [{"field-id":2,"names":["details"],"fields":[{"names":["retired"]},{"field-id":3,"names":["code"]}]}]
            """);
        var mapping = IcebergEvolutionMapping.Load(metadata);
        Assert.Throws<ArgumentException>(() => mapping.Add([2], 13, "retired"));
        Assert.Throws<ArgumentException>(() => mapping.Rename([2], 3, "code", "retired"));
        var misplaced = IcebergEvolutionMapping.Load(Metadata("""[{"field-id":3,"names":["code"]}]"""));
        Assert.Throws<ArgumentException>(() => misplaced.Rename([2], 3, "code", "label"));
    }

    [Theory]
    [InlineData("[]")]
    [InlineData("""[{"field-id":6,"names":["old_items"],"vendor":{"retained":true}}]""")]
    public void RetainsDroppedSubtreesInPartialMappingsAndPreventsNameReuse(string json)
    {
        var metadata = Metadata(json);
        var result = IcebergSchemaEvolution.Apply(metadata,
            [new("drop", "details"), new("drop", "items"), new("drop", "lookup")]);
        Assert.Equal(new[] { "code" }, Entry(result.NameMapping, 2, 3).Names);
        Assert.Equal(new[] { "element" }, Entry(result.NameMapping, 6, 7).Names);
        Assert.Equal(new[] { "code" }, Entry(result.NameMapping, 6, 7, 8).Names);
        Assert.Equal(new[] { "key" }, Entry(result.NameMapping, 9, 10).Names);
        Assert.Equal(new[] { "code" }, Entry(result.NameMapping, 9, 11, 12).Names);
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(result,
            [new("add", "details", Type: "string")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(metadata,
            [new("drop", "items"), new("add", "items", Type: "string")]));
        if (json != "[]")
        {
            Assert.Equal(new[] { "old_items", "items" }, Entry(result.NameMapping, 6).Names);
            Assert.True(RawEntry(result, 6).GetProperty("vendor").GetProperty("retained").GetBoolean());
        }
        Assert.Equal(json, metadata.Properties["schema.name-mapping.default"]);
    }

    [Fact]
    public void DroppingWithoutNameMappingDoesNotCreateOneOrPreventNameReuse()
    {
        var result = IcebergSchemaEvolution.Apply(Metadata(mapping: null),
            [new("drop", "details"), new("add", "details", Type: "string")]);
        Assert.Empty(result.NameMapping);
        Assert.False(result.Properties.ContainsKey("schema.name-mapping.default"));
        Assert.Equal(13, Assert.Single(result.CurrentSchema.Fields, field => field.Name == "details").Id);
    }

    [Fact]
    public void AppliesParentAndChildRenamesWithOriginalPathsAndScopedAdditions()
    {
        var metadata = Metadata();
        var result = IcebergSchemaEvolution.Apply(metadata,
        [
            new("rename", "details", To: "profile"), new("rename", "details.code", To: "label"),
            new("rename", "items", To: "entries"), new("rename", "items.element.code", To: "label"),
            new("rename", "lookup.value.code", To: "label"), new("add", "details.extra", Type: "int"),
            new("add", "other.legacy_code", Type: "string"), new("add", "items.element.extra", Type: "int"),
            new("add", "lookup.value.extra", Type: "int")
        ]);
        Assert.Equal(new[] { "details", "old_details", "profile" }, Entry(result.NameMapping, 2).Names);
        Assert.Equal(new[] { "items", "entries" }, Entry(result.NameMapping, 6).Names);
        Assert.Equal(new[] { "code", "legacy_code", "label" }, Entry(result.NameMapping, 2, 3).Names);
        Assert.Equal(new[] { "extra" }, Entry(result.NameMapping, 2, 13).Names);
        Assert.Equal(new[] { "legacy_code" }, Entry(result.NameMapping, 4, 14).Names);
        Assert.Equal(new[] { "extra" }, Entry(result.NameMapping, 6, 7, 15).Names);
        Assert.Equal(new[] { "extra" }, Entry(result.NameMapping, 9, 11, 16).Names);
        Assert.Equal("profile", result.CurrentSchema.FindField(2)!.Name);
        Assert.Equal("entries", result.CurrentSchema.FindField(6)!.Name);
        Assert.Equal("label", result.CurrentSchema.FindField(12)!.Name);
        Assert.Equal("details", metadata.CurrentSchema.FindField(2)!.Name);
    }

    [Fact]
    public async Task PersistsNestedMappingAndReplaysAfterLaterEvolutionAndReopen()
    {
        var root = Directory.CreateTempSubdirectory("qengine-nested-mapping-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["lab"]);
            catalog.CreateNamespace("lab");
            string[] identifier = ["lab", "events"];
            var directory = Path.Combine(catalog.Files.Warehouse, "lab", "events", "metadata");
            Directory.CreateDirectory(directory);
            var metadata = Metadata(location: new Uri(Path.GetDirectoryName(directory)!).AbsoluteUri);
            var initialPath = Path.Combine(directory, "v1.metadata.json");
            File.WriteAllText(initialPath, metadata.RawJson.GetRawText());
            catalog.Publish(new("lab", "events", Guid.NewGuid(), "fixture", null, new Uri(initialPath).AbsoluteUri,
                metadata.TableUuid, null, 0), default);
            var request = new IcebergSchemaEvolutionRequest(identifier, Guid.NewGuid(), metadata.TableUuid, null, 0,
                [new("rename", "items.element.code", To: "label"), new("add", "lookup.value.extra", Type: "long")]);
            var receipt = await catalog.EvolveSchemaAsync(request);
            var evolved = await catalog.LoadTableAsync(identifier);
            Assert.Equal(new[] { "code", "legacy_code", "label" }, Entry(evolved.Metadata.NameMapping, 6, 7, 8).Names);
            Assert.Equal(new[] { "extra" }, Entry(evolved.Metadata.NameMapping, 9, 11, 13).Names);
            var filesBefore = Directory.GetFiles(directory).Order(StringComparer.Ordinal).ToArray();
            var stale = request with { OperationId = Guid.NewGuid() };
            await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.EvolveSchemaAsync(stale));
            Assert.Null(catalog.ReconcileSchema(identifier, stale.OperationId));
            var conflict = request with
            {
                OperationId = Guid.NewGuid(), ExpectedSchemaId = evolved.Metadata.CurrentSchemaId,
                Changes = [new("add", "items.element.legacy_code", Type: "string")]
            };
            await Assert.ThrowsAsync<ArgumentException>(() => catalog.EvolveSchemaAsync(conflict));
            Assert.Null(catalog.ReconcileSchema(identifier, conflict.OperationId));
            Assert.Equal(filesBefore, Directory.GetFiles(directory).Order(StringComparer.Ordinal).ToArray());
            await catalog.EvolveSchemaAsync(request with
            {
                OperationId = Guid.NewGuid(), ExpectedSchemaId = evolved.Metadata.CurrentSchemaId,
                Changes = [new("rename", "lookup", To: "dictionary")]
            });
            var reopened = IcebergLocalCatalog.OpenWritable(root, ["lab"]);
            Assert.Equal(receipt with { Replayed = true }, await reopened.EvolveSchemaAsync(request));
            var current = await reopened.LoadTableAsync(identifier);
            Assert.Equal(2, current.Metadata.CurrentSchemaId);
            Assert.Equal(new[] { "lookup", "dictionary" }, Entry(current.Metadata.NameMapping, 9).Names);
            Assert.Equal(new[] { "extra" }, Entry(current.Metadata.NameMapping, 9, 11, 13).Names);
            await Assert.ThrowsAsync<IcebergConflictException>(() => reopened.EvolveSchemaAsync(request with
            {
                Changes = [new("rename", "items.element.code", To: "different")]
            }));
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    private static IcebergTableMetadata Metadata(string? mapping = Mapping, string location = "file:///warehouse/nested")
    {
        var metadata = IcebergSnapshotCommit.InitialMetadata(location, Schema);
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        if (mapping is not null) root["properties"]!["schema.name-mapping.default"] = mapping;
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    private static IcebergTableMetadata Save(IcebergTableMetadata metadata, IcebergEvolutionMapping mapping)
    {
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        mapping.Save(root);
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    private static IcebergNameMapping Entry(IReadOnlyList<IcebergNameMapping> entries, params int[] ids)
    {
        IcebergNameMapping? result = null;
        foreach (var id in ids)
        {
            result = entries.Single(entry => entry.FieldId == id);
            entries = result.Fields;
        }
        return result!;
    }

    private static JsonElement RawEntry(IcebergTableMetadata metadata, params int[] ids)
    {
        using var document = JsonDocument.Parse(metadata.Properties["schema.name-mapping.default"]);
        var entries = document.RootElement;
        JsonElement result = default;
        foreach (var id in ids)
        {
            result = entries.EnumerateArray().Single(entry => entry.TryGetProperty("field-id", out var fieldId) && fieldId.GetInt32() == id);
            if (result.TryGetProperty("fields", out var children)) entries = children;
        }
        return result.Clone();
    }
}
