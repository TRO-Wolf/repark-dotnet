using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests.Evolution;

public sealed class NestedSchemaEvolutionTests
{
    internal const string Schema = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"int"},
          {"id":2,"name":"profile","required":true,"type":{"type":"struct","vendor":"struct-extension","fields":[
            {"id":3,"name":"score","required":true,"type":{"type":"int","vendor":"primitive-extension"},"doc":"score documentation","vendor":{"leaf":true}},
            {"id":4,"name":"name","required":false,"type":"string","aliases":["legacy_name"]},
            {"id":5,"name":"obsolete","required":false,"type":"string"}]}},
          {"id":6,"name":"events","required":false,"type":{"type":"list","element-id":7,"element-required":false,
            "vendor":"list-extension","element":{"type":"struct","fields":[
              {"id":8,"name":"count","required":false,"type":"int"},
              {"id":9,"name":"label","required":false,"type":"string"},
              {"id":10,"name":"obsolete","required":false,"type":"string"}]}}},
          {"id":11,"name":"properties","required":false,"type":{"type":"map","key-id":12,
            "key":{"type":"struct","fields":[
              {"id":13,"name":"region","required":true,"type":"string"},
              {"id":14,"name":"code","required":true,"type":"int"}]},
            "value-id":15,"value-required":false,"vendor":"map-extension","value":{"type":"struct","fields":[
              {"id":16,"name":"weight","required":false,"type":"float"},
              {"id":17,"name":"label","required":false,"type":"string"},
              {"id":18,"name":"obsolete","required":false,"type":"string"}]}}},
          {"id":19,"name":"numbers","required":false,"type":{"type":"list","element-id":20,"element-required":true,
            "element":{"type":"int","vendor":"element-extension"}}},
          {"id":21,"name":"totals","required":false,"type":{"type":"map","key-id":22,"key":"string",
            "value-id":23,"value-required":true,"value":{"type":"decimal(6,2)","vendor":"value-extension"}}},
          {"id":24,"name":"chains","required":false,"type":{"type":"list","element-id":25,"element-required":false,
            "element":{"type":"map","key-id":26,"key":"string","value-id":27,"value-required":false,
              "value":{"type":"list","element-id":28,"element-required":false,"element":{"type":"struct","fields":[
                {"id":29,"name":"value","required":false,"type":"int"},
                {"id":30,"name":"keep","required":false,"type":"string"}]}}}}},
          {"id":31,"name":"other","required":false,"type":{"type":"struct","fields":[
            {"id":32,"name":"count","required":false,"type":"int"},
            {"id":33,"name":"label","required":false,"type":"string"}]}}
        ]}
        """;

    internal static IcebergTableMetadata Metadata(Action<JsonObject>? mutate = null)
    {
        var metadata = IcebergSnapshotCommit.InitialMetadata("file:///warehouse/nested", Schema);
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        root["extension"] = new JsonObject { ["preserved"] = true };
        mutate?.Invoke(root);
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    [Fact]
    public void EvolvesStructListMapAndDeepCollectionPathsByOriginalId()
    {
        var original = Metadata();
        var json = original.RawJson.GetRawText();
        var result = IcebergSchemaEvolution.Apply(original, [
            new("rename", "profile", To: "account"), new("rename", "profile.score", To: "points"),
            new("promote", "profile.score", Type: "long"), new("rename", "profile.name", To: "title"),
            new("move_first", "profile.name"), new("drop", "profile.obsolete"),
            new("add", "profile.added", Type: "string"), new("move_before", "profile.added", RelativeTo: "profile.score"),
            new("rename", "events", To: "activity"), new("rename", "events.element.count", To: "hits"),
            new("promote", "events.element.count", Type: "long"), new("add", "events.element.flag", Type: "boolean"),
            new("move_first", "events.element.flag"), new("drop", "events.element.obsolete"),
            new("rename", "properties", To: "attributes"), new("rename", "properties.value.weight", To: "mass"),
            new("promote", "properties.value.weight", Type: "double"), new("add", "properties.value.tag", Type: "string"),
            new("move_before", "properties.value.tag", RelativeTo: "properties.value.label"), new("drop", "properties.value.obsolete"),
            new("promote", "numbers.element", Type: "long"), new("promote", "totals.value", Type: "decimal(10,2)"),
            new("add", "chains.element.value.element.extra", Type: "string"),
            new("promote", "chains.element.value.element.value", Type: "long")]);

        Assert.Equal(1, result.CurrentSchemaId);
        Assert.Equal(37, result.LastColumnId);
        Assert.Equal(new[] { "title", "added", "points" }, Struct(result, 2).Fields.Select(field => field.Name));
        Assert.Equal(new[] { 4, 34, 3 }, Struct(result, 2).Fields.Select(field => field.Id));
        Assert.Equal(new[] { "flag", "hits", "label" }, Struct(result, 7).Fields.Select(field => field.Name));
        Assert.Equal(new[] { "mass", "tag", "label" }, Struct(result, 15).Fields.Select(field => field.Name));
        Assert.Equal(new[] { "value", "keep", "extra" }, Struct(result, 28).Fields.Select(field => field.Name));
        foreach (var id in new[] { 3, 8, 20, 29 }) Assert.Equal("long", result.CurrentSchema.FindField(id)!.Type.Name);
        Assert.Equal("double", result.CurrentSchema.FindField(16)!.Type.Name);
        Assert.Equal("decimal(10,2)", result.CurrentSchema.FindField(23)!.Type.Name);
        Assert.All(new[] { 34, 35, 36, 37 }, id => Assert.False(result.CurrentSchema.FindField(id)!.Required));
        Assert.Equal(new[] { "legacy_name", "name" }, result.CurrentSchema.FindField(4)!.Aliases);
        Assert.Equal("score documentation", result.CurrentSchema.FindField(3)!.Doc);
        Assert.Equal("account", result.CurrentSchema.FindField(2)!.Name);
        Assert.Equal("activity", result.CurrentSchema.FindField(6)!.Name);
        Assert.Equal("attributes", result.CurrentSchema.FindField(11)!.Name);
        Assert.Equal("region", result.CurrentSchema.FindField(13)!.Name);
        Assert.Equal("int", result.CurrentSchema.FindField(14)!.Type.Name);
        Assert.Equal(json, original.RawJson.GetRawText());
        Assert.Equal(original.RawJson.GetProperty("schemas")[0].GetRawText(), result.RawJson.GetProperty("schemas")[0].GetRawText());
        Assert.Equal(original.LastUpdatedMs, result.LastUpdatedMs);
        Assert.Equal(original.LastSequenceNumber, result.LastSequenceNumber);
        Assert.Equal(original.CurrentSnapshotId, result.CurrentSnapshotId);
        Assert.True(result.RawJson.GetProperty("extension").GetProperty("preserved").GetBoolean());
        var fields = result.RawJson.GetProperty("schemas")[1].GetProperty("fields");
        var profile = fields.EnumerateArray().Single(field => field.GetProperty("id").GetInt32() == 2).GetProperty("type");
        Assert.Equal("struct-extension", profile.GetProperty("vendor").GetString());
        var score = profile.GetProperty("fields").EnumerateArray().Single(field => field.GetProperty("id").GetInt32() == 3);
        Assert.True(score.GetProperty("vendor").GetProperty("leaf").GetBoolean());
        Assert.Equal("primitive-extension", score.GetProperty("type").GetProperty("vendor").GetString());
        Assert.Equal("element-extension", fields[4].GetProperty("type").GetProperty("element").GetProperty("vendor").GetString());
        Assert.Equal("value-extension", fields[5].GetProperty("type").GetProperty("value").GetProperty("vendor").GetString());
    }

    [Fact]
    public void DetectsNestedNoopsAndReordersAddedFieldsWithinTheirOwnScope()
    {
        var original = Metadata();
        Assert.Same(original, IcebergSchemaEvolution.Apply(original, [
            new("move_first", "events.element.count"), new("rename", "properties.value.weight", To: "weight"),
            new("promote", "numbers.element", Type: "int"), new("promote", "totals.value", Type: "decimal( 6 , 2 )")]));
        var result = IcebergSchemaEvolution.Apply(original, [
            new("add", "profile.extra", Type: "int"), new("move_after", "profile.extra", RelativeTo: "profile.score"),
            new("move_before", "profile.obsolete", RelativeTo: "profile.name")]);
        Assert.Equal(new[] { "score", "extra", "obsolete", "name" }, Struct(result, 2).Fields.Select(field => field.Name));
    }

    [Theory]
    [InlineData(".profile.score")]
    [InlineData("profile.score.")]
    [InlineData("profile..score")]
    [InlineData("profile. score")]
    [InlineData("profile.score\n")]
    [InlineData("events.count")]
    [InlineData("properties.weight")]
    [InlineData("events.value.count")]
    [InlineData("properties.element.weight")]
    [InlineData("profile.legacy_name")]
    public void RejectsMalformedImplicitAndAliasPaths(string path) =>
        Invalid(new IcebergSchemaChange("promote", path, Type: "long"));

    [Theory]
    [InlineData("properties.key")]
    [InlineData("properties.key.code")]
    [InlineData("totals.key")]
    [InlineData("chains.element.key")]
    public void ProtectsMapKeysAndEveryDescendant(string path)
    {
        Invalid(new IcebergSchemaChange("rename", path, To: "renamed"));
        Invalid(new IcebergSchemaChange("drop", path));
        Invalid(new IcebergSchemaChange("promote", path, Type: "long"));
        Invalid(new IcebergSchemaChange("move_first", path));
    }

    [Theory]
    [InlineData("properties.key.extra")]
    [InlineData("properties.extra")]
    [InlineData("events.extra")]
    [InlineData("numbers.element.extra")]
    [InlineData("profile.score.extra")]
    public void RequiresAnExistingNonKeyStructForNewFields(string path) =>
        Invalid(new IcebergSchemaChange("add", path, Type: "string"));

    [Theory]
    [InlineData("numbers.element")]
    [InlineData("events.element")]
    [InlineData("totals.value")]
    [InlineData("properties.value")]
    public void ReservesCollectionSyntheticNamesAndPositions(string path)
    {
        Invalid(new IcebergSchemaChange("rename", path, To: "other"));
        Invalid(new IcebergSchemaChange("drop", path));
        Invalid(new IcebergSchemaChange("move_first", path));
    }

    [Fact]
    public void RejectsStaleNamesCrossScopeReordersDuplicatesAndEmptyStructsAtomically()
    {
        Invalid(new IcebergSchemaChange("rename", "profile.score", To: "profile.points"));
        Invalid(new IcebergSchemaChange("rename", "profile.score", To: "name"));
        Invalid(new IcebergSchemaChange("rename", "profile.score", To: "legacy_name"));
        Invalid(new IcebergSchemaChange("rename", "profile", To: "account"), new("promote", "account.score", Type: "long"));
        Invalid(new IcebergSchemaChange("rename", "profile.score", To: "points"), new("promote", "profile.points", Type: "long"));
        Invalid(new IcebergSchemaChange("move_after", "profile.score", RelativeTo: "other.count"));
        Invalid(new IcebergSchemaChange("move_before", "events.element.count", RelativeTo: "properties.value.weight"));
        Invalid(new IcebergSchemaChange("move_before", "profile.score", RelativeTo: "score"));
        Invalid(new IcebergSchemaChange("add", "profile.extra", Type: "string"), new("move_before", "profile.extra", RelativeTo: "other.count"));
        Invalid(new IcebergSchemaChange("drop", "profile.score"), new("drop", "profile.name"), new("drop", "profile.obsolete"));
        Invalid(new IcebergSchemaChange("drop", "chains.element.value.element.value"), new("drop", "chains.element.value.element.keep"));
        Invalid(new IcebergSchemaChange("promote", "numbers.element", Type: "long"), new("promote", "numbers.element", Type: "long"));
        Invalid(new IcebergSchemaChange("promote", "properties.value.weight", Type: "long"));
        Invalid(new IcebergSchemaChange("promote", "totals.value", Type: "decimal(10,3)"));
        Invalid(new IcebergSchemaChange("promote", "events.element", Type: "long"));
    }

    [Fact]
    public void RejectsDroppedAncestorEditsRegardlessOfOperationOrder()
    {
        Invalid(new IcebergSchemaChange("drop", "profile"), new("promote", "profile.score", Type: "long"));
        Invalid(new IcebergSchemaChange("rename", "profile.score", To: "points"), new("drop", "profile"));
        Invalid(new IcebergSchemaChange("drop", "profile.score"), new("drop", "profile"));
        Invalid(new IcebergSchemaChange("add", "events.element.extra", Type: "string"), new("drop", "events"));
        Invalid(new IcebergSchemaChange("drop", "properties"), new("add", "properties.value.extra", Type: "string"));
        Invalid(new IcebergSchemaChange("move_first", "events.element.count"), new("drop", "events.element.count"));
        Invalid(new IcebergSchemaChange("drop", "events.element.count"), new("move_after", "events.element.label", RelativeTo: "events.element.count"));
        Invalid(new IcebergSchemaChange("drop", "profile.score"), new("rename", "profile.score", To: "points"));
    }

    [Fact]
    public void ProtectsNestedIdentifiersAndAllHistoricalPartitionAndSortSources()
    {
        var identifiers = Metadata(root => root["schemas"]![0]!["identifier-field-ids"] = new JsonArray(3));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(identifiers, [new("drop", "profile")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(identifiers, [new("drop", "profile.score")]));
        var promoted = IcebergSchemaEvolution.Apply(identifiers, [new("promote", "profile.score", Type: "long")]);
        Assert.Equal(new[] { 3 }, promoted.CurrentSchema.IdentifierFieldIds);

        var referenced = Metadata(root =>
        {
            root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":3,"field-id":1000,"name":"scores","transform":"bucket[8]"}]""");
            root["partition-specs"]!.AsArray().Add(JsonNode.Parse("""{"spec-id":1,"fields":[]}"""));
            root["default-spec-id"] = 1;
            root["last-partition-id"] = 1000;
            root["sort-orders"]!.AsArray().Add(JsonNode.Parse("""{"order-id":1,"fields":[{"source-id":32,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}"""));
        });
        foreach (var column in new[] { "profile", "profile.score", "other", "other.count" })
            Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(referenced, [new("drop", column)]));
        foreach (var column in new[] { "profile.score", "other.count" })
            Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(referenced, [new("promote", column, Type: "long")]));
        var renamed = IcebergSchemaEvolution.Apply(referenced, [new("rename", "profile", To: "account"), new("rename", "profile.score", To: "points")]);
        Assert.Equal(3, renamed.PartitionSpecs[0].Fields[0].SourceId);
    }

    [Fact]
    public void LeavesUnrelatedLiteralDottedNamesUntouchedAndNeverResolvesThemAsSegments()
    {
        var original = Metadata(root =>
        {
            root["schemas"]![0]!["fields"]!.AsArray().Add(JsonNode.Parse("""{"id":34,"name":"literal.dot","required":false,"type":"int"}"""));
            root["schemas"]![0]!["fields"]![1]!["type"]!["fields"]!.AsArray().Add(JsonNode.Parse("""{"id":35,"name":"literal.dot","required":false,"type":"int"}"""));
            root["last-column-id"] = 35;
        });
        var result = IcebergSchemaEvolution.Apply(original, [new("rename", "id", To: "key")]);
        Assert.Equal("literal.dot", result.CurrentSchema.FindField(34)!.Name);
        Assert.Equal("literal.dot", result.CurrentSchema.FindField(35)!.Name);
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("promote", "literal.dot", Type: "long")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("promote", "profile.literal.dot", Type: "long")]));
    }

    private static IcebergStructType Struct(IcebergTableMetadata metadata, int id) =>
        Assert.IsType<IcebergStructType>(metadata.CurrentSchema.FindField(id)!.Type);

    [Theory]
    [InlineData("profile.future", "add", "profile.future", "string", null)]
    [InlineData("profile.future", "rename", "profile.score", null, "future")]
    [InlineData("renamed.element", "rename", "numbers", null, "renamed")]
    public void RejectsFinalPathCollisionsWithImportedDottedNames(string literalName, string op, string column, string? type, string? to)
    {
        var original = Metadata(root =>
        {
            root["schemas"]![0]!["fields"]!.AsArray().Add(new JsonObject
            {
                ["id"] = 34, ["name"] = literalName, ["required"] = false, ["type"] = "string"
            });
            root["last-column-id"] = 34;
        });
        var json = original.RawJson.GetRawText();
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new(op, column, Type: type, To: to)]));
        Assert.Equal(json, original.RawJson.GetRawText());
    }

    private static void Invalid(params IcebergSchemaChange[] changes)
    {
        var metadata = Metadata();
        var json = metadata.RawJson.GetRawText();
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(metadata, changes));
        Assert.Equal(json, metadata.RawJson.GetRawText());
    }
}
