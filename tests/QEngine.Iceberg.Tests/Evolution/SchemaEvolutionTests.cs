using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests.Evolution;

public sealed class SchemaEvolutionTests
{
    internal const string Schema = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"int"},
          {"id":2,"name":"rate","required":false,"type":"float"},
          {"id":3,"name":"amount","required":false,"type":"decimal(6,2)"},
          {"id":4,"name":"label","required":false,"type":"string","doc":"preserved documentation","vendor":{"x":1}}
        ]}
        """;

    internal static IcebergTableMetadata Metadata(Action<JsonObject>? mutate = null)
    {
        var metadata = IcebergSnapshotCommit.InitialMetadata("file:///warehouse/events", Schema);
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        root["extension"] = new JsonObject { ["preserved"] = true };
        mutate?.Invoke(root);
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    internal static IcebergSchemaChange[] Packet() => [
        new("rename", "label", To: "note"), new("move_first", "label"),
        new("promote", "id", Type: "long"), new("promote", "rate", Type: "double"),
        new("promote", "amount", Type: "decimal(10,2)"), new("add", "status", Type: "string"),
        new("move_after", "status", RelativeTo: "label")];

    [Fact]
    public void EvolvesStableIdsAndOriginalNameReordersWithoutChangingHistoricalSchemas()
    {
        var original = Metadata();
        var result = IcebergSchemaEvolution.Apply(original, Packet());
        Assert.Equal(1, result.CurrentSchemaId);
        Assert.Equal(new[] { "note", "status", "id", "rate", "amount" }, result.CurrentSchema.Fields.Select(field => field.Name));
        Assert.Equal(new[] { 4, 5, 1, 2, 3 }, result.CurrentSchema.Fields.Select(field => field.Id));
        Assert.Equal(new[] { "string", "string", "long", "double", "decimal(10,2)" }, result.CurrentSchema.Fields.Select(field => field.Type.Name));
        Assert.Equal(5, result.LastColumnId);
        Assert.Equal(2, result.Schemas.Count);
        Assert.Equal(new[] { "id", "rate", "amount", "label" }, result.Schemas[0].Fields.Select(field => field.Name));
        Assert.Equal("int", original.CurrentSchema.FindField(1)!.Type.Name);
        Assert.Equal(original.LastSequenceNumber, result.LastSequenceNumber);
        Assert.Equal(original.LastUpdatedMs, result.LastUpdatedMs);
        Assert.Equal(original.CurrentSnapshotId, result.CurrentSnapshotId);
        Assert.True(result.RawJson.GetProperty("extension").GetProperty("preserved").GetBoolean());
        var note = result.RawJson.GetProperty("schemas")[1].GetProperty("fields")[0];
        Assert.Equal(1, note.GetProperty("vendor").GetProperty("x").GetInt32());
        Assert.Equal("preserved documentation", result.CurrentSchema.Fields[0].Doc);
        var reused = IcebergSchemaEvolution.Apply(result, [new("drop", "note"), new("add", "note", Type: "string")]);
        Assert.Equal(6, reused.CurrentSchema.Fields.Single(field => field.Name == "note").Id);
        Assert.Equal(4, reused.Schemas[1].Fields.Single(field => field.Name == "note").Id);
    }

    [Fact]
    public void DetectsNoopsAndSupportsBeforeAndAfterReorders()
    {
        var original = Metadata();
        Assert.Same(original, IcebergSchemaEvolution.Apply(original, [new("move_first", "id")]));
        Assert.Same(original, IcebergSchemaEvolution.Apply(original, [new("rename", "label", To: "label")]));
        Assert.Same(original, IcebergSchemaEvolution.Apply(original, [new("promote", "amount", Type: "decimal( 6 , 2 )")]));
        var result = IcebergSchemaEvolution.Apply(original, [new("move_before", "label", RelativeTo: "rate"), new("move_after", "id", RelativeTo: "amount")]);
        Assert.Equal(new[] { "label", "rate", "amount", "id" }, result.CurrentSchema.Fields.Select(field => field.Name));
    }

    [Fact]
    public void PreservesSnapshotPinsLogsAndHistoricalSchemasWithoutOpeningData()
    {
        var original = Metadata(root =>
        {
            root["last-sequence-number"] = 1;
            root["current-snapshot-id"] = 1001;
            root["snapshots"] = JsonNode.Parse("""
                [{"snapshot-id":1001,"sequence-number":1,"timestamp-ms":1000,"manifest-list":"file:///warehouse/events/absent.avro","schema-id":0,"summary":{"operation":"append"}}]
                """);
            root["snapshot-log"] = JsonNode.Parse("""[{"snapshot-id":1001,"timestamp-ms":1000}]""");
            root["refs"] = JsonNode.Parse("""{"main":{"snapshot-id":1001,"type":"branch"},"release":{"snapshot-id":1001,"type":"tag"}}""");
        });
        var result = IcebergSchemaEvolution.Apply(original, Packet());
        foreach (var name in new[] { "snapshots", "snapshot-log", "refs" })
            Assert.Equal(original.RawJson.GetProperty(name).GetRawText(), result.RawJson.GetProperty(name).GetRawText());
        Assert.Equal(1001, result.CurrentSnapshotId);
        Assert.Equal(0, result.SelectSnapshot(snapshotId: 1001)!.SchemaId);
        Assert.Equal("label", result.Schemas.Single(schema => schema.SchemaId == 0).Fields[3].Name);
        Assert.Equal("note", result.CurrentSchema.Fields[0].Name);
    }

    [Theory]
    [InlineData("id", "string")]
    [InlineData("amount", "decimal(9,3)")]
    [InlineData("amount", "decimal(5,2)")]
    [InlineData("rate", "long")]
    public void RejectsUnsafePromotionsAtomically(string column, string type)
    {
        var original = Metadata();
        var json = original.RawJson.GetRawText();
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("add", "extra", Type: "string"), new("promote", column, Type: type)]));
        Assert.Equal(json, original.RawJson.GetRawText());
    }

    [Fact]
    public void RejectsMalformedUnknownConflictingAndDroppedFieldOperations()
    {
        var original = Metadata();
        void Invalid(params IcebergSchemaChange[] changes) => Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, changes));
        Invalid();
        Invalid(new IcebergSchemaChange("unknown", "id"));
        Invalid(new IcebergSchemaChange("drop", "id", Type: "int"));
        Invalid(new IcebergSchemaChange("rename", "label"));
        Invalid(new IcebergSchemaChange("add", "nested.child", Type: "int"));
        Invalid(new IcebergSchemaChange("add", " leading", Type: "int"));
        Invalid(new IcebergSchemaChange("drop", "absent"));
        Invalid(new IcebergSchemaChange("add", "id", Type: "int"));
        Invalid(new IcebergSchemaChange("rename", "label", To: "id"));
        Invalid(new IcebergSchemaChange("move_after", "id", RelativeTo: "id"));
        Invalid(new IcebergSchemaChange("move_after", "id", RelativeTo: "absent"));
        Invalid(new("rename", "label", To: "note"), new("move_first", "note"));
        Invalid(new("drop", "label"), new("move_first", "label"));
        Invalid(new("drop", "label"), new("move_after", "id", RelativeTo: "label"));
        Invalid(new("promote", "id", Type: "long"), new("promote", "id", Type: "long"));
        Invalid(new("drop", "id"), new("drop", "rate"), new("drop", "amount"), new("drop", "label"));
    }

    [Fact]
    public void ProtectsIdentifierPartitionAndSortFields()
    {
        var identifiers = Metadata(root => root["schemas"]![0]!["identifier-field-ids"] = new JsonArray(1));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(identifiers, [new("drop", "id")]));
        var promoted = IcebergSchemaEvolution.Apply(identifiers, [new("promote", "id", Type: "long")]);
        Assert.Equal(new[] { 1 }, promoted.CurrentSchema.IdentifierFieldIds);
        var partitioned = Metadata(root =>
        {
            root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":1,"field-id":1000,"name":"ids","transform":"bucket[8]"}]""");
            root["last-partition-id"] = 1000;
        });
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(partitioned, [new("drop", "id")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(partitioned, [new("promote", "id", Type: "long")]));
        var sorted = Metadata(root =>
        {
            root["sort-orders"] = JsonNode.Parse("""[{"order-id":1,"fields":[{"source-id":3,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}]""");
            root["default-sort-order-id"] = 1;
        });
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(sorted, [new("drop", "amount")]));
    }

    [Fact]
    public void PreservesLegacyAliasesAndPreventsNameMappingReassignment()
    {
        var original = Metadata(root => root["properties"]!["schema.name-mapping.default"] = """
            [{"field-id":1,"names":["id"]},{"field-id":4,"names":["label","legacy_label"]}]
            """);
        var result = IcebergSchemaEvolution.Apply(original, [new("rename", "label", To: "note"), new("add", "status", Type: "string")]);
        Assert.Equal(new[] { "label", "legacy_label", "note" }, result.NameMapping.Single(entry => entry.FieldId == 4).Names);
        Assert.Equal(new[] { "status" }, result.NameMapping.Single(entry => entry.FieldId == 5).Names);
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("add", "legacy_label", Type: "string")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(original, [new("rename", "label", To: "id")]));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(result, [new("drop", "note"), new("add", "note", Type: "string")]));
    }
}
