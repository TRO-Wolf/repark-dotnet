using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;
using static QEngine.Iceberg.Tests.Metadata.IcebergTableMetadataTests;

namespace QEngine.Iceberg.Tests.Metadata;

public sealed class IcebergSchemaTests
{
    [Fact]
    public void ReadsNestedIdsNullabilityPrimitiveParametersAndDocs()
    {
        var metadata = Parse(root => root["schemas"] = JsonNode.Parse("""
            [{"type":"struct","schema-id":0,"identifier-field-ids":[1],"fields":[
              {"id":1,"name":"id","required":true,"type":"long","aliases":["old_id"],"doc":"stable key"},
              {"id":2,"name":"profile","required":false,"type":{"type":"struct","fields":[
                {"id":3,"name":"amount","required":false,"type":"decimal( 12 , 2 )"},
                {"id":4,"name":"tags","required":false,"type":{"type":"list","element-id":5,"element-required":true,"element":"string"}},
                {"id":6,"name":"attributes","required":true,"type":{"type":"map","key-id":7,"key":"string","value-id":8,"value-required":false,
                  "value":{"type":"struct","fields":[{"id":9,"name":"flag","required":true,"type":"boolean"}]}}}
              ]}},
              {"id":10,"name":"token","required":true,"type":"fixed[ 16 ]"},
              {"id":11,"name":"local_time","required":false,"type":"timestamp"},
              {"id":12,"name":"utc_time","required":false,"type":"timestamptz"},
              {"id":13,"name":"data","required":false,"type":"binary"},
              {"id":14,"name":"uid","required":true,"type":"uuid"},
              {"id":15,"name":"clock","required":false,"type":"time"},
              {"id":16,"name":"day","required":false,"type":"date"},
              {"id":17,"name":"ratio","required":false,"type":"float"},
              {"id":18,"name":"value","required":false,"type":"double"},
              {"id":19,"name":"small_id","required":false,"type":{"type":"int"}},
              {"id":20,"name":"label","required":false,"type":"string"}
            ]}]
            """));
        var schema = metadata.CurrentSchema;
        Assert.Equal(13, schema.Fields.Count);
        Assert.Equal(new[] { 1 }, schema.IdentifierFieldIds);
        Assert.Equal("stable key", schema.FindField(1)!.Doc);
        Assert.Equal(new[] { "old_id" }, schema.FindField(1)!.Aliases);
        Assert.False(schema.FindField(2)!.Required);
        var structure = Assert.IsType<IcebergStructType>(schema.FindField(2)!.Type);
        Assert.Equal(3, structure.Fields.Count);
        var decimalType = Assert.IsType<IcebergPrimitiveType>(schema.FindField(3)!.Type);
        Assert.Equal("decimal(12,2)", decimalType.Name);
        Assert.Equal(12, decimalType.Precision);
        Assert.Equal(2, decimalType.Scale);
        var list = Assert.IsType<IcebergListType>(schema.FindField(4)!.Type);
        Assert.Equal(5, list.ElementId);
        Assert.True(list.ElementRequired);
        Assert.Equal("string", list.ElementType.Name);
        Assert.Equal("element", schema.FindField(5)!.Name);
        var map = Assert.IsType<IcebergMapType>(schema.FindField(6)!.Type);
        Assert.Equal(7, map.KeyId);
        Assert.Equal(8, map.ValueId);
        Assert.True(schema.FindField(7)!.Required);
        Assert.False(map.ValueRequired);
        Assert.Equal("struct", map.ValueType.Name);
        Assert.Equal("flag", schema.FindField(9)!.Name);
        Assert.Equal(16, Assert.IsType<IcebergPrimitiveType>(schema.FindField(10)!.Type).Length);
        Assert.Equal("timestamp", schema.FindField(11)!.Type.Name);
        Assert.Equal("timestamptz", schema.FindField(12)!.Type.Name);
        Assert.Null(schema.FindField(999));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(2147483448)]
    public void RejectsInvalidAndReservedFieldIds(int fieldId) =>
        Assert.Throws<InvalidDataException>(() => Parse(root => root["schemas"]![0]!["fields"]![1]!["id"] = fieldId));

    [Fact]
    public void RejectsDuplicateNestedIdsNamesAliasesAndConflictingPaths()
    {
        void Invalid(string fields) => Assert.Throws<InvalidDataException>(() => Parse(root =>
        {
            root["schemas"]![0]!.AsObject().Remove("identifier-field-ids");
            root["schemas"]![0]!["fields"] = JsonNode.Parse(fields);
        }));
        Invalid("""[{"id":1,"name":"x","required":true,"type":"int"},{"id":1,"name":"y","required":true,"type":"int"}]""");
        Invalid("""[{"id":1,"name":"x","required":true,"type":"int"},{"id":2,"name":"x","required":true,"type":"long"}]""");
        Invalid("""[{"id":1,"name":"x","aliases":["y"],"required":true,"type":"int"},{"id":2,"name":"y","required":true,"type":"long"}]""");
        Invalid("""[{"id":1,"name":"a.b","required":true,"type":"int"},{"id":2,"name":"a","required":true,"type":{"type":"struct","fields":[{"id":3,"name":"b","required":true,"type":"long"}]}}]""");
        Invalid("""[{"id":1,"name":"x","required":true,"type":{"type":"list","element-id":1,"element-required":false,"element":"int"}}]""");
        Invalid("""[{"id":1,"name":"x","required":true,"type":{"type":"map","key-id":2,"key":"int","value-id":2,"value-required":false,"value":"long"}}]""");
    }

    [Theory]
    [InlineData("decimal(0,0)")]
    [InlineData("decimal(39,0)")]
    [InlineData("decimal(10,11)")]
    [InlineData("decimal(10,-1)")]
    [InlineData("decimal(9999999999999999999,0)")]
    [InlineData("fixed[0]")]
    [InlineData("fixed[-1]")]
    [InlineData("fixed[2147483648]")]
    public void RejectsInvalidPrimitiveParameters(string type) =>
        Assert.Throws<InvalidDataException>(() => Parse(root => root["schemas"]![0]!["fields"]![1]!["type"] = type));

    [Theory]
    [InlineData("timestamp_ns")]
    [InlineData("timestamptz_ns")]
    [InlineData("variant")]
    [InlineData("unknown")]
    [InlineData("geography(srid:4326, spherical)")]
    [InlineData("made-up")]
    public void RejectsUnsupportedV3AndUnknownTypes(string type) =>
        Assert.Throws<NotSupportedException>(() => Parse(root => root["schemas"]![0]!["fields"]![1]!["type"] = type));

    [Fact]
    public void RejectsV3DefaultsBeforeReadingOldFiles() => Assert.Throws<NotSupportedException>(() =>
        Parse(root => root["schemas"]![0]!["fields"]![1]!["initial-default"] = "value for missing old field"));

    [Fact]
    public void ValidatesAllIdentifierFieldsAndRequiredAncestors()
    {
        Assert.Throws<InvalidDataException>(() => Parse(root => root["schemas"]![0]!["identifier-field-ids"] = new JsonArray(2)));
        Assert.Throws<InvalidDataException>(() => Parse(root => root["schemas"]![0]!["identifier-field-ids"] = new JsonArray(99)));
        Assert.Throws<InvalidDataException>(() => Parse(root => root["schemas"]![0]!["identifier-field-ids"] = new JsonArray(1, 1)));
        foreach (var type in new[] { "float", "double" })
            Assert.Throws<InvalidDataException>(() => Parse(root => root["schemas"]![0]!["fields"]![0]!["type"] = type));
        Assert.Throws<InvalidDataException>(() => Parse(root =>
        {
            root["schemas"]![0]!["fields"] = JsonNode.Parse("""
                [{"id":2,"name":"optional_parent","required":false,"type":{"type":"struct","fields":[
                  {"id":1,"name":"key","required":true,"type":"long"}]}}]
                """);
        }));
        Assert.Throws<InvalidDataException>(() => Parse(root =>
        {
            root["schemas"]![0]!["fields"] = JsonNode.Parse("""
                [{"id":2,"name":"list_parent","required":true,"type":{"type":"list","element-id":1,"element-required":true,"element":"long"}}]
                """);
        }));
        var valid = Parse(root => root["schemas"]![0]!["fields"] = JsonNode.Parse("""
            [{"id":2,"name":"required_parent","required":true,"type":{"type":"struct","fields":[
              {"id":1,"name":"key","required":true,"type":"long"}]}}]
            """));
        Assert.Equal(1, Assert.Single(valid.CurrentSchema.IdentifierFieldIds));
    }

    [Fact]
    public void ResolvesHistoricalSchemaByDurableIdAcrossRenameAndReorder()
    {
        var metadata = Parse(root =>
        {
            root["schemas"]!.AsArray().Add(JsonNode.Parse("""
                {"type":"struct","schema-id":1,"fields":[
                  {"id":2,"name":"value","required":false,"type":"string"},
                  {"id":1,"name":"renamed_id","required":true,"type":"long"}]}
                """));
            root["current-schema-id"] = 1;
        });
        Assert.Equal("renamed_id", metadata.CurrentSchema.FindField(1)!.Name);
        Assert.Equal("id", metadata.Schemas.Single(schema => schema.SchemaId == metadata.Snapshots[0].SchemaId).FindField(1)!.Name);
        Assert.Throws<InvalidDataException>(() => Parse(root => root["last-column-id"] = 1));
        Assert.Throws<InvalidDataException>(() => Parse(root => root["schemas"]!.AsArray().Add(root["schemas"]![0]!.DeepClone())));
    }
}
