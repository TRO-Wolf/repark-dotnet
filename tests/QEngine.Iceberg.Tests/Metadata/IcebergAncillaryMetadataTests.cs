using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;
using static QEngine.Iceberg.Tests.Metadata.IcebergTableMetadataTests;

namespace QEngine.Iceberg.Tests.Metadata;

public sealed class IcebergAncillaryMetadataTests
{
    [Fact]
    public void ReadsPartitionAndSortModelsAndPreservesUnknownTransforms()
    {
        var metadata = Parse(root =>
        {
            root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""
                [{"source-id":1,"field-id":1000,"name":"id_bucket","transform":"bucket[16]"},
                 {"source-id":2,"field-id":1001,"name":"prefix","transform":"truncate[3]"},
                 {"source-id":99,"field-id":1002,"name":"old_partition","transform":"void"},
                 {"source-id":1,"field-id":1003,"name":"future_partition","transform":"future[3]"}]
                """);
            root["default-sort-order-id"] = 1;
            root["sort-orders"]!.AsArray().Add(JsonNode.Parse("""
                {"order-id":1,"fields":[{"source-id":1,"transform":"identity","direction":"desc","null-order":"nulls-last"}]}
                """));
        });
        Assert.Equal(4, Assert.Single(metadata.PartitionSpecs).Fields.Count);
        Assert.Equal(new IcebergPartitionField(1, 1000, "id_bucket", "bucket[16]"), metadata.PartitionSpecs[0].Fields[0]);
        Assert.Equal(new IcebergSortField(1, "identity", "desc", "nulls-last"), Assert.Single(metadata.SortOrders[1].Fields));
        Assert.Equal("future[3]", metadata.PartitionSpecs[0].Fields[3].Transform);
    }

    [Theory]
    [InlineData("bucket[0]")]
    [InlineData("bucket[-1]")]
    [InlineData("bucket[2147483648]")]
    [InlineData("truncate[0]")]
    [InlineData("day")]
    [InlineData("hour")]
    public void RejectsInvalidPartitionTransformAndSourceType(string transform) =>
        Assert.Throws<InvalidDataException>(() => Parse(root => root["partition-specs"]![0]!["fields"] = new JsonArray(
            new JsonObject { ["source-id"] = 1, ["field-id"] = 1000, ["name"] = "part", ["transform"] = transform })));

    [Fact]
    public void RejectsInvalidPartitionAndSortIdentity()
    {
        void Invalid(Action<JsonObject> mutate) => Assert.Throws<InvalidDataException>(() => Parse(mutate));
        Invalid(root => root["partition-specs"]!.AsArray().Add(root["partition-specs"]![0]!.DeepClone()));
        Invalid(root => root["sort-orders"]!.AsArray().Add(root["sort-orders"]![0]!.DeepClone()));
        Invalid(root => root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""
            [{"source-id":1,"field-id":1006,"name":"part","transform":"identity"}]
            """));
        Invalid(root => root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""
            [{"source-id":99,"field-id":1000,"name":"part","transform":"identity"}]
            """));
        Invalid(root => root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""
            [{"source-id":1,"field-id":1000,"name":"part","transform":"identity"},
             {"source-id":2,"field-id":1000,"name":"other","transform":"identity"}]
            """));
        Invalid(root => root["sort-orders"]![0]!["fields"] = JsonNode.Parse("""
            [{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]
            """));
        Invalid(root => root["sort-orders"]![0]!["order-id"] = 1);
        Invalid(root =>
        {
            root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":1,"field-id":1000,"name":"part","transform":"bucket[8]"}]""");
            root["partition-specs"]!.AsArray().Add(JsonNode.Parse("""{"spec-id":1,"fields":[{"source-id":1,"field-id":1000,"name":"part","transform":"bucket[16]"}]}"""));
        });
        Invalid(root =>
        {
            root["schemas"]![0]!["fields"]![1]!["type"] = JsonNode.Parse("""{"type":"list","element-id":3,"element-required":true,"element":"long"}""");
            root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":3,"field-id":1000,"name":"part","transform":"identity"}]""");
        });
    }

    [Fact]
    public void ReadsNameMappingAliasesAndNestedMappings()
    {
        var metadata = Parse(root => root["properties"]!["schema.name-mapping.default"] = """
            [{"field-id":1,"names":["id","old_id"]},
             {"names":["retired"]},
             {"field-id":2,"names":["value"],"fields":[{"field-id":3,"names":["nested"]}]}]
            """);
        Assert.Equal(new[] { "id", "old_id" }, metadata.NameMapping[0].Names);
        Assert.Null(metadata.NameMapping[1].FieldId);
        Assert.Equal(3, Assert.Single(metadata.NameMapping[2].Fields).FieldId);
        Assert.Throws<InvalidDataException>(() => Parse(root => root["properties"]!["schema.name-mapping.default"] = """
            [{"field-id":1,"names":["x"]},{"field-id":2,"names":["x"]}]
            """));
        Assert.Throws<InvalidDataException>(() => Parse(root => root["properties"]!["schema.name-mapping.default"] = """
            [{"field-id":1,"names":["x"]},{"field-id":1,"names":["y"]}]
            """));
        Assert.Throws<InvalidDataException>(() => Parse(root => root["properties"]!["schema.name-mapping.default"] = "["));
    }

    [Fact]
    public void ReadsStatisticsAndBranchRetentionWithoutOpeningFiles()
    {
        var metadata = Parse(root =>
        {
            root["statistics"] = JsonNode.Parse("""
                [{"snapshot-id":200,"statistics-path":"file:///warehouse/table/stats.puffin","file-size-in-bytes":100,
                  "file-footer-size-in-bytes":20,"key-metadata":"AQID","blob-metadata":[
                    {"type":"apache-datasketches-theta-v1","snapshot-id":200,"sequence-number":2,"fields":[1],"properties":{"ndv":"17"}}]}]
                """);
            root["partition-statistics"] = JsonNode.Parse("""
                [{"snapshot-id":200,"statistics-path":"file:///warehouse/table/partition-stats.parquet","file-size-in-bytes":250}]
                """);
            root["refs"]!["audit"]!["min-snapshots-to-keep"] = 2;
            root["refs"]!["audit"]!["max-snapshot-age-ms"] = 86400000;
            root["refs"]!["audit"]!["max-ref-age-ms"] = 172800000;
        });
        var statistics = Assert.Single(metadata.Statistics);
        Assert.Equal(100, statistics.FileSizeInBytes);
        Assert.Equal(20, statistics.FileFooterSizeInBytes);
        Assert.Equal("AQID", statistics.KeyMetadata);
        Assert.Equal("17", Assert.Single(statistics.BlobMetadata).Properties["ndv"]);
        Assert.Equal(250, Assert.Single(metadata.PartitionStatistics).FileSizeInBytes);
        Assert.Equal(2, metadata.References["audit"].MinSnapshotsToKeep);
        Assert.Equal(86400000, metadata.References["audit"].MaxSnapshotAgeMs);
    }

    [Fact]
    public void RejectsInvalidStatisticsSizesAndKeyEncoding()
    {
        void Invalid(string statistics) => Assert.Throws<InvalidDataException>(() => Parse(root => root["statistics"] = JsonNode.Parse(statistics)));
        Invalid("""[{"snapshot-id":200,"statistics-path":"s3://bucket/stats","file-size-in-bytes":10,"file-footer-size-in-bytes":11,"blob-metadata":[]}]""");
        Invalid("""[{"snapshot-id":200,"statistics-path":"s3://bucket/stats","file-size-in-bytes":-1,"file-footer-size-in-bytes":0,"blob-metadata":[]}]""");
        Invalid("""[{"snapshot-id":200,"statistics-path":"s3://bucket/stats","file-size-in-bytes":10,"file-footer-size-in-bytes":1,"key-metadata":"invalid!","blob-metadata":[]}]""");
    }
}
