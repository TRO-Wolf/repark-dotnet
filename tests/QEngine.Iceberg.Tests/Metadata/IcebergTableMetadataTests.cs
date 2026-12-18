using System.Text;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Metadata;

public sealed class IcebergTableMetadataTests
{
    private const string BaseJson = """
        {
          "format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc",
          "location":"file:///warehouse/table","last-sequence-number":3,"last-updated-ms":3000,
          "last-column-id":20,"current-schema-id":0,
          "schemas":[{"type":"struct","schema-id":0,"identifier-field-ids":[1],"fields":[
            {"id":1,"name":"id","required":true,"type":"long"},
            {"id":2,"name":"value","required":false,"type":"string"}]}],
          "default-spec-id":0,"last-partition-id":1005,"partition-specs":[{"spec-id":0,"fields":[]}],
          "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],
          "properties":{"owner":"reader"},"current-snapshot-id":200,
          "snapshots":[
            {"snapshot-id":100,"sequence-number":1,"timestamp-ms":1000,"manifest-list":"file:///warehouse/table/m1.avro","schema-id":0,"summary":{"operation":"append"}},
            {"snapshot-id":200,"parent-snapshot-id":100,"sequence-number":2,"timestamp-ms":2000,"manifest-list":"file:///warehouse/table/m2.avro","schema-id":0,"summary":{"operation":"overwrite"}},
            {"snapshot-id":300,"parent-snapshot-id":200,"sequence-number":3,"timestamp-ms":2500,"manifest-list":"file:///warehouse/table/m3.avro","summary":{"operation":"append"}}
          ],
          "refs":{"main":{"type":"branch","snapshot-id":200},"audit":{"type":"branch","snapshot-id":300},"release":{"type":"tag","snapshot-id":100},"100":{"type":"tag","snapshot-id":300}},
          "snapshot-log":[{"timestamp-ms":1000,"snapshot-id":100},{"timestamp-ms":2000,"snapshot-id":200}],
          "metadata-log":[{"timestamp-ms":1000,"metadata-file":"file:///warehouse/table/v1.metadata.json"}]
        }
        """;

    [Theory]
    [InlineData(1, null, 0)]
    [InlineData(2, 1001L, 1)]
    [InlineData(3, 1002L, 2)]
    public void ReadsIndependentJavaMetadata(int version, long? currentId, int snapshots)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes", "metadata", $"v{version}.metadata.json");
        var metadata = IcebergTableMetadata.Parse(File.ReadAllBytes(path));
        Assert.Equal(2, metadata.FormatVersion);
        Assert.Equal("12345678-1234-4321-8765-123456789abc", metadata.TableUuid);
        Assert.Equal("iceberg-fixture://v2-deletes", metadata.Location);
        Assert.Equal(currentId, metadata.CurrentSnapshotId);
        Assert.Equal(snapshots, metadata.Snapshots.Count);
        Assert.Equal(currentId, metadata.SelectSnapshot()?.SnapshotId);
        Assert.Equal("int", metadata.CurrentSchema.FindField(1)!.Type.Name);
        Assert.Equal(0, Assert.Single(metadata.PartitionSpecs).SpecId);
        Assert.Empty(Assert.Single(metadata.PartitionSpecs).Fields);
        if (snapshots > 0) Assert.Contains("Apache Iceberg 1.6.1", metadata.Snapshots[0].Summary["iceberg-version"]);
    }

    [Fact]
    public void SelectsCurrentExactIdReferenceAndMainHistory()
    {
        var metadata = Parse();
        Assert.Equal(200, metadata.SelectSnapshot()!.SnapshotId);
        Assert.Equal(100, metadata.SelectSnapshot(snapshotId: 100)!.SnapshotId);
        Assert.Equal(300, metadata.SelectSnapshot(reference: "audit")!.SnapshotId);
        Assert.Equal(100, metadata.SelectSnapshot(reference: "release")!.SnapshotId);
        Assert.Equal(300, metadata.SelectSnapshot(reference: "100")!.SnapshotId);
        Assert.Equal(100, metadata.SelectSnapshot(asOfTimestampMs: 1999)!.SnapshotId);
        Assert.Equal(200, metadata.SelectSnapshot(asOfTimestampMs: 2000)!.SnapshotId);
        Assert.Equal(200, metadata.SelectSnapshot(asOfTimestampMs: 9999)!.SnapshotId);
        Assert.Equal(0, metadata.SelectSnapshot(snapshotId: 100)!.SchemaId);
        Assert.Null(metadata.SelectSnapshot(snapshotId: 300)!.SchemaId);
    }

    [Fact]
    public void TimestampSelectionFollowsRollbackAndBreaksTimestampTiesByLogOrder()
    {
        var metadata = Parse(root =>
        {
            root["current-snapshot-id"] = 100;
            root["refs"]!["main"]!["snapshot-id"] = 100;
            root["snapshot-log"]!.AsArray().Add(JsonNode.Parse("""{"timestamp-ms":2000,"snapshot-id":100}"""));
        });
        Assert.Equal(100, metadata.SelectSnapshot()!.SnapshotId);
        Assert.Equal(100, metadata.SelectSnapshot(asOfTimestampMs: 2000)!.SnapshotId);
        Assert.Equal(200, metadata.SelectSnapshot(snapshotId: 200)!.SnapshotId);
    }

    [Fact]
    public void DoesNotInventTimestampHistoryWhenLogIsMissing()
    {
        var metadata = Parse(root => root.Remove("snapshot-log"));
        Assert.Throws<InvalidOperationException>(() => metadata.SelectSnapshot(asOfTimestampMs: 9999));
    }

    [Fact]
    public void RejectsUnknownOrConflictingSelections()
    {
        var metadata = Parse();
        Assert.Throws<ArgumentException>(() => metadata.SelectSnapshot(snapshotId: 100, reference: "main"));
        Assert.Throws<ArgumentException>(() => metadata.SelectSnapshot(snapshotId: 100, asOfTimestampMs: 0));
        Assert.Throws<ArgumentException>(() => metadata.SelectSnapshot(reference: "main", asOfTimestampMs: 0));
        Assert.Throws<ArgumentException>(() => metadata.SelectSnapshot(reference: " "));
        Assert.Throws<KeyNotFoundException>(() => metadata.SelectSnapshot(snapshotId: 999));
        Assert.Throws<KeyNotFoundException>(() => metadata.SelectSnapshot(reference: "MAIN"));
        Assert.Throws<InvalidOperationException>(() => metadata.SelectSnapshot(asOfTimestampMs: 999));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(-1L)]
    public void RepresentsEmptyCurrentTableWithoutChoosingStagedSnapshot(long? sentinel)
    {
        var metadata = Parse(root =>
        {
            root["current-snapshot-id"] = sentinel;
            root.Remove("refs");
            root.Remove("snapshot-log");
        });
        Assert.Null(metadata.CurrentSnapshotId);
        Assert.Null(metadata.SelectSnapshot());
        Assert.Equal(100, metadata.SelectSnapshot(snapshotId: 100)!.SnapshotId);
    }

    [Fact]
    public void ReconstructsImplicitMainReference()
    {
        var metadata = Parse(root => root.Remove("refs"));
        Assert.Equal(200, metadata.SelectSnapshot(reference: "main")!.SnapshotId);
    }

    [Fact]
    public void PreservesLargeIdsAndUnknownFieldsInOwnedJson()
    {
        var root = Root();
        root["future-extension"] = JsonNode.Parse("""{"values":[1,"x"],"flag":true}""");
        root["schemas"]![0]!["fields"]![0]!["vendor"] = "retained";
        root["snapshots"]![2]!["snapshot-id"] = 9223372036854775806;
        root["refs"]!["audit"]!["snapshot-id"] = 9223372036854775806;
        root["refs"]!["100"]!["snapshot-id"] = 9223372036854775806;
        var bytes = Encoding.UTF8.GetBytes(root.ToJsonString());
        var metadata = IcebergTableMetadata.Parse(bytes);
        System.Array.Fill(bytes, (byte)' ');
        Assert.Equal(9223372036854775806, metadata.SelectSnapshot(reference: "audit")!.SnapshotId);
        Assert.True(metadata.RawJson.GetProperty("future-extension").GetProperty("flag").GetBoolean());
        Assert.Equal("retained", metadata.RawJson.GetProperty("schemas")[0].GetProperty("fields")[0].GetProperty("vendor").GetString());
    }

    [Fact]
    public void CollectionsCannotBeMutatedThroughRuntimeInterfaces()
    {
        var metadata = Parse();
        Assert.Throws<NotSupportedException>(() => ((IList<IcebergSnapshot>)metadata.Snapshots).Clear());
        Assert.Throws<NotSupportedException>(() => ((IDictionary<string, string>)metadata.Properties).Add("x", "y"));
        Assert.Throws<NotSupportedException>(() => ((IList<IcebergNestedField>)metadata.CurrentSchema.Fields).Clear());
        Assert.Throws<NotSupportedException>(() => ((IDictionary<string, IcebergSnapshotReference>)metadata.References).Clear());
    }

    [Theory]
    [InlineData("format-version")]
    [InlineData("table-uuid")]
    [InlineData("location")]
    [InlineData("last-sequence-number")]
    [InlineData("last-updated-ms")]
    [InlineData("last-column-id")]
    [InlineData("current-schema-id")]
    [InlineData("schemas")]
    [InlineData("partition-specs")]
    [InlineData("default-spec-id")]
    [InlineData("last-partition-id")]
    [InlineData("sort-orders")]
    [InlineData("default-sort-order-id")]
    public void RejectsMissingAndNullRequiredFields(string key)
    {
        Assert.Throws<InvalidDataException>(() => Parse(root => root.Remove(key)));
        Assert.Throws<InvalidDataException>(() => Parse(root => root[key] = null));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(99)]
    public void RejectsUnsupportedFormatVersion(int version) =>
        Assert.Throws<NotSupportedException>(() => Parse(root => root["format-version"] = version));

    [Theory]
    [InlineData("", "")]
    [InlineData("last-column-id", "-1")]
    [InlineData("last-sequence-number", "-1")]
    [InlineData("last-updated-ms", "1.5")]
    [InlineData("current-schema-id", "2147483648")]
    [InlineData("table-uuid", "\"invalid-uuid\"")]
    [InlineData("location", "\"\"")]
    [InlineData("location", "\"file:///bad\\u0000location\"")]
    [InlineData("properties", "{\"owner\":42}")]
    [InlineData("current-snapshot-id", "999")]
    [InlineData("current-snapshot-id", "-2")]
    [InlineData("current-snapshot-id", "\"200\"")]
    [InlineData("current-snapshot-id", "9223372036854775808")]
    [InlineData("schemas", "[]")]
    [InlineData("current-schema-id", "99")]
    [InlineData("default-spec-id", "99")]
    [InlineData("default-sort-order-id", "99")]
    public void RejectsMalformedScalarAndCrossReferences(string key, string json)
    {
        if (key.Length == 0)
            Assert.Throws<InvalidDataException>(() => IcebergTableMetadata.Parse(ReadOnlyMemory<byte>.Empty));
        else
            Assert.Throws<InvalidDataException>(() => Parse(root => root[key] = JsonNode.Parse(json)));
    }

    [Theory]
    [InlineData("{\"format-version\":2,\"format-version\":2}")]
    [InlineData("[]")]
    [InlineData("null")]
    [InlineData("{\"format-version\":2,")]
    [InlineData("{\"a\":{\"x\":1,\"x\":2}}")]
    public void RejectsMalformedJsonAndDuplicateProperties(string json) =>
        Assert.Throws<InvalidDataException>(() => IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(json)));

    [Fact]
    public void EnforcesDocumentDepthSizeAndCollectionLimits()
    {
        Assert.Throws<InvalidDataException>(() => IcebergTableMetadata.Parse(new byte[IcebergTableMetadata.MaxJsonBytes + 1]));
        var nested = new string('[', IcebergTableMetadata.MaxJsonDepth + 1) + "0" + new string(']', IcebergTableMetadata.MaxJsonDepth + 1);
        Assert.Throws<InvalidDataException>(() => IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(nested)));
        var many = "[" + string.Join(',', Enumerable.Repeat("0", IcebergTableMetadata.MaxCollectionItems + 1)) + "]";
        Assert.Throws<InvalidDataException>(() => IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(many)));
    }

    [Fact]
    public void RejectsCorruptSnapshotGraphsReferencesAndHistory()
    {
        void Invalid(Action<JsonObject> mutate) => Assert.Throws<InvalidDataException>(() => Parse(mutate));
        Invalid(root => root["snapshots"]![1]!["snapshot-id"] = 100);
        Invalid(root => root["snapshots"]![1]!["parent-snapshot-id"] = 200);
        Invalid(root => root["snapshots"]![1]!["sequence-number"] = 1);
        Invalid(root => root["snapshots"]![1]!["sequence-number"] = 4);
        Invalid(root => root["snapshots"]![1]!["schema-id"] = 99);
        Invalid(root => root["snapshots"]![1]!.AsObject().Remove("manifest-list"));
        Invalid(root => root["snapshots"]![1]!.AsObject().Remove("summary"));
        Invalid(root => root["snapshots"]![1]!["summary"]!["operation"] = "unknown");
        Invalid(root => root["snapshots"]![1]!["manifests"] = new JsonArray());
        Invalid(root => root["refs"]!["main"]!["snapshot-id"] = 100);
        Invalid(root => root["refs"]!["main"]!["type"] = "tag");
        Invalid(root => root["refs"]!["audit"]!["snapshot-id"] = 999);
        Invalid(root => root["refs"]!["audit"]!["type"] = "unknown");
        Invalid(root => root["refs"]!["audit"]!["min-snapshots-to-keep"] = 0);
        Invalid(root => root["refs"]!["release"]!["max-snapshot-age-ms"] = 1);
        Invalid(root => root["snapshot-log"]![1]!["timestamp-ms"] = 999);
        Invalid(root => root["snapshot-log"]![1]!["snapshot-id"] = 300);
        Invalid(root => root["snapshot-log"]![0]!["snapshot-id"] = 999);
    }

    [Fact]
    public void AllowsExpiredParentsButRejectsCyclesEvenWithLegacyZeroSequences()
    {
        var metadata = Parse(root => root["snapshots"]![0]!["parent-snapshot-id"] = 99);
        Assert.Equal(99, metadata.Snapshots[0].ParentSnapshotId);
        Assert.Throws<InvalidDataException>(() => Parse(root =>
        {
            root["snapshots"]![0]!["parent-snapshot-id"] = 200;
            root["snapshots"]![0]!["sequence-number"] = 0;
            root["snapshots"]![1]!["sequence-number"] = 0;
        }));
    }

    internal static JsonObject Root() => JsonNode.Parse(BaseJson)!.AsObject();
    internal static IcebergTableMetadata Parse(Action<JsonObject>? mutate = null)
    {
        var root = Root();
        mutate?.Invoke(root);
        return IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(root.ToJsonString()));
    }
}
