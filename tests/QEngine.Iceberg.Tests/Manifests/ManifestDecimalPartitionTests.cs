using Xunit;

namespace QEngine.Iceberg.Tests.Manifests;

public sealed class ManifestDecimalPartitionTests
{
    [Theory]
    [InlineData("-12.34")]
    [InlineData("0.00")]
    [InlineData("123456789012345678901234567890123456.78")]
    public async Task DecimalPartitionBuffersAreSignExtendedToTheAvroFixedWidth(string text)
    {
        var type = IcebergPrimitiveType.Parse("decimal(38,2)");
        var exact = IcebergDecimal.Parse(text);
        var metadataJson = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///warehouse/table",
             "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1,"current-schema-id":0,
             "schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"amount","required":false,"type":"decimal(38,2)"}]}],
             "default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"amount_part","transform":"identity"}]}],
             "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        var metadata = IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(metadataJson));
        foreach (var value in new object[] { exact, IcebergSingleValue.Encode(type, exact),
            IcebergSingleValue.Encode(type, exact).AsMemory() })
        {
            var file = new IcebergDataFile { Content = IcebergFileContent.Data, FilePath = "file:///warehouse/table/data.parquet",
                FileFormat = "PARQUET", RecordCount = 1, FileSizeInBytes = 1, Partition = new Dictionary<int, object?> { [1000] = value } };
            using var output = new MemoryStream();
            var manifest = await new IcebergManifestWriter().WriteManifestAsync(output, "file:///manifest.avro", metadata.CurrentSchema,
                metadata.PartitionSpecs[0], IcebergManifestContent.Data, 1, 1, [new IcebergManifestWriteEntry(IcebergEntryStatus.Added, 1, null, null, file)]);
            output.Position = 0;
            var entries = new List<IcebergManifestEntry>();
            await foreach (var entry in new IcebergManifestReader().ReadManifestAsync(output, manifest)) entries.Add(entry);
            var encoded = Assert.IsType<byte[]>(Assert.Single(entries).DataFile.Partition[1000]);
            Assert.Equal(16, encoded.Length);
            Assert.Equal(exact, IcebergSingleValue.Decode(type, encoded));
        }
    }
}
