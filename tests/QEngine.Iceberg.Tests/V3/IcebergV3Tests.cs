using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.V3;

public sealed class IcebergV3Tests
{
    [Fact]
    public void Roaring64BitmapRoundTripsArrayBitsetRunAndHigh64BitContainers()
    {
        var bm = new Roaring64Bitmap();
        // Array container (sparse)
        bm.Add(0); bm.Add(5); bm.Add(100); bm.Add(4095);
        // Run container (long contiguous range in mid key 1)
        for (long i = 65_536; i < 65_536 + 5_000; i++) bm.Add(i);
        // Bitset container (>4096 non-contiguous even values in mid key 2)
        for (long i = 0; i < 10_000; i++) bm.Add(131_072 + i * 2);
        // High 64-bit container (> uint.MaxValue)
        long highBase = (1L << 33) + 42;
        bm.Add(highBase);
        bm.Add(highBase + 100_000);

        Assert.Equal(4 + 5_000 + 10_000 + 2, bm.Count);
        byte[] bytes = bm.SerializePortable();
        var decoded = Roaring64Bitmap.DeserializePortable(bytes);

        Assert.Equal(bm.Count, decoded.Count);
        Assert.True(decoded.Contains(0));
        Assert.True(decoded.Contains(65_536 + 2500));
        Assert.True(decoded.Contains(131_072 + 1234 * 2));
        Assert.False(decoded.Contains(131_072 + 1234 * 2 + 1));
        Assert.True(decoded.Contains(highBase));
        Assert.True(decoded.Contains(highBase + 100_000));
        Assert.Equal(bm.EnumeratePositions().ToArray(), decoded.EnumeratePositions().ToArray());

        Assert.True(decoded.Remove(highBase));
        Assert.False(decoded.Contains(highBase));
        Assert.Equal(bm.Count - 1, decoded.Count);
    }

    [Fact]
    public async Task PuffinAndDeletionVectorRoundTripAndRejectCorruptedCrc()
    {
        var dv1 = new Roaring64Bitmap();
        dv1.Add(1); dv1.Add(4); dv1.Add(9);
        var dv2 = new Roaring64Bitmap();
        for (long p = 100; p < 300; p++) dv2.Add(p);

        using var ms = new MemoryStream();
        var descriptors = await IcebergDeletionVector.WritePuffinAsync(ms, "file:///tbl/data/dv-1.puffin",
            [new("file:///tbl/data/f1.parquet", dv1), new("file:///tbl/data/f2.parquet", dv2)],
            snapshotId: 500, sequenceNumber: 2);

        Assert.Equal(2, descriptors.Count);
        Assert.All(descriptors, d =>
        {
            Assert.Equal("PUFFIN", d.FileFormat);
            Assert.Equal(IcebergFileContent.PositionDeletes, d.Content);
            Assert.True(d.IsDeletionVector);
            Assert.Equal(ms.Length, d.FileSizeInBytes);
        });

        ms.Position = 0;
        var footer = await PuffinFile.ReadFooterAsync(ms);
        Assert.Equal(2, footer.Blobs.Count);
        Assert.Equal("file:///tbl/data/f1.parquet", footer.Blobs[0].Properties!["referenced-data-file"]);
        Assert.Equal("3", footer.Blobs[0].Properties!["cardinality"]);

        byte[] slice1 = await PuffinFile.ReadSliceAsync(ms, descriptors[0].ContentOffset!.Value, descriptors[0].ContentSizeInBytes!.Value);
        var read1 = IcebergDeletionVector.ReadBlob(slice1);
        Assert.Equal([1L, 4L, 9L], read1.EnumeratePositions().ToArray());

        // Flip one byte in CRC-covered payload; checksum must fail closed.
        slice1[6] ^= 0xFF;
        Assert.Throws<InvalidDataException>(() => IcebergDeletionVector.ReadBlob(slice1));
    }

    [Fact]
    public void V3MetadataParsesTypesDefaultsMultiArgTransformsRowLineageEncryptionAndUpgrade()
    {
        string v3Json = """
        {
          "format-version": 3,
          "table-uuid": "12345678-1234-4321-8765-123456789abc",
          "location": "s3://bucket/v3-table",
          "last-sequence-number": 1,
          "next-row-id": 100,
          "last-updated-ms": 1734480000000,
          "last-column-id": 7,
          "schemas": [{
            "type": "struct", "schema-id": 0,
            "fields": [
              {"id": 1, "name": "id", "required": true, "type": "long"},
              {"id": 2, "name": "ts_ns", "required": false, "type": "timestamptz_ns", "initial-default": "2026-01-01T00:00:00.123456789Z"},
              {"id": 3, "name": "tier", "required": true, "type": "string", "initial-default": "gold", "write-default": "standard"},
              {"id": 4, "name": "payload", "required": false, "type": "variant"},
              {"id": 5, "name": "shape", "required": false, "type": "geometry(OGC:CRS84)"},
              {"id": 6, "name": "geo", "required": false, "type": "geography(OGC:CRS84, spherical)"},
              {"id": 7, "name": "future", "required": false, "type": "unknown", "initial-default": null}
            ]
          }],
          "current-schema-id": 0,
          "partition-specs": [{
            "spec-id": 0,
            "fields": [
              {"source-id": 2, "field-id": 1000, "name": "ts_day", "transform": "day"},
              {"source-ids": [1, 3], "field-id": 1001, "name": "composite", "transform": "custom_multi"}
            ]
          }],
          "default-spec-id": 0,
          "last-partition-id": 1001,
          "sort-orders": [{"order-id": 0, "fields": []}],
          "default-sort-order-id": 0,
          "encryption-keys": [
            {"key-id": "root-k1", "encrypted-key-metadata": "AQIDBA=="},
            {"key-id": "file-k2", "encrypted-key-metadata": "BQYHCA==", "encrypted-by-id": "root-k1"}
          ],
          "snapshots": [{
            "snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1734480000000,
            "manifest-list": "s3://bucket/v3-table/metadata/snap-10.avro",
            "schema-id": 0, "first-row-id": 0, "added-rows": 100,
            "summary": {"operation": "append"}
          }],
          "current-snapshot-id": 10,
          "properties": {}
        }
        """;

        var meta = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(v3Json));
        Assert.Equal(3, meta.FormatVersion);
        Assert.Equal(100, meta.NextRowId);
        Assert.Equal(2, meta.EncryptionKeys.Count);
        Assert.Equal("root-k1", meta.EncryptionKeys[1].EncryptedById);
        Assert.Equal(0, meta.Snapshots[0].FirstRowId);
        Assert.Equal(100, meta.Snapshots[0].AddedRows);
        Assert.Equal([1, 3], meta.PartitionSpecs[0].Fields[1].EffectiveSourceIds);
        Assert.Equal("gold", IcebergDefaultValues.Decode(meta.CurrentSchema.FindField(3)!.Type, meta.CurrentSchema.FindField(3)!.InitialDefault!.Value));
        Assert.Equal("OGC:CRS84", ((IcebergPrimitiveType)meta.CurrentSchema.FindField(5)!.Type).Crs);
        Assert.Equal("spherical", ((IcebergPrimitiveType)meta.CurrentSchema.FindField(6)!.Type).Algorithm);

        // Nanosecond timestamp transforms
        long ns = 1_767_225_600_123_456_789L; // 2026-01-01T00:00:00.123456789Z
        Assert.Equal(56, IcebergTransforms.Year("timestamptz_ns", ns));
        Assert.Equal(20454, IcebergTransforms.Day("timestamptz_ns", ns));
        Assert.Equal(ns, IcebergSingleValue.Decode("timestamptz_ns", IcebergSingleValue.Encode("timestamptz_ns", ns)));

        // Safe v2 -> v3 upgrade & downgrade refusal
        var v2 = IcebergSnapshotCommit.InitialMetadata("s3://bucket/up", """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""", formatVersion: 2);
        Assert.Equal(2, v2.FormatVersion);
        var upgraded = IcebergFormatUpgrade.UpgradeToV3(v2);
        Assert.Equal(3, upgraded.FormatVersion);
        Assert.Equal(0, upgraded.NextRowId);
        Assert.Throws<InvalidOperationException>(() => IcebergFormatUpgrade.RejectDowngrade(3, 2));
    }

    [Fact]
    public async Task V3ManifestsInheritRowLineageAndPlanMultipleDvsFromOnePuffinFile()
    {
        string dir = Directory.CreateTempSubdirectory("v3-manifest-").FullName;
        try
        {
            var local = new IcebergLocalFileIO(dir);
            string schemaJson = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""";
            var initial = IcebergSnapshotCommit.InitialMetadata(new Uri(dir).AbsoluteUri.TrimEnd('/'), schemaJson, formatVersion: 3);

            var f1 = new IcebergDataFile
            {
                Content = IcebergFileContent.Data,
                FilePath = new Uri(Path.Combine(dir, "f1.parquet")).AbsoluteUri,
                FileFormat = "PARQUET",
                Partition = new Dictionary<int, object?>().AsReadOnly(),
                RecordCount = 10,
                FileSizeInBytes = 128
            };
            var f2 = f1 with { FilePath = new Uri(Path.Combine(dir, "f2.parquet")).AbsoluteUri, RecordCount = 25 };

            string puffinPath = Path.Combine(dir, "dvs.puffin");
            string puffinUri = new Uri(puffinPath).AbsoluteUri;
            var dv1 = new Roaring64Bitmap(); dv1.Add(2);
            var dv2 = new Roaring64Bitmap(); dv2.Add(5); dv2.Add(6);
            IReadOnlyList<IcebergDataFile> dvFiles;
            await using (var ps = File.Create(puffinPath))
                dvFiles = await IcebergDeletionVector.WritePuffinAsync(ps, puffinUri,
                    [new(f1.FilePath, dv1), new(f2.FilePath, dv2)], snapshotId: 1, sequenceNumber: 1);

            var artifacts = new List<string>();
            var commit = new IcebergSnapshotCommit(local, null, initial, dir, artifacts);
            var (metaUri, snapId) = await commit.StageAsync(IcebergWriteMode.Append, Guid.NewGuid(),
                [f1, f2], CancellationToken.None, addedDeletes: dvFiles);

            var table = await IcebergTable.LoadAsync(local, metaUri);
            Assert.Equal(3, table.Metadata.FormatVersion);
            Assert.Equal(35, table.Metadata.NextRowId);
            Assert.Equal(0, table.Metadata.SelectSnapshot()!.FirstRowId);
            Assert.Equal(35, table.Metadata.SelectSnapshot()!.AddedRows);

            var tasks = new List<IcebergScanTask>();
            await foreach (var t in new IcebergScanPlanner().PlanAsync(table, snapId)) tasks.Add(t);
            Assert.Equal(2, tasks.Count);
            Assert.Equal(0, tasks[0].Data.FirstRowId);
            Assert.Equal(10, tasks[1].Data.FirstRowId);
            Assert.Equal(1, Assert.Single(tasks[0].Deletes).DataFile.RecordCount);
            Assert.Equal(2, Assert.Single(tasks[1].Deletes).DataFile.RecordCount);
            Assert.True(tasks[0].Deletes[0].DataFile.IsDeletionVector);
            Assert.True(tasks[1].Deletes[0].DataFile.IsDeletionVector);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }
}
