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

    [Fact]
    public async Task Roaring64AndPuffinRejectMalformedInputsAndSupportNonSeekableWrites()
    {
        // Reject high key > int.MaxValue (would wrap to negative signed long).
        var validBm = new Roaring64Bitmap();
        validBm.Add(1);
        byte[] badHigh = validBm.SerializePortable();
        badHigh[11] = 0x80; // set high bit of uint32 high key
        Assert.Throws<InvalidDataException>(() => Roaring64Bitmap.DeserializePortable(badHigh));

        // Reject adjacent and overlapping runs in Roaring32 run container.
        static byte[] BuildRunRoaring64(params (ushort Start, ushort LenMinusOne)[] runs)
        {
            using var ms = new MemoryStream();
            using var bw = new BinaryWriter(ms);
            bw.Write(1L); // 1 high key
            bw.Write(0u); // high = 0
            bw.Write((uint)(12347u | (0u << 16))); // SerialCookie, size=1 (no offsets)
            bw.Write((byte)0x01); // run bit set
            bw.Write((ushort)0); // mid key 0
            int card = runs.Sum(r => r.LenMinusOne + 1);
            bw.Write((ushort)(card - 1));
            bw.Write((ushort)runs.Length);
            foreach (var (s, l) in runs) { bw.Write(s); bw.Write(l); }
            return ms.ToArray();
        }
        Assert.Throws<InvalidDataException>(() => Roaring64Bitmap.DeserializePortable(BuildRunRoaring64((10, 2), (13, 1)))); // adjacent
        Assert.Throws<InvalidDataException>(() => Roaring64Bitmap.DeserializePortable(BuildRunRoaring64((10, 3), (12, 2)))); // overlapping
        Assert.Throws<InvalidDataException>(() => Roaring64Bitmap.DeserializePortable(BuildRunRoaring64((20, 1), (5, 1))));  // unsorted

        // Puffin WritePuffinAsync on a non-seekable stream reports exact FileSizeInBytes.
        var dv = new Roaring64Bitmap();
        dv.Add(7);
        using var backing = new MemoryStream();
        await using var nonSeekable = new NonSeekableWriteStream(backing);
        var files = await IcebergDeletionVector.WritePuffinAsync(nonSeekable, "file:///tbl/data/dv.puffin",
            [new("file:///tbl/data/f1.parquet", dv)], snapshotId: 42, sequenceNumber: 1);
        Assert.Equal(backing.Length, files[0].FileSizeInBytes);

        // Malformed JSON footer throws InvalidDataException (not JsonException).
        using var badJsonPuffin = new MemoryStream();
        byte[] magic = "PFA1"u8.ToArray();
        byte[] garbage = "{not-json"u8.ToArray();
        badJsonPuffin.Write(magic);
        badJsonPuffin.Write(magic);
        badJsonPuffin.Write(garbage);
        byte[] trailer = new byte[12];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(trailer.AsSpan(0, 4), garbage.Length);
        magic.CopyTo(trailer.AsSpan(8, 4));
        badJsonPuffin.Write(trailer);
        badJsonPuffin.Position = 0;
        await Assert.ThrowsAsync<InvalidDataException>(async () => await PuffinFile.ReadFooterAsync(badJsonPuffin));

        // Out-of-range int32 in Puffin fields throws InvalidDataException.
        using var badFieldsPuffin = new MemoryStream();
        byte[] badFieldsFooter = """{"blobs":[{"type":"t","fields":[3000000000],"snapshot-id":1,"sequence-number":1,"offset":4,"length":0}]}"""u8.ToArray();
        badFieldsPuffin.Write(magic);
        badFieldsPuffin.Write(magic);
        badFieldsPuffin.Write(badFieldsFooter);
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(trailer.AsSpan(0, 4), badFieldsFooter.Length);
        badFieldsPuffin.Write(trailer);
        badFieldsPuffin.Position = 0;
        await Assert.ThrowsAsync<InvalidDataException>(async () => await PuffinFile.ReadFooterAsync(badFieldsPuffin));
    }

    [Fact]
    public void V3DefaultsSchemaMetadataSortAndEvolutionValidationRejectInvalidInputs()
    {
        // O(N) deeply nested struct default (depth 30 would take ~2^30 calls under exponential double recursion).
        int nextId = 100;
        IcebergStructType BuildDeepStruct(int depth, out JsonObject defaultObj)
        {
            int fid = nextId++;
            string key = fid.ToString(System.Globalization.CultureInfo.InvariantCulture);
            if (depth == 0)
            {
                defaultObj = new JsonObject { [key] = 42 };
                return new IcebergStructType([new IcebergNestedField(fid, "leaf", required: true, new IcebergPrimitiveType("int"))]);
            }
            var inner = BuildDeepStruct(depth - 1, out var innerDefault);
            defaultObj = new JsonObject { [key] = innerDefault };
            return new IcebergStructType([new IcebergNestedField(fid, "child", required: true, inner)]);
        }
        var deepType = BuildDeepStruct(30, out var deepDefault);
        using (var deepDoc = JsonDocument.Parse(deepDefault.ToJsonString()))
        {
            IcebergDefaultValues.Validate(deepType, deepDoc.RootElement, required: true);
            Assert.NotNull(IcebergDefaultValues.Decode(deepType, deepDoc.RootElement));
        }

        // Non-null defaults rejected for variant/geometry/geography/unknown; invalid tz offset & ns overflow throw InvalidDataException.
        foreach (string t in new[] { "variant", "geometry", "geography", "geometry(EPSG:4326)", "geography(EPSG:4326, spherical)", "unknown" })
        {
            var pt = IcebergPrimitiveType.Parse(t, formatVersion: 3);
            using var hexDoc = JsonDocument.Parse("\"deadbeef\"");
            Assert.Throws<InvalidDataException>(() => IcebergDefaultValues.Validate(pt, hexDoc.RootElement, required: false));
            Assert.Throws<InvalidDataException>(() => IcebergDefaultValues.Decode(pt, hexDoc.RootElement));
        }
        using (var badTz = JsonDocument.Parse("\"2026-01-01T00:00:00+25:00\""))
            Assert.Throws<InvalidDataException>(() => IcebergDefaultValues.Decode(IcebergPrimitiveType.Parse("timestamptz", 3), badTz.RootElement));
        using (var badTzMin = JsonDocument.Parse("\"2026-01-01T00:00:00-01:60\""))
            Assert.Throws<InvalidDataException>(() => IcebergDefaultValues.Decode(IcebergPrimitiveType.Parse("timestamptz", 3), badTzMin.RootElement));
        using (var overflowNs = JsonDocument.Parse("\"9999-12-31T23:59:59Z\""))
            Assert.Throws<InvalidDataException>(() => IcebergDefaultValues.Decode(IcebergPrimitiveType.Parse("timestamptz_ns", 3), overflowNs.RootElement));

        // Geospatial CRS strings with nested parentheses and commas parse cleanly.
        var wktGeom = IcebergPrimitiveType.Parse("""geometry(GEOGCRS["WGS 84", DATUM["WGS 84 (ensemble)", ELLIPSOID["WGS 84",6378137,298.257223563]]])""", 3);
        Assert.Contains("WGS 84 (ensemble)", wktGeom.Crs);
        var wktGeog = IcebergPrimitiveType.Parse("""geography(GEOGCRS["WGS 84", DATUM["WGS 84 (ensemble)"]], vincenty)""", 3);
        Assert.Equal("""GEOGCRS["WGS 84", DATUM["WGS 84 (ensemble)"]]""", wktGeog.Crs);
        Assert.Equal("vincenty", wktGeog.Algorithm);

        static IcebergTableMetadata ParseV3(Action<JsonObject> mutate)
        {
            var root = JsonNode.Parse("""
            {
              "format-version": 3,
              "table-uuid": "12345678-1234-4321-8765-123456789abc",
              "location": "s3://bucket/v3",
              "last-sequence-number": 1,
              "next-row-id": 10,
              "last-updated-ms": 1000,
              "last-column-id": 10,
              "schemas": [{
                "type": "struct", "schema-id": 0,
                "fields": [
                  {"id": 1, "name": "id", "required": true, "type": "long"},
                  {"id": 2, "name": "grp", "required": false, "type": "string"},
                  {"id": 3, "name": "v", "required": false, "type": "variant"},
                  {"id": 4, "name": "g", "required": false, "type": "geometry"},
                  {"id": 5, "name": "u", "required": false, "type": "unknown"},
                  {"id": 6, "name": "d", "required": false, "type": "double"}
                ]
              }],
              "current-schema-id": 0,
              "partition-specs": [{"spec-id": 0, "fields": []}],
              "default-spec-id": 0,
              "last-partition-id": 1005,
              "sort-orders": [{"order-id": 0, "fields": []}],
              "default-sort-order-id": 0,
              "properties": {}
            }
            """)!.AsObject();
            mutate(root);
            return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
        }

        // SchemaReader rejects required unknown field, required unknown list element, and unknown map key.
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["schemas"]![0]!["fields"]![4]!["required"] = true));
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["schemas"]![0]!["fields"]!.AsArray().Add(JsonNode.Parse("""{"id":7,"name":"lu","required":false,"type":{"type":"list","element-id":8,"element-required":true,"element":"unknown"}}"""))));
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["schemas"]![0]!["fields"]!.AsArray().Add(JsonNode.Parse("""{"id":7,"name":"mu","required":false,"type":{"type":"map","key-id":8,"key":"unknown","value-id":9,"value-required":false,"value":"string"}}"""))));

        // MetadataReader rejects both source-id and source-ids.
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":1,"source-ids":[1,2],"field-id":1000,"name":"bad","transform":"bucket[4]"}]""")));

        // MetadataReader disallows identity and unknown transforms on variant/geometry/unknown, while allowing void.
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":3,"field-id":1000,"name":"pv","transform":"identity"}]""")));
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":4,"field-id":1000,"name":"pg","transform":"custom_x"}]""")));
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":5,"field-id":1000,"name":"pu","transform":"identity"}]""")));
        var voidOk = ParseV3(r => r["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":3,"field-id":1000,"name":"pv","transform":"void"}]"""));
        Assert.Single(voidOk.PartitionSpecs[0].Fields);

        // Encryption key cycles rejected.
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["encryption-keys"] = JsonNode.Parse("""
            [{"key-id":"k1","encrypted-key-metadata":"AQID","encrypted-by-id":"k2"},
             {"key-id":"k2","encrypted-key-metadata":"AQID","encrypted-by-id":"k1"}]
            """)));
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["encryption-keys"] = JsonNode.Parse("""
            [{"key-id":"k1","encrypted-key-metadata":"AQID","encrypted-by-id":"k1"}]
            """)));

        // ValidateSnapshots catches FirstRowId + AddedRows overflow and rejects FirstRowId > NextRowId.
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["snapshots"] = JsonNode.Parse("""
            [{"snapshot-id":1,"sequence-number":1,"timestamp-ms":1000,"manifest-list":"s3://b/l.avro","schema-id":0,"first-row-id":9223372036854775807,"added-rows":1,"summary":{"operation":"append"}}]
            """)));
        Assert.Throws<InvalidDataException>(() => ParseV3(r => r["snapshots"] = JsonNode.Parse("""
            [{"snapshot-id":1,"sequence-number":1,"timestamp-ms":1000,"manifest-list":"s3://b/l.avro","schema-id":0,"first-row-id":11,"summary":{"operation":"append"}}]
            """)));

        // SortOrderEvolution: order-0 fast path even when order-0 was omitted, rejects V3 non-comparable types & invalid multi-arg transforms.
        var omittedZero = ParseV3(r =>
        {
            r["sort-orders"] = JsonNode.Parse("""[{"order-id":1,"fields":[{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}]""");
            r["default-sort-order-id"] = 1;
        });
        var backToUnsorted = IcebergSortOrderEvolution.Apply(omittedZero, []);
        Assert.Equal(0, backToUnsorted.DefaultSortOrderId);
        Assert.Contains(backToUnsorted.SortOrders, o => o.OrderId == 0 && o.Fields.Count == 0);

        var baseV3 = ParseV3(_ => { });
        Assert.Throws<ArgumentException>(() => IcebergSortOrderEvolution.Apply(baseV3, [new IcebergSortFieldSpec("v")]));
        Assert.Throws<ArgumentException>(() => IcebergSortOrderEvolution.Apply(baseV3, [new IcebergSortFieldSpec("g")]));
        Assert.Throws<ArgumentException>(() => IcebergSortOrderEvolution.Apply(baseV3, [new IcebergSortFieldSpec("u")]));
        Assert.Throws<ArgumentException>(() => IcebergSortOrderEvolution.Apply(baseV3, [new IcebergSortFieldSpec("", "identity", SourceColumns: ["id", "grp"])]));
        Assert.Throws<ArgumentException>(() => IcebergSortOrderEvolution.Apply(baseV3, [new IcebergSortFieldSpec("", "year", SourceColumns: ["id", "grp"])]));
        Assert.Throws<NotSupportedException>(() => IcebergSortOrderEvolution.Apply(baseV3, [new IcebergSortFieldSpec("", "bucket[8]", SourceColumns: ["id", "d"])]));

        // SchemaEvolution protects ALL EffectiveSourceIds (including 2nd source column of multi-arg partition/sort spec).
        var multiPartMeta = ParseV3(r => r["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-ids":[1,2],"field-id":1000,"name":"multi","transform":"custom_multi"}]"""));
        Assert.Throws<ArgumentException>(() => IcebergSchemaEvolution.Apply(multiPartMeta, [new IcebergSchemaChange("drop", "grp")]));
    }

    [Fact]
    public async Task ScanPlannerCountsDvSlicesAgainstMaxLiveFilesAndManifestReaderGuardsDvSliceOverflow()
    {
        // ManifestReader DV slice overflow check (long.MaxValue + 12 must not wrap negative).
        var avroSchema = AvroSchema.Parse(Encoding.UTF8.GetBytes("""
        {
          "type": "record", "name": "r2",
          "fields": [
            {"name": "content", "type": "int", "field-id": 134},
            {"name": "file_path", "type": "string", "field-id": 100},
            {"name": "file_format", "type": "string", "field-id": 101},
            {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}, "field-id": 102},
            {"name": "record_count", "type": "long", "field-id": 103},
            {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
            {"name": "referenced_data_file", "type": ["null", "string"], "field-id": 143},
            {"name": "content_offset", "type": ["null", "long"], "field-id": 144},
            {"name": "content_size_in_bytes", "type": ["null", "long"], "field-id": 145}
          ]
        }
        """), 64);
        var partRecord = new AvroRecord(avroSchema.Fields[3].Schema, []);
        var overflowRec = new AvroRecord(avroSchema, [1, "file:///x.puffin", "PUFFIN", partRecord, 1L, 100L, "file:///f.parquet", long.MaxValue, 12L]);
        Assert.Throws<InvalidDataException>(() => IcebergManifestReader.ReadDataFile(overflowRec, 3, IcebergManifestContent.Deletes, []));

        // ScanPlanner counts dvSlices against MaxLiveFiles.
        string dir = Directory.CreateTempSubdirectory("v3-max-live-").FullName;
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
                RecordCount = 5,
                FileSizeInBytes = 64
            };
            var f2 = f1 with { FilePath = new Uri(Path.Combine(dir, "f2.parquet")).AbsoluteUri };
            string puffinPath = Path.Combine(dir, "dvs.puffin");
            var bm = new Roaring64Bitmap(); bm.Add(0);
            IReadOnlyList<IcebergDataFile> dvFiles;
            await using (var ps = File.Create(puffinPath))
                dvFiles = await IcebergDeletionVector.WritePuffinAsync(ps, new Uri(puffinPath).AbsoluteUri,
                    [new(f1.FilePath, bm), new(f2.FilePath, bm)], 1, 1);

            var artifacts = new List<string>();
            var commit = new IcebergSnapshotCommit(local, null, initial, dir, artifacts);
            var (metaUri, snapId) = await commit.StageAsync(IcebergWriteMode.Append, Guid.NewGuid(),
                [f1, f2], CancellationToken.None, addedDeletes: dvFiles);
            var table = await IcebergTable.LoadAsync(local, metaUri);

            // 2 DV slices + 2 data files = 4 live files; limit of 2 must fail closed.
            var planner = new IcebergScanPlanner(new IcebergPlanningLimits(MaxLiveFiles: 2));
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
            {
                await foreach (var _ in planner.PlanAsync(table, snapId)) { }
            });
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    private sealed class NonSeekableWriteStream(Stream inner) : Stream
    {
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() => inner.Flush();
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);
        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) => inner.WriteAsync(buffer, cancellationToken);
    }
}
