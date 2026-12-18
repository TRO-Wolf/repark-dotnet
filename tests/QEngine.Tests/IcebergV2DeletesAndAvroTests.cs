using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergV2DeletesAndAvroTests
{
    private const string SchemaJson = """
    {
      "type": "struct", "schema-id": 0,
      "fields": [
        {"id": 1, "name": "id", "required": true, "type": "long"},
        {"id": 2, "name": "grp", "required": true, "type": "string"}
      ]
    }
    """;

    private static RecordBatch MakeRows(params (long Id, string Grp)[] rows)
    {
        var schema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("grp", StringType.Default, false)
        ], null);
        var idB = new Int64Array.Builder();
        var grpB = new StringArray.Builder();
        foreach (var (id, grp) in rows) { idB.Append(id); grpB.Append(grp); }
        return new RecordBatch(schema, [idB.Build(), grpB.Build()], rows.Length);
    }

    private static (long Id, string Grp)[] ScanRows(IcebergTable table, long? snapshotId = null)
    {
        var rel = QueryEngine.BindIceberg(table, snapshotId: snapshotId);
        var result = new List<(long, string)>();
        foreach (var batch in rel.Read(CancellationToken.None))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var grps = (StringArray)batch.Column("grp");
                for (int i = 0; i < batch.Length; i++)
                    result.Add((ids.GetValue(i)!.Value, grps.GetString(i)));
            }
        }
        result.Sort((a, b) => a.Item1.CompareTo(b.Item1));
        return result.ToArray();
    }

    [Fact]
    public async Task V2PositionAndEqualityDeleteWritersCommitAndFilterOnScan()
    {
        string dir = Directory.CreateTempSubdirectory("v2-mor-deletes-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");

            string dataFilePath = "";
            var initial = MakeRows((1, "a"), (2, "b"), (3, "a"), (4, "c"), (5, "b"));
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "mor_v2"], IcebergWriteMode.Create, Guid.NewGuid(), SchemaJson),
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(initial.Schema, _ => [initial]), schema, dataDir, ct);
                    dataFilePath = res.Files[0].FilePath;
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });

            // Commit a V2 Parquet position delete removing row positions 0 (id=1) and 3 (id=4).
            var r2 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "mor_v2"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId),
                (_, dataDir, ct) => Task.FromResult(IcebergDeleteWriter.WritePositionDeletes(
                    [(dataFilePath, 3), (dataFilePath, 0), (dataFilePath, 0)], dataDir, cancellationToken: ct)));
            Assert.Equal(2, r2.Deleted);

            // Commit a V2 Parquet equality delete removing all rows where grp == "b" (id=2 and id=5).
            var eqSchema = new Schema([new Field("grp", StringType.Default, false)], null);
            var eqBuilder = new StringArray.Builder();
            eqBuilder.Append("b");
            var eqBatch = new RecordBatch(eqSchema, [eqBuilder.Build()], 1);

            var r3 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "mor_v2"], Guid.NewGuid(), r1.TableUuid, r2.SnapshotId),
                (tbl, dataDir, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                    new Relation(eqSchema, _ => [eqBatch]), tbl.Metadata.CurrentSchema, [2], dataDir, cancellationToken: ct)));
            Assert.Equal(1, r3.Deleted);

            var table = await catalog.LoadTableAsync(["ns", "mor_v2"]);
            Assert.Equal([(1L, "a"), (2L, "b"), (3L, "a"), (4L, "c"), (5L, "b")], ScanRows(table, r1.SnapshotId));
            Assert.Equal([(2L, "b"), (3L, "a"), (5L, "b")], ScanRows(table, r2.SnapshotId));
            Assert.Equal([(3L, "a")], ScanRows(table, r3.SnapshotId));

            // Metadata table relations expose exact snapshots, files, delete_files, manifests, partitions.
            var deleteFilesRel = QueryEngine.BindIcebergMetadataTable(table, "delete_files");
            int delFileRows = 0;
            foreach (var b in deleteFilesRel.Read(CancellationToken.None)) { using (b) delFileRows += b.Length; }
            Assert.Equal(2, delFileRows);

            var snapsRel = QueryEngine.BindIcebergMetadataTable(table, "snapshots");
            int snapRows = 0;
            foreach (var b in snapsRel.Read(CancellationToken.None)) { using (b) snapRows += b.Length; }
            Assert.Equal(3, snapRows);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V3DeletionVectorWriterAutoMergesExistingLiveDvs()
    {
        string dir = Directory.CreateTempSubdirectory("v3-dv-merge-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");

            string dataFilePath = "";
            var initial = MakeRows((10, "x"), (20, "y"), (30, "z"), (40, "w"));
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "dv_v3"], IcebergWriteMode.Create, Guid.NewGuid(), SchemaJson) { FormatVersion = 3 },
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(initial.Schema, _ => [initial]), schema, dataDir, ct);
                    dataFilePath = res.Files[0].FilePath;
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });

            var r2 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "dv_v3"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId),
                (tbl, dataDir, ct) => IcebergDeleteWriter.WriteDeletionVectorsAsync(
                    tbl, new Dictionary<string, IReadOnlyList<long>> { [dataFilePath] = [1] }, dataDir, 2, 2, ct));

            var r3 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "dv_v3"], Guid.NewGuid(), r1.TableUuid, r2.SnapshotId),
                (tbl, dataDir, ct) => IcebergDeleteWriter.WriteDeletionVectorsAsync(
                    tbl, new Dictionary<string, IReadOnlyList<long>> { [dataFilePath] = [3] }, dataDir, 3, 3, ct));

            var table = await catalog.LoadTableAsync(["ns", "dv_v3"]);
            Assert.Equal([(10L, "x"), (30L, "z"), (40L, "w")], ScanRows(table, r2.SnapshotId));
            Assert.Equal([(10L, "x"), (30L, "z")], ScanRows(table, r3.SnapshotId));

            // Confirm single live DV exists in latest snapshot (merged {1, 3})
            var liveDeletes = await IcebergMetadataTables.FilesAsync(table, contentFilter: IcebergFileContent.PositionDeletes);
            Assert.Single(liveDeletes);
            Assert.Equal(2, liveDeletes[0].RecordCount);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task AvroDataFileScanReadsByFieldIdAppliesDefaultsAndDeletes()
    {
        string dir = Directory.CreateTempSubdirectory("iceberg-avro-data-").FullName;
        try
        {
            string dataDir = Path.Combine(dir, "data");
            string metaDir = Path.Combine(dir, "metadata");
            Directory.CreateDirectory(dataDir);
            Directory.CreateDirectory(metaDir);
            var local = new IcebergLocalFileIO(dir);

            // Write an Avro OCF data file with field-id 1 (renamed later) and field-id 2, missing evolved field-id 3.
            string avroPath = Path.Combine(dataDir, "rows.avro");
            string avroSchemaJson = """
            {
              "type": "record", "name": "r",
              "fields": [
                {"name": "old_id", "type": "long", "field-id": 1},
                {"name": "name", "type": ["null", "string"], "field-id": 2}
              ]
            }
            """;
            var avroSchemaNode = JsonNode.Parse(avroSchemaJson)!.AsObject();
            var avroSchema = AvroSchema.Parse(Encoding.UTF8.GetBytes(avroSchemaJson), 64);
            AvroRecord[] records =
            [
                new AvroRecord(avroSchema, [100L, "alpha"]),
                new AvroRecord(avroSchema, [200L, null]),
                new AvroRecord(avroSchema, [300L, "gamma"])
            ];
            async IAsyncEnumerable<AvroRecord> StreamRecords() { foreach (var r in records) { await Task.Yield(); yield return r; } }
            await using (var fs = File.Create(avroPath))
                await AvroObjectContainerWriter.WriteAsync(fs, avroSchemaNode,
                    new Dictionary<string, string>(StringComparer.Ordinal), StreamRecords(),
                    new IcebergManifestWriteOptions(), CancellationToken.None);

            var dataFile = new IcebergDataFile
            {
                Content = IcebergFileContent.Data,
                FileFormat = "AVRO",
                FilePath = new Uri(avroPath).AbsoluteUri,
                Partition = new Dictionary<int, object?>().AsReadOnly(),
                RecordCount = 3,
                FileSizeInBytes = new FileInfo(avroPath).Length
            };

            // Add a v3 Puffin DV deleting position 1 (200L, null).
            string dvPath = Path.Combine(dataDir, "dv.puffin");
            var bm = new Roaring64Bitmap();
            bm.Add(1);
            IReadOnlyList<IcebergDataFile> dvs;
            await using (var ps = File.Create(dvPath))
                dvs = await IcebergDeletionVector.WritePuffinAsync(ps, new Uri(dvPath).AbsoluteUri, [new(dataFile.FilePath, bm)], 1, 1);

            string tableMetaJson = new JsonObject
            {
                ["format-version"] = 3,
                ["table-uuid"] = "bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb",
                ["location"] = new Uri(dir).AbsoluteUri.TrimEnd('/'),
                ["last-sequence-number"] = 1,
                ["next-row-id"] = 3,
                ["last-updated-ms"] = 1734480000000,
                ["last-column-id"] = 3,
                ["schemas"] = new JsonArray(JsonNode.Parse("""
                {
                  "type": "struct", "schema-id": 0,
                  "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "name", "required": false, "type": "string"},
                    {"id": 3, "name": "region", "required": true, "type": "string", "initial-default": "us-east-1"}
                  ]
                }
                """)),
                ["current-schema-id"] = 0,
                ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-spec-id"] = 0,
                ["last-partition-id"] = 999,
                ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-sort-order-id"] = 0,
                ["properties"] = new JsonObject()
            }.ToJsonString();
            var baseMeta = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(tableMetaJson));

            var mw = new IcebergManifestWriter();
            string dmPath = Path.Combine(metaDir, "m-data.avro");
            IcebergManifest dm;
            await using (var ms = File.Create(dmPath))
                dm = await mw.WriteManifestAsync(ms, new Uri(dmPath).AbsoluteUri, baseMeta.CurrentSchema, baseMeta.PartitionSpecs[0],
                    IcebergManifestContent.Data, 1, 1, [new(IcebergEntryStatus.Added, 1, null, null, dataFile)], formatVersion: 3, firstRowId: 0);
            string delPath = Path.Combine(metaDir, "m-del.avro");
            IcebergManifest delM;
            await using (var ms = File.Create(delPath))
                delM = await mw.WriteManifestAsync(ms, new Uri(delPath).AbsoluteUri, baseMeta.CurrentSchema, baseMeta.PartitionSpecs[0],
                    IcebergManifestContent.Deletes, 1, 1, [new(IcebergEntryStatus.Added, 1, null, null, dvs[0])], formatVersion: 3);
            string mlPath = Path.Combine(metaDir, "list.avro");
            await using (var ls = File.Create(mlPath))
                await mw.WriteManifestListAsync(ls, 1, null, 1, [dm, delM], formatVersion: 3);

            var fullJson = JsonNode.Parse(tableMetaJson)!.AsObject();
            fullJson["snapshots"] = new JsonArray(new JsonObject
            {
                ["snapshot-id"] = 1,
                ["sequence-number"] = 1,
                ["timestamp-ms"] = 1734480000000,
                ["manifest-list"] = new Uri(mlPath).AbsoluteUri,
                ["schema-id"] = 0,
                ["first-row-id"] = 0,
                ["added-rows"] = 3,
                ["summary"] = new JsonObject { ["operation"] = "append" }
            });
            fullJson["current-snapshot-id"] = 1;
            string metaPath = Path.Combine(metaDir, "v1.metadata.json");
            await File.WriteAllBytesAsync(metaPath, JsonSerializer.SerializeToUtf8Bytes(fullJson));

            var table = await IcebergTable.LoadAsync(local, new Uri(metaPath).AbsoluteUri);
            var rel = QueryEngine.BindIceberg(table, columns: ["id", "name", "region", "_pos", "_row_id"]);
            var rows = new List<(long Id, string? Name, string Region, long Pos, long RowId)>();
            foreach (var b in rel.Read(CancellationToken.None))
            {
                using (b)
                {
                    var ids = (Int64Array)b.Column("id");
                    var names = (StringArray)b.Column("name");
                    var regions = (StringArray)b.Column("region");
                    var poses = (Int64Array)b.Column("_pos");
                    var rowIds = (Int64Array)b.Column("_row_id");
                    for (int i = 0; i < b.Length; i++)
                        rows.Add((ids.GetValue(i)!.Value, names.IsNull(i) ? null : names.GetString(i),
                            regions.GetString(i), poses.GetValue(i)!.Value, rowIds.GetValue(i)!.Value));
                }
            }
            Assert.Equal([(100L, "alpha", "us-east-1", 0L, 0L), (300L, "gamma", "us-east-1", 2L, 2L)], rows);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }
}
