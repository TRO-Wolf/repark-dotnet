using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergV3ScanTests
{
    [Fact]
    public async Task V3ScanAppliesPuffinDeletionVectorInitialDefaultsAndRowLineageVirtualColumns()
    {
        string dir = Directory.CreateTempSubdirectory("v3-scan-").FullName;
        try
        {
            string dataDir = Path.Combine(dir, "data");
            string metaDir = Path.Combine(dir, "metadata");
            Directory.CreateDirectory(dataDir);
            Directory.CreateDirectory(metaDir);
            var local = new IcebergLocalFileIO(dir);
            string tableRoot = new Uri(dir).AbsoluteUri.TrimEnd('/');

            string v1MetaJson = new JsonObject
            {
                ["format-version"] = 3,
                ["table-uuid"] = "aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa",
                ["location"] = tableRoot,
                ["last-sequence-number"] = 0,
                ["next-row-id"] = 0,
                ["last-updated-ms"] = 1734480000000,
                ["last-column-id"] = 2,
                ["schemas"] = new JsonArray(JsonNode.Parse("""
                {
                  "type": "struct", "schema-id": 0,
                  "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "label", "required": false, "type": "string"}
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
            var initial = IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(v1MetaJson));

            // Write a real 10-row Parquet data file using QEngine's native IcebergDataWriter.
            var arrowSchema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("label", StringType.Default, nullable: true)
            ], null);
            var idBuilder = new Int64Array.Builder();
            var labelBuilder = new StringArray.Builder();
            for (long i = 0; i < 10; i++)
            {
                idBuilder.Append(100 + i);
                labelBuilder.Append($"row-{i}");
            }
            var inputBatch = new RecordBatch(arrowSchema, [idBuilder.Build(), labelBuilder.Build()], 10);
            var stagedFiles = IcebergDataWriter.Write(new Relation(arrowSchema, _ => [inputBatch]), initial.CurrentSchema, dataDir, CancellationToken.None);
            var dataFile = Assert.Single(stagedFiles);

            // Write a Puffin Deletion Vector deleting row positions 1, 4, and 7.
            string dvPath = Path.Combine(dataDir, "dv-snap2.puffin");
            var deleted = new Roaring64Bitmap();
            deleted.Add(1); deleted.Add(4); deleted.Add(7);
            IReadOnlyList<IcebergDataFile> dvFiles;
            await using (var ps = File.Create(dvPath))
                dvFiles = await IcebergDeletionVector.WritePuffinAsync(ps, new Uri(dvPath).AbsoluteUri,
                    [new(dataFile.FilePath, deleted)], snapshotId: 2, sequenceNumber: 2);

            // Build evolved v3 schema adding required column 'tier' with initial-default="gold" (no Parquet rewrite!).
            var evolvedJson = JsonNode.Parse(v1MetaJson)!.AsObject();
            evolvedJson["last-column-id"] = 3;
            evolvedJson["current-schema-id"] = 1;
            evolvedJson["last-sequence-number"] = 2;
            evolvedJson["next-row-id"] = 10;
            evolvedJson["schemas"]!.AsArray().Add(JsonNode.Parse("""
            {
              "type": "struct", "schema-id": 1,
              "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "label", "required": false, "type": "string"},
                {"id": 3, "name": "tier", "required": true, "type": "string", "initial-default": "gold", "write-default": "silver"}
              ]
            }
            """));
            var evolvedTemp = IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(evolvedJson));

            var writer = new IcebergManifestWriter();
            string dataManifestPath = Path.Combine(metaDir, "m-data.avro");
            string dataManifestUri = new Uri(dataManifestPath).AbsoluteUri;
            IcebergManifest dataManifest;
            await using (var ms = File.Create(dataManifestPath))
                dataManifest = await writer.WriteManifestAsync(ms, dataManifestUri, initial.CurrentSchema, initial.PartitionSpecs[0],
                    IcebergManifestContent.Data, snapshotId: 1, sequenceNumber: 1,
                    [new IcebergManifestWriteEntry(IcebergEntryStatus.Added, 1, null, null, dataFile)],
                    formatVersion: 3, firstRowId: 0);

            string delManifestPath = Path.Combine(metaDir, "m-del.avro");
            string delManifestUri = new Uri(delManifestPath).AbsoluteUri;
            IcebergManifest delManifest;
            await using (var ms = File.Create(delManifestPath))
                delManifest = await writer.WriteManifestAsync(ms, delManifestUri, evolvedTemp.CurrentSchema, evolvedTemp.PartitionSpecs[0],
                    IcebergManifestContent.Deletes, snapshotId: 2, sequenceNumber: 2,
                    [new IcebergManifestWriteEntry(IcebergEntryStatus.Added, 2, null, null, dvFiles[0])],
                    formatVersion: 3);

            string listPath = Path.Combine(metaDir, "snap-2.avro");
            string listUri = new Uri(listPath).AbsoluteUri;
            await using (var ls = File.Create(listPath))
                await writer.WriteManifestListAsync(ls, snapshotId: 2, parentSnapshotId: null, sequenceNumber: 2,
                    [dataManifest, delManifest], formatVersion: 3);

            evolvedJson["snapshots"] = new JsonArray(new JsonObject
            {
                ["snapshot-id"] = 2,
                ["sequence-number"] = 2,
                ["timestamp-ms"] = 1734480001000,
                ["manifest-list"] = listUri,
                ["schema-id"] = 1,
                ["first-row-id"] = 0,
                ["added-rows"] = 10,
                ["summary"] = new JsonObject { ["operation"] = "append" }
            });
            evolvedJson["current-snapshot-id"] = 2;
            string meta2Path = Path.Combine(metaDir, "v2.metadata.json");
            await File.WriteAllBytesAsync(meta2Path, JsonSerializer.SerializeToUtf8Bytes(evolvedJson));
            var table = await IcebergTable.LoadAsync(local, new Uri(meta2Path).AbsoluteUri);

            var relation = QueryEngine.BindIceberg(table,
                columns: ["id", "label", "tier", "_pos", "_row_id", "_last_updated_sequence_number", "_file", "_spec_id"]);

            var observed = new List<(long Id, string Label, string Tier, long Pos, long RowId, long Seq, string File, int Spec)>();
            foreach (var batch in relation.Read(CancellationToken.None))
            {
                using (batch)
                {
                    var ids = (Int64Array)batch.Column("id");
                    var labels = (StringArray)batch.Column("label");
                    var tiers = (StringArray)batch.Column("tier");
                    var poses = (Int64Array)batch.Column("_pos");
                    var rowIds = (Int64Array)batch.Column("_row_id");
                    var seqs = (Int64Array)batch.Column("_last_updated_sequence_number");
                    var files = (StringArray)batch.Column("_file");
                    var specs = (Int32Array)batch.Column("_spec_id");
                    for (int r = 0; r < batch.Length; r++)
                        observed.Add((ids.GetValue(r)!.Value, labels.GetString(r), tiers.GetString(r),
                            poses.GetValue(r)!.Value, rowIds.GetValue(r)!.Value, seqs.GetValue(r)!.Value,
                            files.GetString(r), specs.GetValue(r)!.Value));
                }
            }

            long[] expectedPos = [0, 2, 3, 5, 6, 8, 9];
            Assert.Equal(expectedPos.Length, observed.Count);
            for (int i = 0; i < expectedPos.Length; i++)
            {
                long p = expectedPos[i];
                Assert.Equal(100 + p, observed[i].Id);
                Assert.Equal($"row-{p}", observed[i].Label);
                Assert.Equal("gold", observed[i].Tier);
                Assert.Equal(p, observed[i].Pos);
                Assert.Equal(p, observed[i].RowId);
                Assert.Equal(1, observed[i].Seq);
                Assert.Equal(dataFile.FilePath, observed[i].File);
                Assert.Equal(0, observed[i].Spec);
            }
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V3LocalCatalogLifecycleTypesWriteDefaultsRowLineageAndUpgradeFromV2()
    {
        string dir = Directory.CreateTempSubdirectory("v3-local-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["analytics"]);
            catalog.CreateNamespace("analytics");

            string v3Schema = """
            {
              "type": "struct", "schema-id": 0,
              "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "ts_ns", "required": false, "type": "timestamp_ns"},
                {"id": 3, "name": "tz_ns", "required": false, "type": "timestamptz_ns"},
                {"id": 4, "name": "payload", "required": false, "type": "variant"},
                {"id": 5, "name": "geom", "required": false, "type": "geometry"},
                {"id": 6, "name": "tier", "required": true, "type": "string", "initial-default": "bronze", "write-default": "platinum"}
              ]
            }
            """;

            var inputSchema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("ts_ns", new TimestampType(TimeUnit.Nanosecond, (string?)null), nullable: true),
                new Field("tz_ns", new TimestampType(TimeUnit.Nanosecond, "UTC"), nullable: true),
                new Field("payload", BinaryType.Default, nullable: true),
                new Field("geom", BinaryType.Default, nullable: true)
            ], null);

            RecordBatch MakeBatch(long startId)
            {
                var ids = new Int64Array.Builder();
                var ts = new List<object?>();
                var tz = new List<object?>();
                var payload = new BinaryArray.Builder();
                var geom = new BinaryArray.Builder();
                for (long i = 0; i < 3; i++)
                {
                    ids.Append(startId + i);
                    ts.Add(1_734_480_000_000_000_123L + i);
                    tz.Add(1_734_480_000_000_000_456L + i);
                    payload.Append([(byte)(0x01 + i), 0x42]);
                    geom.Append([0x01, 0x01, 0x00, 0x00, 0x00, (byte)i]);
                }
                return new RecordBatch(inputSchema, [
                    ids.Build(),
                    ArrowValues.Build(new TimestampType(TimeUnit.Nanosecond, (string?)null), ts),
                    ArrowValues.Build(new TimestampType(TimeUnit.Nanosecond, "UTC"), tz),
                    payload.Build(),
                    geom.Build()
                ], 3);
            }

            var createReq = new IcebergWriteRequest(["analytics", "events_v3"], IcebergWriteMode.Create, Guid.NewGuid(), v3Schema)
            {
                FormatVersion = 3
            };
            var r1 = await catalog.WriteAsync(createReq, (schema, dataDir, ct) =>
            {
                var res = IcebergDataWriter.WriteWithDigest(new Relation(inputSchema, _ => [MakeBatch(1)]), schema, dataDir, ct);
                return new IcebergStagedData(res.Files, res.InputSha256);
            });
            Assert.Equal(3, r1.Rows);

            var appendReq = new IcebergWriteRequest(["analytics", "events_v3"], IcebergWriteMode.Append, Guid.NewGuid(), v3Schema,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId);
            var r2 = await catalog.WriteAsync(appendReq, (schema, dataDir, ct) =>
            {
                var res = IcebergDataWriter.WriteWithDigest(new Relation(inputSchema, _ => [MakeBatch(10)]), schema, dataDir, ct);
                return new IcebergStagedData(res.Files, res.InputSha256);
            });
            Assert.Equal(3, r2.Rows);

            var table = await catalog.LoadTableAsync(["analytics", "events_v3"]);
            Assert.Equal(3, table.Metadata.FormatVersion);
            Assert.Equal(6, table.Metadata.NextRowId);

            var scan = QueryEngine.BindIceberg(table, columns: ["id", "ts_ns", "tz_ns", "payload", "geom", "tier", "_row_id"]);
            var rows = new List<(long Id, long Ts, long Tz, byte[] Payload, byte[] Geom, string Tier, long RowId)>();
            foreach (var batch in scan.Read(CancellationToken.None))
            {
                using (batch)
                {
                    var ids = (Int64Array)batch.Column("id");
                    var ts = (TimestampArray)batch.Column("ts_ns");
                    var tz = (TimestampArray)batch.Column("tz_ns");
                    var payloads = (StructArray)batch.Column("payload");
                    var payloadValues = (BinaryArray)payloads.Fields[1];
                    var geoms = (BinaryArray)batch.Column("geom");
                    var tiers = (StringArray)batch.Column("tier");
                    var rowIds = (Int64Array)batch.Column("_row_id");
                    for (int i = 0; i < batch.Length; i++)
                        rows.Add((ids.GetValue(i)!.Value, ts.Values[i], tz.Values[i],
                            payloadValues.GetBytes(i).ToArray(), geoms.GetBytes(i).ToArray(),
                            tiers.GetString(i), rowIds.GetValue(i)!.Value));
                }
            }
            rows.Sort((a, b) => a.RowId.CompareTo(b.RowId));
            Assert.Equal(6, rows.Count);
            Assert.Equal([0L, 1L, 2L, 3L, 4L, 5L], rows.Select(r => r.RowId).ToArray());
            Assert.All(rows, r => Assert.Equal("platinum", r.Tier));
            Assert.Equal(1_734_480_000_000_000_123L, rows[0].Ts);
            Assert.Equal(1_734_480_000_000_000_456L, rows[0].Tz);
            Assert.Equal(new byte[] { 0x01, 0x42 }, rows[0].Payload);

            // Create v2 table and upgrade it in-place to v3, verifying idempotency and post-upgrade row lineage.
            var v2Schema = new Schema([new Field("id", Int64Type.Default, nullable: false)], null);
            var v2Create = await IcebergDataWriter.CreateEmptyAsync(catalog, ["analytics", "legacy_v2"], v2Schema, Guid.NewGuid());
            var beforeUpgrade = await catalog.LoadTableAsync(["analytics", "legacy_v2"]);
            Assert.Equal(2, beforeUpgrade.Metadata.FormatVersion);

            var upOp = Guid.NewGuid();
            var upReceipt = await catalog.UpgradeFormatVersionAsync(["analytics", "legacy_v2"], upOp, 3, v2Create.TableUuid);
            Assert.Equal(3, upReceipt.Rows);
            Assert.False(upReceipt.Replayed);
            var upReplay = await catalog.UpgradeFormatVersionAsync(["analytics", "legacy_v2"], upOp, 3, v2Create.TableUuid);
            Assert.True(upReplay.Replayed);

            var afterUpgrade = await catalog.LoadTableAsync(["analytics", "legacy_v2"]);
            Assert.Equal(3, afterUpgrade.Metadata.FormatVersion);
            Assert.Equal(0, afterUpgrade.Metadata.NextRowId);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V3DeletionVectorReplacementPreservesTimeTravelSnapshotIsolation()
    {
        string dir = Directory.CreateTempSubdirectory("v3-dv-tt-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["analytics"]);
            catalog.CreateNamespace("analytics");
            string schemaJson = """
            {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}
            """;
            var arrowSchema = new Schema([new Field("id", Int64Type.Default, nullable: false)], null);
            var b = new Int64Array.Builder();
            for (long i = 0; i < 6; i++) b.Append(i);
            var batch = new RecordBatch(arrowSchema, [b.Build()], 6);

            // Snap 1: create v3 table with 6 rows [0..5]
            string dataFilePath = "";
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["analytics", "dv_table"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [batch]), schema, dataDir, ct);
                    dataFilePath = res.Files[0].FilePath;
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });

            // Snap 2: commit Puffin DV deleting positions {1, 3}
            var r2 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["analytics", "dv_table"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId),
                async (tbl, dataDir, ct) =>
                {
                    string dvPath = Path.Combine(dataDir, "dv2.puffin");
                    var bm = new Roaring64Bitmap();
                    bm.Add(1); bm.Add(3);
                    IReadOnlyList<IcebergDataFile> dvs;
                    await using (var s = File.Create(dvPath))
                        dvs = await IcebergDeletionVector.WritePuffinAsync(s, new Uri(dvPath).AbsoluteUri, [new(dataFilePath, bm)], 2, 2, ct);
                    return new IcebergStagedDeletes(dvs, new string('a', 64));
                });

            // Snap 3: commit merged DV replacing snap 2's DV with {1, 3, 5}
            var op3 = Guid.NewGuid();
            var r3 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["analytics", "dv_table"], op3, r1.TableUuid, r2.SnapshotId, [dataFilePath]),
                async (tbl, dataDir, ct) =>
                {
                    string dvPath = Path.Combine(dataDir, "dv3.puffin");
                    var bm = new Roaring64Bitmap();
                    bm.Add(1); bm.Add(3); bm.Add(5);
                    IReadOnlyList<IcebergDataFile> dvs;
                    await using (var s = File.Create(dvPath))
                        dvs = await IcebergDeletionVector.WritePuffinAsync(s, new Uri(dvPath).AbsoluteUri, [new(dataFilePath, bm)], 3, 3, ct);
                    return new IcebergStagedDeletes(dvs, new string('b', 64), [dataFilePath]);
                });
            Assert.Equal(3, r3.Deleted);
            Assert.False(r3.Replayed);

            var latest = await catalog.LoadTableAsync(["analytics", "dv_table"]);
            Assert.Equal("1", latest.Metadata.SelectSnapshot(r3.SnapshotId)!.Summary["total-delete-files"]);
            Assert.Equal("3", latest.Metadata.SelectSnapshot(r3.SnapshotId)!.Summary["total-position-deletes"]);

            static long[] ReadIds(IcebergTable table, long? snapshotId)
            {
                var rel = QueryEngine.BindIceberg(table, snapshotId: snapshotId);
                var result = new List<long>();
                foreach (var rb in rel.Read(CancellationToken.None))
                {
                    using (rb)
                    {
                        var col = (Int64Array)rb.Column("id");
                        for (int i = 0; i < rb.Length; i++) result.Add(col.GetValue(i)!.Value);
                    }
                }
                result.Sort();
                return result.ToArray();
            }

            Assert.Equal([0L, 1L, 2L, 3L, 4L, 5L], ReadIds(latest, r1.SnapshotId));
            Assert.Equal([0L, 2L, 4L, 5L], ReadIds(latest, r2.SnapshotId));
            Assert.Equal([0L, 2L, 4L], ReadIds(latest, r3.SnapshotId));
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V3CompactionPreservesRowLineageAndMorPredicateDeleteEmitsDvAndSortEvolution()
    {
        string dir = Directory.CreateTempSubdirectory("v3-lineage-mor-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");
            string schemaJson = """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"grp","required":true,"type":"string"}
            ]}
            """;
            var arrowSchema = new Schema([
                new Field("id", Int64Type.Default, false),
                new Field("grp", StringType.Default, false)
            ], null);

            RecordBatch MakeBatch(params (long Id, string Grp)[] rows)
            {
                var idB = new Int64Array.Builder();
                var grpB = new StringArray.Builder();
                foreach (var (id, grp) in rows) { idB.Append(id); grpB.Append(grp); }
                return new RecordBatch(arrowSchema, [idB.Build(), grpB.Build()], rows.Length);
            }

            // Snap 1 (seq 1): rows 10, 20 -> _row_id 0, 1
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "lineage"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch((10, "a"), (20, "b"))]), schema, dataDir, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            // Snap 2 (seq 2): rows 30, 40 -> _row_id 2, 3
            var r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "lineage"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, r1.TableUuid, r1.SnapshotId),
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch((30, "a"), (40, "c"))]), schema, dataDir, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });

            // Compact the 2 small files into 1 file and prove _row_id & _last_updated_sequence_number are preserved!
            var compactReq = new IcebergCompactionRequest(["ns", "lineage"], Guid.NewGuid(), r1.TableUuid, r2.SnapshotId, 0,
                new IcebergCompactionOptions { SmallFileBytes = 1 << 20 });
            var compacted = await IcebergCompaction.CompactAsync(catalog, compactReq);
            Assert.Equal(2, compacted.InputFiles);
            Assert.Equal(1, compacted.OutputFiles);

            var afterCompact = await catalog.LoadTableAsync(["ns", "lineage"]);
            Assert.Equal(8, afterCompact.Metadata.NextRowId);
            var lineageRows = new List<(long Id, long RowId, long Seq, string Part)>();
            foreach (var rb in QueryEngine.BindIceberg(afterCompact, columns: ["id", "_row_id", "_last_updated_sequence_number", "_partition"]).Read(CancellationToken.None))
            {
                using (rb)
                {
                    var ids = (Int64Array)rb.Column("id");
                    var rids = (Int64Array)rb.Column("_row_id");
                    var seqs = (Int64Array)rb.Column("_last_updated_sequence_number");
                    var parts = (StringArray)rb.Column("_partition");
                    for (int i = 0; i < rb.Length; i++)
                        lineageRows.Add((ids.GetValue(i)!.Value, rids.GetValue(i)!.Value, seqs.GetValue(i)!.Value, parts.GetString(i)));
                }
            }
            lineageRows.Sort((a, b) => a.Id.CompareTo(b.Id));
            Assert.Equal([(10L, 0L, 1L, "{}"), (20L, 1L, 1L, "{}"), (30L, 2L, 2L, "{}"), (40L, 3L, 2L, "{}")], lineageRows);

            // Merge-on-read predicate DELETE on V3: grp == 'a' emits Puffin DV without rewriting data file!
            var pred = JsonDocument.Parse("""{"op":"eq","left":{"col":"grp"},"right":{"lit":"a"}}""").RootElement;
            var morDel = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(["ns", "lineage"], Guid.NewGuid(), r1.TableUuid, compacted.SnapshotId),
                pred, new EngineOptions());
            Assert.Equal(2, morDel.Deleted);

            var afterMor = await catalog.LoadTableAsync(["ns", "lineage"]);
            var surviving = new List<(long Id, long RowId)>();
            foreach (var rb in QueryEngine.BindIceberg(afterMor, columns: ["id", "_row_id"]).Read(CancellationToken.None))
            {
                using (rb)
                {
                    var ids = (Int64Array)rb.Column("id");
                    var rids = (Int64Array)rb.Column("_row_id");
                    for (int i = 0; i < rb.Length; i++) surviving.Add((ids.GetValue(i)!.Value, rids.GetValue(i)!.Value));
                }
            }
            surviving.Sort((a, b) => a.Id.CompareTo(b.Id));
            Assert.Equal([(20L, 1L), (40L, 3L)], surviving);

            // Sort-order evolution (including v3 multi-arg sort field) + WAP cherry-pick!
            var sortReceipt = await catalog.EvolveSortOrderAsync(
                new IcebergSortOrderEvolutionRequest(["ns", "lineage"], Guid.NewGuid(), r1.TableUuid, morDel.SnapshotId, 0,
                    [new IcebergSortFieldSpec("id", "identity", "desc", "nulls-last")]));
            Assert.Equal(1, sortReceipt.Rows);
            var afterSort = await catalog.LoadTableAsync(["ns", "lineage"]);
            Assert.Equal(1, afterSort.Metadata.DefaultSortOrderId);
            Assert.Single(afterSort.Metadata.SortOrders.Single(o => o.OrderId == 1).Fields);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V3RowMutationsPreserveRowLineageThroughCowUpdateAndDelete()
    {
        string dir = Directory.CreateTempSubdirectory("v3-cow-lineage-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");
            string schemaJson = """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"grp","required":true,"type":"string"},
                {"id":3,"name":"amount","required":true,"type":"long"}
            ]}
            """;
            var arrowSchema = new Schema([
                new Field("id", Int64Type.Default, false),
                new Field("grp", StringType.Default, false),
                new Field("amount", Int64Type.Default, false)
            ], null);

            RecordBatch MakeBatch(params (long Id, string Grp, long Amount)[] rows)
            {
                var idB = new Int64Array.Builder();
                var grpB = new StringArray.Builder();
                var amtB = new Int64Array.Builder();
                foreach (var (id, grp, amt) in rows) { idB.Append(id); grpB.Append(grp); amtB.Append(amt); }
                return new RecordBatch(arrowSchema, [idB.Build(), grpB.Build(), amtB.Build()], rows.Length);
            }

            // Snap 1 (seq 1): id 1 (_row_id=0), id 2 (_row_id=1)
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch((1, "a", 10), (2, "b", 20))]), schema, dataDir, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });

            // Snap 2 (seq 2): id 3 (_row_id=2), id 4 (_row_id=3)
            var r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, r1.TableUuid, r1.SnapshotId),
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch((3, "a", 30), (4, "b", 40))]), schema, dataDir, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });

            // Snap 3 (seq 3): CoW UPDATE amount = amount + 100 WHERE grp = 'a'
            var updatePred = JsonDocument.Parse("""{"op":"eq","left":{"col":"grp"},"right":{"lit":"a"}}""").RootElement;
            var assignments = JsonDocument.Parse("""[{"name":"amount","expr":{"op":"add","left":{"col":"amount"},"right":{"lit":100}}}]""").RootElement;
            var r3 = await IcebergRowMutation.UpdateAsync(catalog,
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Overwrite, Guid.NewGuid(), "update",
                    r1.TableUuid, r2.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                updatePred, assignments, new EngineOptions(), 64L << 20);
            Assert.Equal(2, r3.Rows);

            static List<(long Id, long Amount, long RowId, long Seq)> ReadLineage(IcebergTable tbl)
            {
                var rows = new List<(long, long, long, long)>();
                foreach (var rb in QueryEngine.BindIceberg(tbl, columns: ["id", "amount", "_row_id", "_last_updated_sequence_number"]).Read(CancellationToken.None))
                {
                    using (rb)
                    {
                        var ids = (Int64Array)rb.Column("id");
                        var amts = (Int64Array)rb.Column("amount");
                        var rids = (Int64Array)rb.Column("_row_id");
                        var seqs = (Int64Array)rb.Column("_last_updated_sequence_number");
                        for (int i = 0; i < rb.Length; i++)
                            rows.Add((ids.GetValue(i)!.Value, amts.GetValue(i)!.Value, rids.GetValue(i)!.Value, seqs.GetValue(i)!.Value));
                    }
                }
                rows.Sort((a, b) => a.Item1.CompareTo(b.Item1));
                return rows;
            }

            var afterUpdate = await catalog.LoadTableAsync(["ns", "orders"]);
            Assert.Equal([
                (1L, 110L, 0L, 3L),
                (2L, 20L, 1L, 1L),
                (3L, 130L, 2L, 3L),
                (4L, 40L, 3L, 2L)
            ], ReadLineage(afterUpdate));

            // Snap 4 (seq 4): CoW DELETE WHERE id = 2
            var delPred = JsonDocument.Parse("""{"op":"eq","left":{"col":"id"},"right":{"lit":2}}""").RootElement;
            var r4 = await IcebergRowMutation.ApplyAsync(catalog,
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Overwrite, Guid.NewGuid(), "delete",
                    r1.TableUuid, r3.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                null, delPred, new EngineOptions(), 64L << 20);
            Assert.Equal(1, r4.Rows);

            var afterDelete = await catalog.LoadTableAsync(["ns", "orders"]);
            Assert.Equal([
                (1L, 110L, 0L, 3L),
                (3L, 130L, 2L, 3L),
                (4L, 40L, 3L, 2L)
            ], ReadLineage(afterDelete));

            // Snap 5 (seq 5): newly appended row gets a strictly higher monotonic _row_id while prior rows retain theirs
            var r5 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, r1.TableUuid, r4.SnapshotId),
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch((5, "c", 50))]), schema, dataDir, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            var finalRows = ReadLineage(await catalog.LoadTableAsync(["ns", "orders"]));
            Assert.Equal(4, finalRows.Count);
            Assert.Equal((1L, 110L, 0L, 3L), finalRows[0]);
            Assert.Equal((3L, 130L, 2L, 3L), finalRows[1]);
            Assert.Equal((4L, 40L, 3L, 2L), finalRows[2]);
            Assert.Equal(5L, finalRows[3].Id);
            Assert.Equal(50L, finalRows[3].Amount);
            Assert.True(finalRows[3].RowId >= 4L);
            Assert.Equal(5L, finalRows[3].Seq);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V2ToV3UpgradeMergesSingleAndMultiFileParquetPositionDeletesWithoutResurrection()
    {
        string dir = Directory.CreateTempSubdirectory("v2-to-v3-dv-merge-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");
            string schemaJson = """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"grp","required":true,"type":"string"}
            ]}
            """;
            var arrowSchema = new Schema([
                new Field("id", Int64Type.Default, false),
                new Field("grp", StringType.Default, false)
            ], null);
            RecordBatch Make(params (long Id, string Grp)[] rows)
            {
                var idB = new Int64Array.Builder();
                var gB = new StringArray.Builder();
                foreach (var (id, g) in rows) { idB.Append(id); gB.Append(g); }
                return new RecordBatch(arrowSchema, [idB.Build(), gB.Build()], rows.Length);
            }

            // V2 Snap 1: file1 has ids 1, 2, 3, 4
            string f1Path = "";
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "up"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson),
                (s, d, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make((1, "a"), (2, "b"), (3, "c"), (4, "d"))]), s, d, ct);
                    f1Path = res.Files[0].FilePath;
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            // V2 Snap 2: file2 has ids 10, 20, 30
            string f2Path = "";
            var r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "up"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, r1.TableUuid, r1.SnapshotId),
                (s, d, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make((10, "a"), (20, "b"), (30, "c"))]), s, d, ct);
                    f2Path = res.Files[0].FilePath;
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            // V2 Snap 3: single-file position delete on f1 pos 0 (id=1)
            var r3 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "up"], Guid.NewGuid(), r1.TableUuid, r2.SnapshotId),
                (_, d, ct) => Task.FromResult(IcebergDeleteWriter.WritePositionDeletes([(f1Path, 0)], d, cancellationToken: ct)));
            // V2 Snap 4: multi-file position delete on f1 pos 1 (id=2) AND f2 pos 0 (id=10)
            var r4 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "up"], Guid.NewGuid(), r1.TableUuid, r3.SnapshotId),
                (_, d, ct) => Task.FromResult(IcebergDeleteWriter.WritePositionDeletes([(f1Path, 1), (f2Path, 0)], d, cancellationToken: ct)));

            // Upgrade table V2 -> V3
            await catalog.UpgradeFormatVersionAsync(["ns", "up"], Guid.NewGuid(), 3, r1.TableUuid);

            // V3 MoR DELETE id == 3 (f1 pos 2): must merge f1's single-file (pos 0) + multi-file (pos 1) + new (pos 2),
            // replace single-file V2 pos delete, and keep multi-file V2 pos delete so f2 pos 0 (id=10) stays deleted!
            var pred = JsonDocument.Parse("""{"op":"eq","left":{"col":"id"},"right":{"lit":3}}""").RootElement;
            var r5 = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(["ns", "up"], Guid.NewGuid(), r1.TableUuid, r4.SnapshotId),
                pred, new EngineOptions());

            var table = await catalog.LoadTableAsync(["ns", "up"]);
            var ids = new List<long>();
            foreach (var rb in QueryEngine.BindIceberg(table, columns: ["id"]).Read(CancellationToken.None))
            {
                using (rb)
                {
                    var col = (Int64Array)rb.Column("id");
                    for (int i = 0; i < rb.Length; i++) ids.Add(col.GetValue(i)!.Value);
                }
            }
            ids.Sort();
            Assert.Equal([4L, 20L, 30L], ids);

            var liveDeletes = await IcebergMetadataTables.FilesAsync(table, null, null, IcebergManifestContent.Deletes);
            // 1 merged DV for f1 (record_count=3: {0,1,2}) + 1 unmerged multi-file V2 pos delete (record_count=2)
            Assert.Equal(2, liveDeletes.Count);
            var dv = Assert.Single(liveDeletes, d => d.FileFormat == "PUFFIN");
            Assert.Equal(3, dv.RecordCount);
            var multi = Assert.Single(liveDeletes, d => d.FileFormat == "PARQUET");
            Assert.Null(multi.ReferencedDataFile);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task MergeOnReadDeleteWorksOnPartitionedAndMultiSpecV2AndV3TablesAndReplaysCleanly()
    {
        string dir = Directory.CreateTempSubdirectory("mor-multispec-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");
            string schemaJson = """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"grp","required":true,"type":"string"}
            ]}
            """;
            var arrowSchema = new Schema([
                new Field("id", Int64Type.Default, false),
                new Field("grp", StringType.Default, false)
            ], null);
            RecordBatch Make(params (long Id, string Grp)[] rows)
            {
                var idB = new Int64Array.Builder();
                var gB = new StringArray.Builder();
                foreach (var (id, g) in rows) { idB.Append(id); gB.Append(g); }
                return new RecordBatch(arrowSchema, [idB.Build(), gB.Build()], rows.Length);
            }
            static long[] ScanIds(IcebergTable tbl)
            {
                var res = new List<long>();
                foreach (var rb in QueryEngine.BindIceberg(tbl, columns: ["id"]).Read(CancellationToken.None))
                {
                    using (rb)
                    {
                        var col = (Int64Array)rb.Column("id");
                        for (int i = 0; i < rb.Length; i++) res.Add(col.GetValue(i)!.Value);
                    }
                }
                res.Sort();
                return res.ToArray();
            }

            // V3 multi-spec: Spec 0 (unpartitioned) + Spec 1 (partitioned by grp)
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "ms_v3"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
                (s, d, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make((1, "a"), (2, "b"))]), s, d, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            await catalog.EvolvePartitionAsync(
                new IcebergPartitionEvolutionRequest(["ns", "ms_v3"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId, 0, 0,
                    [new IcebergPartitionChange("add", "grp_part", "grp", "identity")]));
            var r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "ms_v3"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, r1.TableUuid, r1.SnapshotId),
                (s, sp, d, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make((3, "a"), (4, "b"), (5, "a"))]), s, sp, d, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });

            // MoR DELETE grp == 'a' spans Spec 0 (id=1) AND Spec 1 partition grp='a' (ids=3,5)!
            var predA = JsonDocument.Parse("""{"op":"eq","left":{"col":"grp"},"right":{"lit":"a"}}""").RootElement;
            var opA = Guid.NewGuid();
            var delA = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(["ns", "ms_v3"], opA, r1.TableUuid, r2.SnapshotId),
                predA, new EngineOptions());
            Assert.False(delA.Replayed);
            Assert.Equal(3, delA.Deleted);

            // HIGH-6: Replay with same OperationId and reordered predicate JSON keys must succeed cleanly!
            var predAReordered = JsonDocument.Parse("""{"right":{"lit":"a"},"op":"eq","left":{"col":"grp"}}""").RootElement;
            var delAReplay = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(["ns", "ms_v3"], opA, r1.TableUuid, r2.SnapshotId),
                predAReordered, new EngineOptions());
            Assert.True(delAReplay.Replayed);
            Assert.Equal(delA.SnapshotId, delAReplay.SnapshotId);

            // Different predicate with same OperationId must conflict!
            var predB = JsonDocument.Parse("""{"op":"eq","left":{"col":"grp"},"right":{"lit":"b"}}""").RootElement;
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                    new IcebergDeleteCommitRequest(["ns", "ms_v3"], opA, r1.TableUuid, r2.SnapshotId),
                    predB, new EngineOptions()));

            var tblV3 = await catalog.LoadTableAsync(["ns", "ms_v3"]);
            Assert.Equal([2L, 4L], ScanIds(tblV3));

            // Verify Puffin footer blob snapshot-id matches the actual committed snapshot ID!
            var dvFiles = await IcebergMetadataTables.FilesAsync(tblV3, null, null, IcebergManifestContent.Deletes);
            Assert.Equal(2, dvFiles.Count); // one in Spec 0, one in Spec 1
            Assert.Equal([0, 1], dvFiles.Select(f => f.SpecId).OrderBy(x => x).ToArray());
            await using (var ps = await tblV3.Files.OpenReadAsync(dvFiles[0].FilePath))
            {
                var footer = await PuffinFile.ReadFooterAsync(ps);
                Assert.All(footer.Blobs, b => Assert.Equal(delA.SnapshotId!.Value, b.SnapshotId));
            }

            // Second MoR DELETE on V3 multi-spec replacing Spec 0 DV (id=2): rewrites Spec 0 delete manifest!
            var predId2 = JsonDocument.Parse("""{"op":"eq","left":{"col":"id"},"right":{"lit":2}}""").RootElement;
            var del2 = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(["ns", "ms_v3"], Guid.NewGuid(), r1.TableUuid, delA.SnapshotId),
                predId2, new EngineOptions());
            var tblV3After2 = await catalog.LoadTableAsync(["ns", "ms_v3"]);
            Assert.Equal([4L], ScanIds(tblV3After2));

            // V2 multi-spec + partitioned MoR DELETE (groups position deletes by (SpecId, Partition)) + direct CommitDeletesAsync replay
            var v2r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "ms_v2"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson),
                (s, d, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make((1, "a"), (2, "b"))]), s, d, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            await catalog.EvolvePartitionAsync(
                new IcebergPartitionEvolutionRequest(["ns", "ms_v2"], Guid.NewGuid(), v2r1.TableUuid, v2r1.SnapshotId, 0, 0,
                    [new IcebergPartitionChange("add", "grp_part", "grp", "identity")]));
            var v2r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "ms_v2"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, v2r1.TableUuid, v2r1.SnapshotId),
                (s, sp, d, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make((3, "a"), (4, "b"), (5, "c"))]), s, sp, d, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            // Delete id != 5 -> touches Spec 0 (ids 1,2) AND Spec 1 grp='a' (id 3) AND Spec 1 grp='b' (id 4)!
            var predNot5 = JsonDocument.Parse("""{"op":"ne","left":{"col":"id"},"right":{"lit":5}}""").RootElement;
            var v2Del = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(["ns", "ms_v2"], Guid.NewGuid(), v2r1.TableUuid, v2r2.SnapshotId),
                predNot5, new EngineOptions());
            var tblV2 = await catalog.LoadTableAsync(["ns", "ms_v2"]);
            Assert.Equal([5L], ScanIds(tblV2));
            var v2DelFiles = await IcebergMetadataTables.FilesAsync(tblV2, null, null, IcebergManifestContent.Deletes);
            Assert.Equal(3, v2DelFiles.Count); // 1 for Spec 0, 1 for Spec 1 grp='a', 1 for Spec 1 grp='b'

            // Direct CommitDeletesAsync (IntentFingerprint == null) replay after snapshot advance!
            var eqSchema = new Schema([new Field("id", Int64Type.Default, false)], null);
            RecordBatch MakeEq(long v) { var b = new Int64Array.Builder(); b.Append(v); return new RecordBatch(eqSchema, [b.Build()], 1); }
            var partC = new Dictionary<int, object?> { [1000] = "c" }.AsReadOnly();
            var partNames = new Dictionary<int, string> { [1000] = "grp_part" }.AsReadOnly();
            var eqOp = Guid.NewGuid();
            var eq1 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "ms_v2"], eqOp, v2r1.TableUuid, v2Del.SnapshotId),
                (t, d, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                    new Relation(eqSchema, _ => [MakeEq(5)]), t.Metadata.CurrentSchema, [1], d, partC, partNames, ct)));
            var eqReplay = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "ms_v2"], eqOp, v2r1.TableUuid, v2Del.SnapshotId),
                (t, d, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                    new Relation(eqSchema, _ => [MakeEq(5)]), t.Metadata.CurrentSchema, [1], d, partC, partNames, ct)));
            Assert.True(eqReplay.Replayed);
            Assert.Equal(eq1.SnapshotId, eqReplay.SnapshotId);
            await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "ms_v2"], eqOp, v2r1.TableUuid, v2Del.SnapshotId),
                (t, d, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                    new Relation(eqSchema, _ => [MakeEq(99)]), t.Metadata.CurrentSchema, [1], d, partC, partNames, ct))));
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V2ToV3UpgradeCompactionAndAppendProduceZeroDuplicateRowIdsAndHandleV3SourceSchemas()
    {
        string dir = Directory.CreateTempSubdirectory("v2-v3-compact-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");
            string v2SchemaJson = """
            {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}
            """;
            var arrowSchema = new Schema([new Field("id", Int64Type.Default, false)], null);
            RecordBatch Make(params long[] ids)
            {
                var b = new Int64Array.Builder();
                foreach (long id in ids) b.Append(id);
                return new RecordBatch(arrowSchema, [b.Build()], ids.Length);
            }

            // Two V2 appends (4 rows total without physical _row_id)
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "c"], IcebergWriteMode.Create, Guid.NewGuid(), v2SchemaJson),
                (s, d, ct) => { var r = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make(1, 2)]), s, d, ct); return new(r.Files, r.InputSha256); });
            var r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "c"], IcebergWriteMode.Append, Guid.NewGuid(), v2SchemaJson, r1.TableUuid, r1.SnapshotId),
                (s, d, ct) => { var r = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make(3, 4)]), s, d, ct); return new(r.Files, r.InputSha256); });

            // Upgrade V2 -> V3, compact the 2 V2 files, then append 2 new V3 rows.
            await catalog.UpgradeFormatVersionAsync(["ns", "c"], Guid.NewGuid(), 3, r1.TableUuid);
            var compacted = await IcebergCompaction.CompactAsync(catalog,
                new IcebergCompactionRequest(["ns", "c"], Guid.NewGuid(), r1.TableUuid, r2.SnapshotId, 0,
                    new IcebergCompactionOptions { SmallFileBytes = 1 << 20 }));
            var r4 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "c"], IcebergWriteMode.Append, Guid.NewGuid(), v2SchemaJson, r1.TableUuid, compacted.SnapshotId),
                (s, d, ct) => { var r = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make(5, 6)]), s, d, ct); return new(r.Files, r.InputSha256); });

            var tbl = await catalog.LoadTableAsync(["ns", "c"]);
            Assert.Equal(6, tbl.Metadata.NextRowId);
            var seenRowIds = new List<long>();
            foreach (var rb in QueryEngine.BindIceberg(tbl, columns: ["id", "_row_id"]).Read(CancellationToken.None))
            {
                using (rb)
                {
                    var rids = (Int64Array)rb.Column("_row_id");
                    for (int i = 0; i < rb.Length; i++) seenRowIds.Add(rids.GetValue(i)!.Value);
                }
            }
            Assert.Equal(6, seenRowIds.Count);
            Assert.Equal(6, seenRowIds.Distinct().Count()); // Zero duplicate _row_id!

            // CRITICAL-9: ReadSourceSchemaAsync handles V3 schema (timestamp_ns + initial-default) during CoW DELETE & compaction!
            string v3Schema = """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"ts_ns","required":false,"type":"timestamp_ns"},
                {"id":3,"name":"tier","required":true,"type":"string","initial-default":"gold","write-default":"gold"}
            ]}
            """;
            var v3Arrow = new Schema([
                new Field("id", Int64Type.Default, false),
                new Field("ts_ns", new TimestampType(TimeUnit.Nanosecond, (string?)null), true),
                new Field("tier", StringType.Default, false)
            ], null);
            RecordBatch MakeV3(long id, long ts)
            {
                var idB = new Int64Array.Builder(); idB.Append(id);
                var tsArr = ArrowValues.Build(new TimestampType(TimeUnit.Nanosecond, (string?)null), [ts]);
                var tB = new StringArray.Builder(); tB.Append("gold");
                return new RecordBatch(v3Arrow, [idB.Build(), tsArr, tB.Build()], 1);
            }
            var v3r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "v3src"], IcebergWriteMode.Create, Guid.NewGuid(), v3Schema) { FormatVersion = 3 },
                (s, d, ct) => { var r = IcebergDataWriter.WriteWithDigest(new Relation(v3Arrow, _ => [MakeV3(1, 1000L)]), s, d, ct); return new(r.Files, r.InputSha256); });
            var v3r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "v3src"], IcebergWriteMode.Append, Guid.NewGuid(), v3Schema, v3r1.TableUuid, v3r1.SnapshotId),
                (s, d, ct) => { var r = IcebergDataWriter.WriteWithDigest(new Relation(v3Arrow, _ => [MakeV3(2, 2000L)]), s, d, ct); return new(r.Files, r.InputSha256); });
            var v3Compact = await IcebergCompaction.CompactAsync(catalog,
                new IcebergCompactionRequest(["ns", "v3src"], Guid.NewGuid(), v3r1.TableUuid, v3r2.SnapshotId, 0,
                    new IcebergCompactionOptions { SmallFileBytes = 1 << 20 }));
            var delPred = JsonDocument.Parse("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""").RootElement;
            var v3Del = await IcebergRowMutation.ApplyAsync(catalog,
                new IcebergWriteRequest(["ns", "v3src"], IcebergWriteMode.Overwrite, Guid.NewGuid(), "delete",
                    v3r1.TableUuid, v3Compact.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                null, delPred, new EngineOptions(), 64L << 20);
            Assert.Equal(1, v3Del.Rows);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task V3OverwriteWhereSqlMergeEqualityDeletesAndDeferredLastUpdatedSequenceNumber()
    {
        string dir = Directory.CreateTempSubdirectory("v3-mutations-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");
            string schemaJson = """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"ts_ns","required":false,"type":"timestamp_ns"},
                {"id":3,"name":"val","required":true,"type":"long"}
            ]}
            """;
            var arrowSchema = new Schema([
                new Field("id", Int64Type.Default, false),
                new Field("ts_ns", new TimestampType(TimeUnit.Nanosecond, (string?)null), true),
                new Field("val", Int64Type.Default, false)
            ], null);
            RecordBatch Make(params (long Id, long? Ts, long Val)[] rows)
            {
                var idB = new Int64Array.Builder();
                var tsVals = new List<object?>();
                var vB = new Int64Array.Builder();
                foreach (var (id, ts, v) in rows) { idB.Append(id); tsVals.Add(ts); vB.Append(v); }
                return new RecordBatch(arrowSchema, [
                    idB.Build(),
                    ArrowValues.Build(new TimestampType(TimeUnit.Nanosecond, (string?)null), tsVals),
                    vB.Build()
                ], rows.Length);
            }
            static List<(long Id, long Val, long RowId, long Seq)> ReadLineage(IcebergTable tbl)
            {
                var res = new List<(long, long, long, long)>();
                foreach (var rb in QueryEngine.BindIceberg(tbl, columns: ["id", "val", "_row_id", "_last_updated_sequence_number"]).Read(CancellationToken.None))
                {
                    using (rb)
                    {
                        var ids = (Int64Array)rb.Column("id");
                        var vals = (Int64Array)rb.Column("val");
                        var rids = (Int64Array)rb.Column("_row_id");
                        var seqs = (Int64Array)rb.Column("_last_updated_sequence_number");
                        for (int i = 0; i < rb.Length; i++)
                            res.Add((ids.GetValue(i)!.Value, vals.GetValue(i)!.Value, rids.GetValue(i)!.Value, seqs.GetValue(i)!.Value));
                    }
                }
                res.Sort((a, b) => a.Item1.CompareTo(b.Item1));
                return res;
            }

            // Snap 1 (seq 1): id=1 (_row_id=0), id=2 (_row_id=1)
            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "m"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
                (s, d, ct) => { var r = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Make((1, 100L, 10), (2, 200L, 20))]), s, d, ct); return new(r.Files, r.InputSha256); });

            // Snap 2 (seq 2): OverwriteWhere id == 1 with (1, 150, 15) -> id=2 retains _row_id=1, seq=1; new id=1 gets fresh _row_id >= 2, seq=2!
            var owPred = JsonDocument.Parse("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""").RootElement;
            var r2 = await IcebergRowMutation.ApplyAsync(catalog,
                new IcebergWriteRequest(["ns", "m"], IcebergWriteMode.Overwrite, Guid.NewGuid(), "ow",
                    r1.TableUuid, r1.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                new Relation(arrowSchema, _ => [Make((1, 150L, 15))]),
                owPred, new EngineOptions(), 64L << 20);
            var afterOw = ReadLineage(await catalog.LoadTableAsync(["ns", "m"]));
            Assert.Equal(2, afterOw.Count);
            Assert.Equal((2L, 20L, 1L, 1L), afterOw[1]);
            Assert.Equal(1L, afterOw[0].Id);
            Assert.Equal(15L, afterOw[0].Val);
            Assert.True(afterOw[0].RowId >= 2L);
            Assert.Equal(2L, afterOw[0].Seq);
            long id1RowId = afterOw[0].RowId;

            // Snap 3 (seq 3): CoW UPDATE val = 99 WHERE id == 1 -> physically writes NULL for _last_updated_sequence_number on updated row!
            var updPred = JsonDocument.Parse("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""").RootElement;
            var updAssign = JsonDocument.Parse("""[{"name":"val","expr":{"lit":99}}]""").RootElement;
            var r3 = await IcebergRowMutation.UpdateAsync(catalog,
                new IcebergWriteRequest(["ns", "m"], IcebergWriteMode.Overwrite, Guid.NewGuid(), "upd",
                    r1.TableUuid, r2.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                updPred, updAssign, new EngineOptions(), 64L << 20);

            var tblAfterUpd = await catalog.LoadTableAsync(["ns", "m"]);
            var afterUpd = ReadLineage(tblAfterUpd);
            Assert.Equal([(1L, 99L, id1RowId, 3L), (2L, 20L, 1L, 1L)], afterUpd);
            // Verify physical Parquet file has NULL in _last_updated_sequence_number for updated row!
            var liveFiles = await IcebergMetadataTables.FilesAsync(tblAfterUpd, contentFilter: IcebergFileContent.Data);
            bool sawNullSeqForId1 = false;
            foreach (var f in liveFiles)
            {
                string localPath = new Uri(f.FilePath).LocalPath;
                using var pqReader = new ParquetSharp.Arrow.FileReader(localPath);
                using var rbReader = pqReader.GetRecordBatchReader();
                while (await rbReader.ReadNextRecordBatchAsync() is { } rb)
                {
                    using (rb)
                    {
                        var ids = (Int64Array)rb.Column("id");
                        var seqs = (Int64Array)rb.Column("_last_updated_sequence_number");
                        for (int i = 0; i < rb.Length; i++)
                            if (ids.GetValue(i) == 1L && seqs.IsNull(i)) sawNullSeqForId1 = true;
                    }
                }
            }
            Assert.True(sawNullSeqForId1);

            // Snap 4 (seq 4): SQL MERGE over V3 timestamp_ns schema (updates id=2, inserts id=3) -> deferred NULL seq!
            var mergeClause = JsonDocument.Parse("""
            {
              "version": 1,
              "targetAlias": "t",
              "sourceAlias": "s",
              "targetKey": "id",
              "sourceKey": "id",
              "clauses": [
                {"matched": true, "condition": null, "action": "update", "assignments": [
                  {"name": "val", "expr": {"col": "val", "qualifier": "s"}},
                  {"name": "ts_ns", "expr": {"col": "ts_ns", "qualifier": "s"}}
                ]},
                {"matched": false, "condition": null, "action": "insert", "star": true}
              ]
            }
            """).RootElement;
            var mergeSrc = new Relation(arrowSchema, _ => [Make((2, 250L, 200), (3, 300L, 300))]);
            var r4 = await IcebergRowMutation.SqlMergeAsync(catalog,
                new IcebergWriteRequest(["ns", "m"], IcebergWriteMode.Overwrite, Guid.NewGuid(), "merge",
                    r1.TableUuid, r3.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                mergeSrc, mergeClause, new EngineOptions(), 64L << 20);
            var afterMerge = ReadLineage(await catalog.LoadTableAsync(["ns", "m"]));
            Assert.Equal(3, afterMerge.Count);
            Assert.Equal((1L, 99L, id1RowId, 3L), afterMerge[0]);
            Assert.Equal((2L, 200L, 1L, 4L), afterMerge[1]);
            Assert.Equal(3L, afterMerge[2].Id);
            Assert.Equal(300L, afterMerge[2].Val);
            Assert.Equal(4L, afterMerge[2].Seq);
            Assert.Equal(3, afterMerge.Select(r => r.RowId).Distinct().Count());

            // Equality deletes on V3 timestamp_ns succeed; nested child field ID throws NotSupportedException.
            var eqSchema = new Schema([new Field("ts_ns", new TimestampType(TimeUnit.Nanosecond, (string?)null), true)], null);
            var eqTs = ArrowValues.Build(new TimestampType(TimeUnit.Nanosecond, (string?)null), [250L]);
            var eqBatch = new RecordBatch(eqSchema, [eqTs], 1);
            var tblNow = await catalog.LoadTableAsync(["ns", "m"]);
            var eqStaged = IcebergDeleteWriter.WriteEqualityDeletes(
                new Relation(eqSchema, _ => [eqBatch]), tblNow.Metadata.CurrentSchema, [2], Path.Combine(dir, "eq-tmp"));
            Assert.Single(eqStaged.DeleteFiles);

            var nestedMeta = IcebergSnapshotCommit.InitialMetadata("file:///nested", """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"s","required":false,"type":{"type":"struct","fields":[{"id":3,"name":"inner","required":false,"type":"long"}]}}
            ]}
            """, formatVersion: 3);
            Assert.Throws<NotSupportedException>(() => IcebergDeleteWriter.WriteEqualityDeletes(
                new Relation(eqSchema, _ => [eqBatch]), nestedMeta.CurrentSchema, [3], Path.Combine(dir, "eq-bad")));
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task NestedV3InitialDefaultsAndWriteDefaultsRoundTripThroughParquet()
    {
        string dir = Directory.CreateTempSubdirectory("v3-nested-defaults-").FullName;
        try
        {
            string dataDir = Path.Combine(dir, "data");
            string metaDir = Path.Combine(dir, "metadata");
            Directory.CreateDirectory(dataDir);
            Directory.CreateDirectory(metaDir);
            var local = new IcebergLocalFileIO(dir);

            // Schema 0 writes id + a partial struct (only 'a') and a list of structs (only 'x') + omits whole struct 'meta' with write-default!
            string schema0Json = """
            {
              "type": "struct", "schema-id": 0,
              "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "s", "required": false, "type": {
                  "type": "struct", "fields": [
                    {"id": 3, "name": "a", "required": true, "type": "int"},
                    {"id": 4, "name": "b", "required": true, "type": "string", "write-default": "w-child"}
                  ]
                }},
                {"id": 5, "name": "meta", "required": true, "type": {
                  "type": "struct", "fields": [
                    {"id": 6, "name": "tag", "required": true, "type": "string"}
                  ]
                }, "write-default": {"6": "w-struct"}},
                {"id": 7, "name": "items", "required": false, "type": {
                  "type": "list", "element-id": 8, "element-required": true, "element": {
                    "type": "struct", "fields": [
                      {"id": 9, "name": "x", "required": true, "type": "int"}
                    ]
                  }
                }}
              ]
            }
            """;
            var m0 = IcebergSnapshotCommit.InitialMetadata(new Uri(dir).AbsoluteUri.TrimEnd('/'), schema0Json, formatVersion: 3);

            // Input omits s.b AND omits top-level required struct 'meta'!
            var inputStructType = new StructType([new Field("a", Int32Type.Default, false)]);
            var inputItemStructType = new StructType([new Field("x", Int32Type.Default, false)]);
            var inputSchema = new Schema([
                new Field("id", Int64Type.Default, false),
                new Field("s", inputStructType, true),
                new Field("items", new ListType(new Field("element", inputItemStructType, false)), true)
            ], null);
            var batch = new RecordBatch(inputSchema, [
                ArrowValues.Build(Int64Type.Default, [1L, 2L]),
                ArrowValues.Build(inputStructType, [new object?[] { 10 }, null]),
                ArrowValues.Build(new ListType(new Field("element", inputItemStructType, false)),
                    [new object?[] { new object?[] { 100 } }, new object?[] { new object?[] { 200 } }])
            ], 2);
            var written = IcebergDataWriter.Write(new Relation(inputSchema, _ => [batch]), m0.CurrentSchema, dataDir, CancellationToken.None);
            var df = Assert.Single(written);

            // Evolve to schema 1 adding:
            // - missing struct column 'added_s' with initial-default
            // - missing list column 'added_list' with initial-default
            // - missing map column 'added_map' with initial-default
            // - missing required child 'y' inside items.element struct with initial-default!
            var root = JsonNode.Parse(m0.RawJson.GetRawText())!.AsObject();
            root["last-column-id"] = 20;
            root["current-schema-id"] = 1;
            root["last-sequence-number"] = 1;
            root["next-row-id"] = 2;
            root["schemas"]!.AsArray().Add(JsonNode.Parse("""
            {
              "type": "struct", "schema-id": 1,
              "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "s", "required": false, "type": {
                  "type": "struct", "fields": [
                    {"id": 3, "name": "a", "required": true, "type": "int"},
                    {"id": 4, "name": "b", "required": true, "type": "string", "write-default": "w-child"}
                  ]
                }},
                {"id": 5, "name": "meta", "required": true, "type": {
                  "type": "struct", "fields": [
                    {"id": 6, "name": "tag", "required": true, "type": "string"}
                  ]
                }, "write-default": {"6": "w-struct"}},
                {"id": 7, "name": "items", "required": false, "type": {
                  "type": "list", "element-id": 8, "element-required": true, "element": {
                    "type": "struct", "fields": [
                      {"id": 9, "name": "x", "required": true, "type": "int"},
                      {"id": 10, "name": "y", "required": true, "type": "string", "initial-default": "list-elem-def"}
                    ]
                  }
                }},
                {"id": 11, "name": "added_s", "required": true, "type": {
                  "type": "struct", "fields": [
                    {"id": 12, "name": "k", "required": true, "type": "int"}
                  ]
                }, "initial-default": {"12": 77}},
                {"id": 13, "name": "added_list", "required": true, "type": {
                  "type": "list", "element-id": 14, "element-required": true, "element": "string"
                }, "initial-default": ["p", "q"]},
                {"id": 15, "name": "added_map", "required": true, "type": {
                  "type": "map", "key-id": 16, "key": "string", "value-id": 17, "value-required": true, "value": "int"
                }, "initial-default": {"keys": ["k1"], "values": [9]}}
              ]
            }
            """));

            var mw = new IcebergManifestWriter();
            string dmPath = Path.Combine(metaDir, "m.avro");
            IcebergManifest dm;
            await using (var ms = File.Create(dmPath))
                dm = await mw.WriteManifestAsync(ms, new Uri(dmPath).AbsoluteUri, m0.CurrentSchema, m0.PartitionSpecs[0],
                    IcebergManifestContent.Data, 1, 1, [new(IcebergEntryStatus.Added, 1, null, null, df)], formatVersion: 3, firstRowId: 0);
            string mlPath = Path.Combine(metaDir, "l.avro");
            await using (var ls = File.Create(mlPath))
                await mw.WriteManifestListAsync(ls, 1, null, 1, [dm], formatVersion: 3);
            root["snapshots"] = new JsonArray(new JsonObject
            {
                ["snapshot-id"] = 1, ["sequence-number"] = 1, ["timestamp-ms"] = 1734480000000,
                ["manifest-list"] = new Uri(mlPath).AbsoluteUri, ["schema-id"] = 1,
                ["first-row-id"] = 0, ["added-rows"] = 2, ["summary"] = new JsonObject { ["operation"] = "append" }
            });
            root["current-snapshot-id"] = 1;
            string metaPath = Path.Combine(metaDir, "v1.metadata.json");
            await File.WriteAllBytesAsync(metaPath, JsonSerializer.SerializeToUtf8Bytes(root));

            var table = await IcebergTable.LoadAsync(local, new Uri(metaPath).AbsoluteUri);
            int total = 0;
            foreach (var rb in QueryEngine.BindIceberg(table).Read(CancellationToken.None))
            {
                using (rb)
                {
                    var sCol = (StructArray)rb.Column("s");
                    var metaCol = (StructArray)rb.Column("meta");
                    var itemsCol = (ListArray)rb.Column("items");
                    var addedS = (StructArray)rb.Column("added_s");
                    var addedList = (ListArray)rb.Column("added_list");
                    var addedMap = (MapArray)rb.Column("added_map");

                    Assert.Equal("w-child", ((StringArray)sCol.Fields[1]).GetString(0));
                    Assert.True(sCol.IsNull(1));
                    Assert.Equal("w-struct", ((StringArray)metaCol.Fields[0]).GetString(0));
                    Assert.Equal("w-struct", ((StringArray)metaCol.Fields[0]).GetString(1));
                    var itemStruct = (StructArray)itemsCol.Values;
                    Assert.Equal("list-elem-def", ((StringArray)itemStruct.Fields[1]).GetString(0));
                    Assert.Equal("list-elem-def", ((StringArray)itemStruct.Fields[1]).GetString(1));
                    Assert.Equal(77, ((Int32Array)addedS.Fields[0]).GetValue(0));
                    Assert.Equal("p", ((StringArray)addedList.Values).GetString(0));
                    Assert.Equal("q", ((StringArray)addedList.Values).GetString(1));
                    Assert.Equal("k1", ((StringArray)addedMap.Keys).GetString(0));
                    Assert.Equal(9, ((Int32Array)addedMap.Values).GetValue(0));
                    total += rb.Length;
                }
            }
            Assert.Equal(2, total);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task AvroScanReadsPhysicalLineageMapsPrunedStructsAndEnforcesRequiredAndSize()
    {
        string dir = Directory.CreateTempSubdirectory("avro-scan-v3-").FullName;
        try
        {
            string dataDir = Path.Combine(dir, "data");
            string metaDir = Path.Combine(dir, "metadata");
            Directory.CreateDirectory(dataDir);
            Directory.CreateDirectory(metaDir);
            var local = new IcebergLocalFileIO(dir);

            string avroPath = Path.Combine(dataDir, "rows.avro");
            string avroSchemaJson = """
            {
              "type": "record", "name": "r",
              "fields": [
                {"name": "id", "type": "long", "field-id": 1},
                {"name": "tags", "type": {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k10_v11", "fields": [
                  {"name": "key", "type": "string", "field-id": 10},
                  {"name": "value", "type": "int", "field-id": 11}
                ]}}, "field-id": 2},
                {"name": "info", "type": {"type": "record", "name": "s", "fields": [
                  {"name": "a", "type": "int", "field-id": 4}
                ]}, "field-id": 3},
                {"name": "_row_id", "type": ["null", "long"], "field-id": 2147483540},
                {"name": "_last_updated_sequence_number", "type": ["null", "long"], "field-id": 2147483539}
              ]
            }
            """;
            var avroSchemaNode = JsonNode.Parse(avroSchemaJson)!.AsObject();
            var avroSchema = AvroSchema.Parse(System.Text.Encoding.UTF8.GetBytes(avroSchemaJson), 64);
            var mapItemSchema = avroSchema.Fields[1].Schema.Items!;
            var infoSchema = avroSchema.Fields[2].Schema;
            AvroRecord[] records =
            [
                new AvroRecord(avroSchema, [1L, new List<object?> { new AvroRecord(mapItemSchema, ["k", 7]) }, new AvroRecord(infoSchema, [10]), 500L, 2L]),
                new AvroRecord(avroSchema, [2L, new List<object?> { new AvroRecord(mapItemSchema, ["m", 8]) }, new AvroRecord(infoSchema, [20]), null, null])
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
                RecordCount = 2,
                FileSizeInBytes = new FileInfo(avroPath).Length
            };

            string tableSchemaJson = """
            {
              "type": "struct", "schema-id": 0,
              "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "tags", "required": true, "type": {"type": "map", "key-id": 10, "key": "string", "value-id": 11, "value-required": true, "value": "int"}},
                {"id": 3, "name": "info", "required": true, "type": {"type": "struct", "fields": [
                  {"id": 4, "name": "a", "required": true, "type": "int"},
                  {"id": 5, "name": "b", "required": true, "type": "string", "initial-default": "def-b"}
                ]}}
              ]
            }
            """;
            var initMeta = IcebergSnapshotCommit.InitialMetadata(new Uri(dir).AbsoluteUri.TrimEnd('/'), tableSchemaJson, formatVersion: 3);
            var mw = new IcebergManifestWriter();
            string dmPath = Path.Combine(metaDir, "m.avro");
            IcebergManifest dm;
            await using (var ms = File.Create(dmPath))
                dm = await mw.WriteManifestAsync(ms, new Uri(dmPath).AbsoluteUri, initMeta.CurrentSchema, initMeta.PartitionSpecs[0],
                    IcebergManifestContent.Data, 1, 5, [new(IcebergEntryStatus.Added, 1, null, null, dataFile)], formatVersion: 3, firstRowId: 1000);
            string mlPath = Path.Combine(metaDir, "l.avro");
            await using (var ls = File.Create(mlPath))
                await mw.WriteManifestListAsync(ls, 1, null, 5, [dm], formatVersion: 3);
            var root = JsonNode.Parse(initMeta.RawJson.GetRawText())!.AsObject();
            root["last-sequence-number"] = 5;
            root["next-row-id"] = 1002;
            root["snapshots"] = new JsonArray(new JsonObject
            {
                ["snapshot-id"] = 1, ["sequence-number"] = 5, ["timestamp-ms"] = 1734480000000,
                ["manifest-list"] = new Uri(mlPath).AbsoluteUri, ["schema-id"] = 0,
                ["first-row-id"] = 1000, ["added-rows"] = 2, ["summary"] = new JsonObject { ["operation"] = "append" }
            });
            root["current-snapshot-id"] = 1;
            string metaPath = Path.Combine(metaDir, "v1.metadata.json");
            await File.WriteAllBytesAsync(metaPath, JsonSerializer.SerializeToUtf8Bytes(root));

            var table = await IcebergTable.LoadAsync(local, new Uri(metaPath).AbsoluteUri);
            var rel = QueryEngine.BindIceberg(table, columns: ["id", "tags", "info", "_row_id", "_last_updated_sequence_number"]);
            int rowCount = 0;
            foreach (var rb in rel.Read(CancellationToken.None))
            {
                using (rb)
                {
                    var rids = (Int64Array)rb.Column("_row_id");
                    var seqs = (Int64Array)rb.Column("_last_updated_sequence_number");
                    var info = (StructArray)rb.Column("info");
                    var tags = (MapArray)rb.Column("tags");
                    // Row 0 uses physical lineage (500, 2); Row 1 inherits (1000 + 1 = 1001, seq = 5)!
                    Assert.Equal(500L, rids.GetValue(0));
                    Assert.Equal(2L, seqs.GetValue(0));
                    Assert.Equal(1001L, rids.GetValue(1));
                    Assert.Equal(5L, seqs.GetValue(1));
                    // Struct child 'b' gets initial-default "def-b"
                    Assert.Equal("def-b", ((StringArray)info.Fields[1]).GetString(0));
                    Assert.Equal("def-b", ((StringArray)info.Fields[1]).GetString(1));
                    // Map decoded cleanly
                    Assert.Equal("k", ((StringArray)tags.Keys).GetString(0));
                    Assert.Equal(7, ((Int32Array)tags.Values).GetValue(0));
                    Assert.Equal("m", ((StringArray)tags.Keys).GetString(1));
                    Assert.Equal(8, ((Int32Array)tags.Values).GetValue(1));
                    rowCount += rb.Length;
                }
            }
            Assert.Equal(2, rowCount);

            // Pruned struct projection (only info.b) resolves by field name rather than raw index!
            var prunedTarget = new IcebergParquetFile(new IcebergFileIdentity(avroPath, dataFile.FileSizeInBytes, 2),
                new Dictionary<string, IcebergParquetFile.Column>(StringComparer.Ordinal));
            var prunedSchema = new Schema([
                new Field("info", new StructType([new Field("b", StringType.Default, false)]), false)
            ], null);
            var prunedRel = IcebergAvroScan.Bind(avroPath, dataFile, [initMeta.CurrentSchema.FindField(3)!], prunedSchema, prunedTarget, 1024);
            foreach (var rb in prunedRel.Read(CancellationToken.None))
            {
                using (rb)
                {
                    var info = (StructArray)rb.Column("info");
                    Assert.Single(info.Fields);
                    Assert.Equal("def-b", ((StringArray)info.Fields[0]).GetString(0));
                    Assert.Equal("def-b", ((StringArray)info.Fields[0]).GetString(1));
                }
            }

            // Null in required top-level Avro field is rejected with InvalidDataException.
            string badAvroPath = Path.Combine(dataDir, "bad.avro");
            string badSchemaJson = """{"type":"record","name":"r","fields":[{"name":"id","type":["null","long"],"field-id":1}]}""";
            var badSchema = AvroSchema.Parse(System.Text.Encoding.UTF8.GetBytes(badSchemaJson), 64);
            async IAsyncEnumerable<AvroRecord> BadRecords() { await Task.Yield(); yield return new AvroRecord(badSchema, [null]); }
            await using (var fs = File.Create(badAvroPath))
                await AvroObjectContainerWriter.WriteAsync(fs, JsonNode.Parse(badSchemaJson)!.AsObject(),
                    new Dictionary<string, string>(StringComparer.Ordinal), BadRecords(),
                    new IcebergManifestWriteOptions(), CancellationToken.None);
            var badDf = new IcebergDataFile
            {
                Content = IcebergFileContent.Data, FileFormat = "AVRO",
                FilePath = new Uri(badAvroPath).AbsoluteUri,
                Partition = new Dictionary<int, object?>().AsReadOnly(),
                RecordCount = 1, FileSizeInBytes = new FileInfo(badAvroPath).Length
            };
            var badTarget = new IcebergParquetFile(new IcebergFileIdentity(badAvroPath, badDf.FileSizeInBytes, 1),
                new Dictionary<string, IcebergParquetFile.Column>(StringComparer.Ordinal));
            var badScan = IcebergAvroScan.Bind(badAvroPath, badDf,
                [initMeta.CurrentSchema.FindField(1)!],
                new Schema([new Field("id", Int64Type.Default, false)], null), badTarget, 1024);
            Assert.Throws<InvalidDataException>(() => { foreach (var _ in badScan.Read(CancellationToken.None)) { } });
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task MergedDeletionVectorReportsNetNewRowsAndPartitionedEqualityDeletesRouteByPartition()
    {
        string dir = Directory.CreateTempSubdirectory("v3-net-dv-part-eq-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");
            string schemaJson = """
            {"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"region","required":true,"type":"string"}
            ]}
            """;
            var arrowSchema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("region", StringType.Default, nullable: false)
            ], null);
            RecordBatch MakeBatch()
            {
                var ids = new Int64Array.Builder();
                var regs = new StringArray.Builder();
                for (long i = 1; i <= 4; i++) { ids.Append(i); regs.Append(i <= 2 ? "us" : "eu"); }
                return new RecordBatch(arrowSchema, [ids.Build(), regs.Build()], 4);
            }

            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "dv_net"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
                (schema, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch()]), schema, dataDir, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            var tbl1 = await catalog.LoadTableAsync(["ns", "dv_net"]);
            string dataFile = (await IcebergMetadataTables.FilesAsync(tbl1, contentFilter: IcebergFileContent.Data))[0].FilePath;

            var d1 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "dv_net"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId),
                (t, dataDir, snapId, ct) => IcebergDeleteWriter.WriteDeletionVectorsAsync(
                    t, new Dictionary<string, IReadOnlyList<long>> { [dataFile] = [0L, 1L] },
                    dataDir, snapId, t.Metadata.LastSequenceNumber + 1, ct));
            Assert.Equal(2, d1.Rows);

            // Merging {1L, 2L} over existing {0L, 1L} adds only 1 net new row (pos 2).
            var d2 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "dv_net"], Guid.NewGuid(), r1.TableUuid, d1.SnapshotId),
                (t, dataDir, snapId, ct) => IcebergDeleteWriter.WriteDeletionVectorsAsync(
                    t, new Dictionary<string, IReadOnlyList<long>> { [dataFile] = [1L, 2L] },
                    dataDir, snapId, t.Metadata.LastSequenceNumber + 1, ct));
            Assert.Equal(1, d2.Rows);
            Assert.False(d2.Unchanged);

            // Re-deleting already-deleted positions {0L, 2L} is a no-op with 0 net rows.
            var d3 = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "dv_net"], Guid.NewGuid(), r1.TableUuid, d2.SnapshotId),
                (t, dataDir, snapId, ct) => IcebergDeleteWriter.WriteDeletionVectorsAsync(
                    t, new Dictionary<string, IReadOnlyList<long>> { [dataFile] = [0L, 2L] },
                    dataDir, snapId, t.Metadata.LastSequenceNumber + 1, ct));
            Assert.Equal(0, d3.Rows);
            Assert.True(d3.Unchanged);

            // Partitioned equality delete routes by spec when equalityFieldIds cover partition source column.
            var pCreate = await IcebergDataWriter.CreateEmptyAsync(catalog, ["ns", "part_eq"], arrowSchema, Guid.NewGuid());
            var pTbl0 = await catalog.LoadTableAsync(["ns", "part_eq"]);
            await catalog.EvolvePartitionAsync(new IcebergPartitionEvolutionRequest(
                ["ns", "part_eq"], Guid.NewGuid(), pCreate.TableUuid, null, pTbl0.Metadata.CurrentSchemaId,
                pTbl0.Metadata.DefaultSpecId, [new IcebergPartitionChange("add", "region_part", "region", "identity")]));
            var pWrite = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "part_eq"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, pCreate.TableUuid, null),
                (schema, spec, dataDir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch()]), schema, spec, dataDir, ct);
                    return new IcebergStagedData(res.Files, res.InputSha256);
                });
            var pTbl = await catalog.LoadTableAsync(["ns", "part_eq"]);
            var activeSpec = pTbl.Metadata.PartitionSpecs.Single(s => s.SpecId == pTbl.Metadata.DefaultSpecId);

            // Omitting partition column (region=2) fails cleanly with NotSupportedException.
            var idOnlySchema = new Schema([new Field("id", Int64Type.Default, nullable: false)], null);
            using var idOnlyBatch = new RecordBatch(idOnlySchema, [new Int64Array.Builder().Append(1).Build()], 1);
            Assert.Throws<NotSupportedException>(() =>
                IcebergDeleteWriter.WriteEqualityDeletes(new Relation(idOnlySchema, _ => [idOnlyBatch]),
                    pTbl.Metadata.CurrentSchema, activeSpec, [1], Path.Combine(dir, "bad-eq")));

            // Covering both id (1) and region (2) writes partitioned equality delete files across both partitions.
            using var eqBatch = new RecordBatch(arrowSchema, [
                new Int64Array.Builder().Append(1).Append(4).Build(),
                new StringArray.Builder().Append("us").Append("eu").Build()
            ], 2);
            var eqReceipt = await catalog.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["ns", "part_eq"], Guid.NewGuid(), pCreate.TableUuid, pWrite.SnapshotId),
                (t, dataDir, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                    new Relation(arrowSchema, _ => [eqBatch]), t.Metadata.CurrentSchema,
                    t.Metadata.PartitionSpecs.Single(s => s.SpecId == t.Metadata.DefaultSpecId), [1, 2], dataDir, ct)));
            Assert.Equal(2, eqReceipt.Rows);

            var latestPart = await catalog.LoadTableAsync(["ns", "part_eq"]);
            var surviving = new List<long>();
            foreach (var rb in QueryEngine.BindIceberg(latestPart).Read(CancellationToken.None))
            {
                using (rb)
                {
                    var col = (Int64Array)rb.Column("id");
                    for (int i = 0; i < rb.Length; i++) surviving.Add(col.GetValue(i)!.Value);
                }
            }
            surviving.Sort();
            Assert.Equal([2L, 3L], surviving.ToArray());
        }
        finally { Directory.Delete(dir, recursive: true); }
    }
}
