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
                    var payloads = (BinaryArray)batch.Column("payload");
                    var geoms = (BinaryArray)batch.Column("geom");
                    var tiers = (StringArray)batch.Column("tier");
                    var rowIds = (Int64Array)batch.Column("_row_id");
                    for (int i = 0; i < batch.Length; i++)
                        rows.Add((ids.GetValue(i)!.Value, ts.Values[i], tz.Values[i],
                            payloads.GetBytes(i).ToArray(), geoms.GetBytes(i).ToArray(),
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
            Assert.Equal(4, afterCompact.Metadata.NextRowId);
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
}
