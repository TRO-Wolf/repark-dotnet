using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class Wave3DeleteBearingDmlMorAndMergeTests
{
    [Fact]
    public async Task V3DeleteBearingTableSupportsCowUpdateMergeOverwriteWhereOverwritePartitionsAndFullOverwrite()
    {
        string root = Directory.CreateTempSubdirectory("wave3-v3-del-dml-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] id = ["db", "orders_v3"];
            var schema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("region", StringType.Default, nullable: false),
                new Field("amount", Int32Type.Default, nullable: false)
            ], null);
            string schemaJson = IcebergDataWriter.SchemaJson(schema, formatVersion: 3);

            // 1. Create partitioned V3 table with 2 partitions: east (ids 1,2,3) and west (ids 4,5,6)
            var created = await catalog.WriteAsync(
                new(id, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson,
                    InitialPartition: [new("add", "region", "region", "identity")]) { FormatVersion = 3 },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(
                        MakeOrders(schema, [(1, "east", 10), (2, "east", 20), (3, "east", 30), (4, "west", 40), (5, "west", 50), (6, "west", 60)]),
                        iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            long snap1 = created.SnapshotId!.Value;

            // 2. MOR DELETE id = 2 (east) and id = 5 (west) -> creates Puffin DVs in both partitions
            var delPred = SqlPlanner.ParsePredicate("id = 2 OR id = 5");
            var morDel = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new(id, Guid.NewGuid(), created.TableUuid, snap1),
                JsonSerializer.SerializeToElement(delPred), new());
            Assert.Equal(2, morDel.Deleted);
            var afterMorDel = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 10), (3L, "east", 30), (4L, "west", 40), (6L, "west", 60)], ReadOrders(afterMorDel));

            // 3. COW UPDATE on the delete-bearing table (east only: id = 1 -> amount = 111)
            var upd = SqlPlanner.ParseUpdateClause("amount = 111 WHERE region = 'east' AND id = 1");
            var updReceipt = await IcebergRowMutation.UpdateAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "update", created.TableUuid,
                    afterMorDel.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                JsonSerializer.SerializeToElement(upd.Predicate),
                JsonSerializer.SerializeToElement(upd.Assignments), new(), 64L << 20);
            Assert.Equal(1, updReceipt.Rows);
            var afterUpd = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 111), (3L, "east", 30), (4L, "west", 40), (6L, "west", 60)], ReadOrders(afterUpd));
            // East file was rewritten (its DV retired), while west file's DV stays live (1 delete file left!)
            Assert.Equal("1", afterUpd.Metadata.SelectSnapshot()!.Summary["total-delete-files"]);

            // 4. COW SQL MERGE on the still-delete-bearing table (update west id=4, delete west id=6, insert east id=7)
            var mergeClause = SqlPlanner.ParseMergeClause(
                "t.id = s.id WHEN MATCHED AND s.amount = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)",
                "t", "s");
            var mergeSrc = MakeOrders(schema, [(4, "west", 444), (6, "west", 0), (7, "east", 70)]);
            var mergeReceipt = await IcebergRowMutation.SqlMergeAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge", created.TableUuid,
                    afterUpd.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                mergeSrc, JsonSerializer.SerializeToElement(mergeClause), new(), 64L << 20);
            Assert.Equal(1, mergeReceipt.Updated);
            Assert.Equal(1, mergeReceipt.Deleted);
            Assert.Equal(1, mergeReceipt.Inserted);
            var afterMerge = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 111), (3L, "east", 30), (4L, "west", 444), (7L, "east", 70)], ReadOrders(afterMerge));
            // West file was also rewritten -> its DV is now retired too (0 live delete files!)
            Assert.Equal("0", afterMerge.Metadata.SelectSnapshot()!.Summary["total-delete-files"]);

            // 5. Re-introduce Puffin DVs in BOTH partitions, then test OverwritePartitions (replaces east only) + Full Overwrite!
            var morDel2 = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new(id, Guid.NewGuid(), created.TableUuid, afterMerge.Metadata.CurrentSnapshotId),
                JsonSerializer.SerializeToElement(SqlPlanner.ParsePredicate("id = 3 OR id = 4")), new());
            Assert.Equal(2, morDel2.Deleted);
            var beforePartOv = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 111), (7L, "east", 70)], ReadOrders(beforePartOv));

            // Dynamic OverwritePartitions replaces east only; west stays untouched (with its DV retiring id=4!)
            await catalog.WriteAsync(
                new(id, IcebergWriteMode.OverwritePartitions, Guid.NewGuid(), schemaJson, created.TableUuid),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeOrders(schema, [(9, "east", 90)]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            var afterPartOv = await catalog.LoadTableAsync(id);
            Assert.Equal([(9L, "east", 90)], ReadOrders(afterPartOv));

            // Full Overwrite wipes all data and retires all remaining delete manifests cleanly.
            await catalog.WriteAsync(
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), schemaJson, created.TableUuid),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeOrders(schema, [(100, "north", 1000)]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            var afterFullOv = await catalog.LoadTableAsync(id);
            Assert.Equal([(100L, "north", 1000)], ReadOrders(afterFullOv));
            Assert.Equal("0", afterFullOv.Metadata.SelectSnapshot()!.Summary["total-delete-files"]);

            // Historical snapshot 1 still reads all 6 original rows cleanly!
            Assert.Equal(6, ReadOrders(afterFullOv, snap1).Count);
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [Fact]
    public async Task V2DeleteBearingTableWithPositionAndEqualityDeletesSupportsUpdateAndMerge()
    {
        string root = Directory.CreateTempSubdirectory("wave3-v2-del-dml-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] id = ["db", "orders_v2"];
            var schema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("region", StringType.Default, nullable: false),
                new Field("amount", Int32Type.Default, nullable: false)
            ], null);
            string schemaJson = IcebergDataWriter.SchemaJson(schema, formatVersion: 2);

            var created = await catalog.WriteAsync(
                new(id, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 2 },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(
                        MakeOrders(schema, [(1, "east", 10), (2, "east", 20), (3, "west", 30), (4, "west", 40)]),
                        iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            // 1. Add a V2 Parquet position delete (id = 2)
            await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new(id, Guid.NewGuid(), created.TableUuid, created.SnapshotId),
                JsonSerializer.SerializeToElement(SqlPlanner.ParsePredicate("id = 2")), new());

            // 2. Add a V2 Equality delete (id = 3)
            var tAfterPos = await catalog.LoadTableAsync(id);
            await catalog.CommitDeletesAsync(
                new(id, Guid.NewGuid(), created.TableUuid, tAfterPos.Metadata.CurrentSnapshotId),
                (tbl, delDir, _, ct) =>
                {
                    var keySchema = new Schema([new Field("id", Int64Type.Default, nullable: false)], null);
                    var b = new Int64Array.Builder(); b.Append(3L);
                    var rel = new Relation(keySchema, _ => [new RecordBatch(keySchema, [b.Build()], 1)]);
                    return Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(rel, tbl.Metadata.CurrentSchema, [1], delDir, cancellationToken: ct));
                });

            var tAfterEq = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 10), (4L, "west", 40)], ReadOrders(tAfterEq));

            // 3. COW UPDATE on V2 table with live position + equality deletes (also re-inserting/updating id = 3 via MERGE next!)
            var upd = SqlPlanner.ParseUpdateClause("amount = amount + 5 WHERE id = 1");
            await IcebergRowMutation.UpdateAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "update", created.TableUuid,
                    tAfterEq.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                JsonSerializer.SerializeToElement(upd.Predicate),
                JsonSerializer.SerializeToElement(upd.Assignments), new(), 64L << 20);
            var tAfterUpd = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 15), (4L, "west", 40)], ReadOrders(tAfterUpd));

            // 4. MERGE re-inserting id = 3 (must remain visible because new file gets seq > old equality delete seq!)
            var mergeClause = SqlPlanner.ParseMergeClause(
                "t.id = s.id WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)",
                "t", "s");
            await IcebergRowMutation.SqlMergeAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge", created.TableUuid,
                    tAfterUpd.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                MakeOrders(schema, [(3, "west", 300), (4, "west", 400)]),
                JsonSerializer.SerializeToElement(mergeClause), new(), 64L << 20);
            var tFinal = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 15), (3L, "west", 300), (4L, "west", 400)], ReadOrders(tFinal));
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task WriteModePropertiesDispatchAtomicMergeOnReadForDeleteUpdateMergeAndBranchDeletes(int formatVersion)
    {
        string root = Directory.CreateTempSubdirectory($"wave3-mor-v{formatVersion}-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] id = ["db", "mor_tbl"];
            var schema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("region", StringType.Default, nullable: false),
                new Field("amount", Int32Type.Default, nullable: false)
            ], null);
            string schemaJson = IcebergDataWriter.SchemaJson(schema, formatVersion: formatVersion);
            var props = new Dictionary<string, string>
            {
                ["write.delete.mode"] = "merge-on-read",
                ["write.update.mode"] = "merge-on-read",
                ["write.merge.mode"] = "merge-on-read"
            };

            var created = await catalog.WriteAsync(
                new(id, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = formatVersion, TableProperties = props },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(
                        MakeOrders(schema, [(1, "east", 10), (2, "east", 20), (3, "west", 30), (4, "west", 40)]),
                        iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            Dictionary<long, long> initialRowIds = formatVersion >= 3 ? ReadRowIds(await catalog.LoadTableAsync(id)) : [];

            // 1. ApplyAsync (DELETE) honors write.delete.mode=merge-on-read -> emits DV/pos-delete without rewriting data file!
            var delReceipt = await IcebergRowMutation.ApplyAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "delete", created.TableUuid,
                    created.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                incoming: null,
                JsonSerializer.SerializeToElement(SqlPlanner.ParsePredicate("id = 2")), new(), 64L << 20);
            Assert.Equal(1, delReceipt.Deleted);
            var afterDel = await catalog.LoadTableAsync(id);
            Assert.Equal("delete", afterDel.Metadata.SelectSnapshot()!.Summary["operation"]);
            Assert.Equal("1", afterDel.Metadata.SelectSnapshot()!.Summary["total-data-files"]);
            Assert.Equal("1", afterDel.Metadata.SelectSnapshot()!.Summary["total-delete-files"]);

            // 2. UpdateAsync honors write.update.mode=merge-on-read -> atomic row-delta (1 new data file + merged DV/pos-delete)!
            var upd = SqlPlanner.ParseUpdateClause("amount = 99 WHERE id = 1");
            var updReceipt = await IcebergRowMutation.UpdateAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "update", created.TableUuid,
                    afterDel.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                JsonSerializer.SerializeToElement(upd.Predicate),
                JsonSerializer.SerializeToElement(upd.Assignments), new(), 64L << 20);
            Assert.Equal(1, updReceipt.Updated);
            var afterUpd = await catalog.LoadTableAsync(id);
            Assert.Equal("overwrite", afterUpd.Metadata.SelectSnapshot()!.Summary["operation"]);
            Assert.Equal([(1L, "east", 99), (3L, "west", 30), (4L, "west", 40)], ReadOrders(afterUpd));
            if (formatVersion >= 3)
            {
                // V3 row lineage: updated row id=1 preserves its original _row_id!
                var rowIds = ReadRowIds(afterUpd);
                Assert.Equal(initialRowIds[1L], rowIds[1L]);
                Assert.Equal(initialRowIds[3L], rowIds[3L]);
            }

            // 3. SqlMergeAsync honors write.merge.mode=merge-on-read -> atomic update + delete + insert!
            var mergeClause = SqlPlanner.ParseMergeClause(
                "t.id = s.id WHEN MATCHED AND s.amount = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET amount = s.amount WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)",
                "t", "s");
            var mergeReceipt = await IcebergRowMutation.SqlMergeAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge", created.TableUuid,
                    afterUpd.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                MakeOrders(schema, [(3, "west", 333), (4, "west", 0), (5, "north", 50)]),
                JsonSerializer.SerializeToElement(mergeClause), new(), 64L << 20);
            Assert.Equal(1, mergeReceipt.Updated);
            Assert.Equal(1, mergeReceipt.Deleted);
            Assert.Equal(1, mergeReceipt.Inserted);
            var afterMerge = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 99), (3L, "west", 333), (5L, "north", 50)], ReadOrders(afterMerge));
            if (formatVersion >= 3)
            {
                var rowIds = ReadRowIds(afterMerge);
                Assert.Equal(initialRowIds[3L], rowIds[3L]);
                Assert.True(rowIds[5L] > initialRowIds.Values.Max());
            }

            // 4. Branch-targeted MOR delete writes to 'audit' branch without advancing 'main'!
            await catalog.CreateBranchAsync(id, Guid.NewGuid(), "audit", afterMerge.Metadata.CurrentSnapshotId!.Value, created.TableUuid);
            await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog,
                new(id, Guid.NewGuid(), created.TableUuid, afterMerge.Metadata.CurrentSnapshotId, Branch: "audit"),
                JsonSerializer.SerializeToElement(SqlPlanner.ParsePredicate("id = 5")), new());
            var afterBranch = await catalog.LoadTableAsync(id);
            Assert.Equal([(1L, "east", 99), (3L, "west", 333), (5L, "north", 50)], ReadOrders(afterBranch));
            Assert.Equal([(1L, "east", 99), (3L, "west", 333)], ReadOrders(afterBranch, reference: "audit"));
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [Fact]
    public async Task PrunedProjectedMergeOnReadDeleteSkipsUnmatchedPartitionsAndWideColumnsOnRemoteS3()
    {
        if (OperatingSystem.IsWindows()) return;
        string root = Directory.CreateTempSubdirectory("wave3-pruned-mor-").FullName;
        string scratchDir = Path.Combine(root, "scratch");
        Directory.CreateDirectory(scratchDir);
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] id = ["db", "wide_tbl"];
            var schema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("part", StringType.Default, nullable: false),
                new Field("payload", StringType.Default, nullable: false)
            ], null);
            string schemaJson = IcebergDataWriter.SchemaJson(schema, formatVersion: 3);

            // Write 2 partitions ('east' with 2 row groups of 200 rows each + incompressible wide payload > 200 KiB; 'west' with 200 rows)
            var rng = new Random(42);
            byte[] randBuf = new byte[1024];
            await catalog.WriteAsync(
                new(id, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson,
                    InitialPartition: [new("add", "part", "part", "identity")]) { FormatVersion = 3 },
                (iceSchema, spec, dir, ct) =>
                {
                    var ids = new Int64Array.Builder();
                    var parts = new StringArray.Builder();
                    var payloads = new StringArray.Builder();
                    for (long i = 0; i < 400; i++) { rng.NextBytes(randBuf); ids.Append(i); parts.Append("east"); payloads.Append(Convert.ToBase64String(randBuf)); }
                    for (long i = 1000; i < 1200; i++) { rng.NextBytes(randBuf); ids.Append(i); parts.Append("west"); payloads.Append(Convert.ToBase64String(randBuf)); }
                    var rel = new Relation(schema, _ => [new RecordBatch(schema, [ids.Build(), parts.Build(), payloads.Build()], 600)]);
                    var res = IcebergDataWriter.WriteWithDigest(rel, iceSchema, spec, dir, ct,
                        new IcebergDataWriteOptions { RowGroupRows = 200 });
                    return new(res.Files, res.InputSha256);
                });

            var table = await catalog.LoadTableAsync(id);
            string localTableRoot = new Uri(table.Metadata.Location).LocalPath.TrimEnd(Path.DirectorySeparatorChar);
            var touchedParquet = new ConcurrentBag<string>();
            long parquetBytesDownloaded = 0;

            var handler = new LocalTreeS3Handler(localTableRoot, "scan-bucket/db/wide_tbl", (rel, len) =>
            {
                if (rel.EndsWith(".parquet", StringComparison.Ordinal))
                {
                    touchedParquet.Add(rel);
                    Interlocked.Add(ref parquetBytesDownloaded, len);
                }
            });

            using var http = new HttpClient(handler);
            using var s3 = new IcebergS3FileIO(http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("scan-bucket", "db/wide_tbl/")], new FixedCreds(), new(scratchDir) { Clock = new FixedClock(), MaxRetries = 0 });
            var mapped = new IcebergMappedFileIO(s3, table.Metadata.Location.TrimEnd('/') + "/", "s3://scan-bucket/db/wide_tbl/");
            var remoteTable = await IcebergTable.LoadAsync(mapped, table.MetadataLocation);

            // Bind MOR-style scan directly on the remote table: WHERE part = 'east' AND id = 250 (in 2nd row group!)
            var pred = JsonSerializer.SerializeToElement(SqlPlanner.ParsePredicate("part = 'east' AND id = 250"));
            var bound = NativeIcebergScan.Bind(remoteTable, IcebergScanPin.Create(remoteTable),
                new EngineOptions { ParquetParallelism = 1, ExecutionParallelism = 1 },
                required: new HashSet<string>(StringComparer.Ordinal) { "id", "part", "_file", "_pos" },
                predicate: pred);
            var scan = new Relation(bound.Schema, t => QueryResources.Execute(bound, new EngineOptions { ParquetParallelism = 1, ExecutionParallelism = 1 }, t, null));

            var matchedPos = new List<long>();
            foreach (var batch in scan.Read(CancellationToken.None))
            {
                using (batch)
                {
                    var idCol = (Int64Array)batch.Column("id");
                    var posCol = (Int64Array)batch.Column("_pos");
                    for (int r = 0; r < batch.Length; r++)
                        if (idCol.GetValue(r) == 250) matchedPos.Add(posCol.GetValue(r)!.Value);
                }
            }

            // Exact physical row position 250 despite row group 0 (rows 0..199) being pruned!
            Assert.Equal([250L], matchedPos);
            // Partition pruning skipped the entire 'west' parquet file (only 1 distinct parquet file touched)!
            Assert.Single(touchedParquet.Distinct(StringComparer.Ordinal));
            // Sparse column projection skipped the wide 'payload' column (downloaded << total file size)!
            string onlyFile = Path.Combine(localTableRoot, touchedParquet.First().Replace('/', Path.DirectorySeparatorChar));
            long fullSize = new FileInfo(onlyFile).Length;
            Assert.True(parquetBytesDownloaded < fullSize, $"Expected sparse download ({parquetBytesDownloaded}) < full size ({fullSize}).");
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SqlMergeSupportsBucketTransformEvolvedMultiSpecAndNestedPayloadColumns(bool forceSpill)
    {
        string root = Directory.CreateTempSubdirectory("wave3-merge-nested-").FullName;
        string spillDir = Path.Combine(root, "spill");
        Directory.CreateDirectory(spillDir);
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] id = ["db", "nested_bucket"];
            var infoType = new StructType([
                new Field("note", StringType.Default, nullable: true),
                new Field("tags", new ListType(new Field("element", StringType.Default, nullable: true)), nullable: true)
            ]);
            var schema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("region", StringType.Default, nullable: false),
                new Field("info", infoType, nullable: true)
            ], null);
            string schemaJson = IcebergDataWriter.SchemaJson(schema, formatVersion: 3);

            // 1. Create with bucket[4](id) partition spec
            var created = await catalog.WriteAsync(
                new(id, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson,
                    InitialPartition: [new("add", "id_bucket", "id", "bucket[4]")]) { FormatVersion = 3 },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(
                        MakeNested(schema, [(1, "east", ("v1", ["a"])), (2, "west", ("v2", ["b", "c"]))]),
                        iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            // 2. Evolve partition spec to add region identity (now multi-spec: spec 0 + spec 1!)
            await catalog.EvolvePartitionAsync(new(id, Guid.NewGuid(), created.TableUuid, created.SnapshotId, 0, 0,
                [new("add", "region", "region", "identity")]));
            var afterEvolve = await catalog.LoadTableAsync(id);
            await catalog.WriteAsync(
                new(id, IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, created.TableUuid),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(
                        MakeNested(schema, [(3, "north", ("v3", ["d"]))]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            var head = await catalog.LoadTableAsync(id);
            var mergeClause = SqlPlanner.ParseMergeClause(
                "t.id = s.id WHEN MATCHED AND s.region = 'DROP' THEN DELETE WHEN MATCHED THEN UPDATE SET info = s.info WHEN NOT MATCHED THEN INSERT (id, region, info) VALUES (s.id, s.region, s.info)",
                "t", "s");
            var opts = forceSpill
                ? new EngineOptions { MaxMemoryBytes = 128 << 10, MaxStateRows = 2, SpillDirectory = spillDir }
                : new EngineOptions();
            var receipt = await IcebergRowMutation.SqlMergeAsync(catalog,
                new(id, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge", created.TableUuid,
                    head.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: head.Metadata.CurrentSchemaId,
                    ExpectedSpecId: head.Metadata.DefaultSpecId),
                MakeNested(schema, [(1, "east", ("v1-updated", ["x", "y"])), (2, "DROP", null), (4, "south", ("v4", ["z"]))]),
                JsonSerializer.SerializeToElement(mergeClause), opts, 64L << 20);
            Assert.Equal(1, receipt.Updated);
            Assert.Equal(1, receipt.Deleted);
            Assert.Equal(1, receipt.Inserted);

            var finalTable = await catalog.LoadTableAsync(id);
            var rows = new List<(long Id, string Region, string? Note, string[]? Tags)>();
            foreach (var batch in QueryEngine.BindIceberg(finalTable).Read(CancellationToken.None))
            {
                using (batch)
                {
                    var idCol = (Int64Array)batch.Column("id");
                    var regCol = (StringArray)batch.Column("region");
                    var infoCol = (StructArray)batch.Column("info");
                    var noteCol = (StringArray)infoCol.Fields[0];
                    var tagsCol = (ListArray)infoCol.Fields[1];
                    for (int r = 0; r < batch.Length; r++)
                    {
                        string? note = infoCol.IsNull(r) ? null : noteCol.GetString(r);
                        string[]? tags = infoCol.IsNull(r) || tagsCol.IsNull(r) ? null :
                            ((object?[])CollectionColumns.ReadPayload(tagsCol, r)!).Cast<string>().ToArray();
                        rows.Add((idCol.GetValue(r)!.Value, regCol.GetString(r), note, tags));
                    }
                }
            }
            rows.Sort((a, b) => a.Id.CompareTo(b.Id));
            Assert.Equal(3, rows.Count);
            Assert.Equal((1L, "east", "v1-updated"), (rows[0].Id, rows[0].Region, rows[0].Note));
            Assert.Equal(["x", "y"], rows[0].Tags!);
            Assert.Equal((3L, "north", "v3"), (rows[1].Id, rows[1].Region, rows[1].Note));
            Assert.Equal((4L, "south", "v4"), (rows[2].Id, rows[2].Region, rows[2].Note));
            Assert.Equal(["z"], rows[2].Tags!);
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [Fact]
    public async Task PartitionedWritesAndOverwritePartitionsSupportBinaryNestedStructAndDroppedVoidFields()
    {
        string root = Directory.CreateTempSubdirectory("wave3-part-ext-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");

            // 1. Binary partition key + OverwritePartitions
            string[] binId = ["db", "bin_part"];
            var binSchema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("k", BinaryType.Default, nullable: false)
            ], null);
            string binSchemaJson = IcebergDataWriter.SchemaJson(binSchema);
            var binCreated = await catalog.WriteAsync(
                new(binId, IcebergWriteMode.Create, Guid.NewGuid(), binSchemaJson,
                    InitialPartition: [new("add", "k", "k", "identity")]),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeBinary(binSchema, [(1, [1, 2]), (2, [3, 4])]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            await catalog.WriteAsync(
                new(binId, IcebergWriteMode.OverwritePartitions, Guid.NewGuid(), binSchemaJson, binCreated.TableUuid),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeBinary(binSchema, [(10, [1, 2])]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            var binIds = ReadIds(await catalog.LoadTableAsync(binId));
            Assert.Equal([2L, 10L], binIds);

            // 2. Nested struct partition field (meta.region) + void field after dropping partitioned column!
            string[] nestedId = ["db", "struct_part"];
            var metaStruct = new StructType([new Field("region", StringType.Default, nullable: true)]);
            var nestedSchema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("legacy_p", StringType.Default, nullable: true),
                new Field("meta", metaStruct, nullable: true)
            ], null);
            string nestedSchemaJson = IcebergDataWriter.SchemaJson(nestedSchema);
            var nestedCreated = await catalog.WriteAsync(
                new(nestedId, IcebergWriteMode.Create, Guid.NewGuid(), nestedSchemaJson,
                    InitialPartition: [new("add", "legacy_p", "legacy_p", "identity")]),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeStructPart(nestedSchema, [(1, "old", "east"), (2, "old", "west")]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            // Replace legacy_p with void AND add nested meta.region partition!
            var t1 = await catalog.LoadTableAsync(nestedId);
            await catalog.EvolvePartitionAsync(new(nestedId, Guid.NewGuid(), nestedCreated.TableUuid, t1.Metadata.CurrentSnapshotId,
                t1.Metadata.CurrentSchemaId, t1.Metadata.DefaultSpecId,
                [new("remove", "legacy_p", null, null), new("add", "meta_region", "meta.region", "identity")]));

            // Write and OverwritePartitions on the evolved multi-spec table (void field + nested struct partition!)
            await catalog.WriteAsync(
                new(nestedId, IcebergWriteMode.Append, Guid.NewGuid(), nestedSchemaJson, nestedCreated.TableUuid),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeStructPart(nestedSchema, [(3, "v", "east"), (4, "v", "north")]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            await catalog.WriteAsync(
                new(nestedId, IcebergWriteMode.OverwritePartitions, Guid.NewGuid(), nestedSchemaJson, nestedCreated.TableUuid),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeStructPart(nestedSchema, [(30, "v", "east")]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            // Historical spec 0 rows (1, 2) + untouched spec 1 partition (4) + overwritten 'east' partition (30)
            Assert.Equal([1L, 2L, 4L, 30L], ReadIds(await catalog.LoadTableAsync(nestedId)));

            // Also verify writing against a Spark-evolved schema where a void partition field's source column was dropped!
            string droppedVoidMetaJson = """
                {
                  "format-version": 2,
                  "table-uuid": "77777777-7777-4777-8777-777777777777",
                  "location": "file:///tmp/void-drop",
                  "last-sequence-number": 0, "last-updated-ms": 1, "last-column-id": 4,
                  "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 3, "name": "meta", "required": false, "type": {"type": "struct", "fields": [
                      {"id": 4, "name": "region", "required": false, "type": "string"}
                    ]}}
                  ]}],
                  "current-schema-id": 0,
                  "partition-specs": [{"spec-id": 0, "fields": [
                    {"source-id": 2, "field-id": 1000, "name": "dropped_p", "transform": "void"},
                    {"source-id": 4, "field-id": 1001, "name": "meta_region", "transform": "identity"}
                  ]}],
                  "default-spec-id": 0, "last-partition-id": 1001,
                  "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0, "properties": {}
                }
                """;
            var droppedVoidMeta = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(droppedVoidMetaJson));
            var postDropSchema = new Schema([
                new Field("id", Int64Type.Default, nullable: false),
                new Field("meta", metaStruct, nullable: true)
            ], null);
            string voidStageDir = Path.Combine(root, "void-stage");
            Directory.CreateDirectory(voidStageDir);
            var voidFiles = IcebergDataWriter.Write(MakeStructPartNoLegacy(postDropSchema, [(50, "west")]),
                droppedVoidMeta.CurrentSchema, droppedVoidMeta.PartitionSpecs[0], voidStageDir);
            var vf = Assert.Single(voidFiles);
            Assert.Null(vf.Partition[1000]);
            Assert.Equal("west", vf.Partition[1001]);
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    private static Relation MakeOrders(Schema schema, (long Id, string Region, int Amount)[] rows)
    {
        var ids = new Int64Array.Builder();
        var regs = new StringArray.Builder();
        var amts = new Int32Array.Builder();
        foreach (var (i, r, a) in rows) { ids.Append(i); regs.Append(r); amts.Append(a); }
        var batch = new RecordBatch(schema, [ids.Build(), regs.Build(), amts.Build()], rows.Length);
        return new Relation(schema, _ => [batch]);
    }

    private static Relation MakeNested(Schema schema, (long Id, string Region, (string Note, string[] Tags)? Info)[] rows)
    {
        var ids = new Int64Array.Builder();
        var regs = new StringArray.Builder();
        var infos = new List<object?>();
        foreach (var (i, r, info) in rows)
        {
            ids.Append(i);
            regs.Append(r);
            infos.Add(info is { } v ? new object?[] { v.Note, v.Tags.Cast<object?>().ToArray() } : null);
        }
        var batch = new RecordBatch(schema,
            [ids.Build(), regs.Build(), ArrowValues.Build(schema.GetFieldByIndex(2).DataType, infos)], rows.Length);
        return new Relation(schema, _ => [batch]);
    }

    private static Relation MakeBinary(Schema schema, (long Id, byte[] K)[] rows)
    {
        var ids = new Int64Array.Builder();
        var ks = new BinaryArray.Builder();
        foreach (var (i, k) in rows) { ids.Append(i); ks.Append(k); }
        return new Relation(schema, _ => [new RecordBatch(schema, [ids.Build(), ks.Build()], rows.Length)]);
    }

    private static Relation MakeStructPart(Schema schema, (long Id, string Legacy, string Region)[] rows)
    {
        var ids = new Int64Array.Builder();
        var leg = new StringArray.Builder();
        var metas = new List<object?>();
        foreach (var (i, l, r) in rows) { ids.Append(i); leg.Append(l); metas.Add(new object?[] { r }); }
        return new Relation(schema, _ => [new RecordBatch(schema,
            [ids.Build(), leg.Build(), ArrowValues.Build(schema.GetFieldByIndex(2).DataType, metas)], rows.Length)]);
    }

    private static Relation MakeStructPartNoLegacy(Schema schema, (long Id, string Region)[] rows)
    {
        var ids = new Int64Array.Builder();
        var metas = new List<object?>();
        foreach (var (i, r) in rows) { ids.Append(i); metas.Add(new object?[] { r }); }
        return new Relation(schema, _ => [new RecordBatch(schema,
            [ids.Build(), ArrowValues.Build(schema.GetFieldByIndex(1).DataType, metas)], rows.Length)]);
    }

    private static List<(long Id, string Region, int Amount)> ReadOrders(IcebergTable table, long? snapshotId = null, string? reference = null)
    {
        var result = new List<(long, string, int)>();
        foreach (var batch in QueryEngine.BindIceberg(table, snapshotId: snapshotId, reference: reference).Read(CancellationToken.None))
        {
            using (batch)
            {
                var idCol = (Int64Array)batch.Column("id");
                var regCol = (StringArray)batch.Column("region");
                var amtCol = (Int32Array)batch.Column("amount");
                for (int r = 0; r < batch.Length; r++)
                    result.Add((idCol.GetValue(r)!.Value, regCol.GetString(r), amtCol.GetValue(r)!.Value));
            }
        }
        result.Sort((a, b) => a.Item1.CompareTo(b.Item1));
        return result;
    }

    private static Dictionary<long, long> ReadRowIds(IcebergTable table)
    {
        var result = new Dictionary<long, long>();
        foreach (var batch in QueryEngine.BindIceberg(table, columns: ["id", "_row_id"]).Read(CancellationToken.None))
        {
            using (batch)
            {
                var idCol = (Int64Array)batch.Column("id");
                var rowIdCol = (Int64Array)batch.Column("_row_id");
                for (int r = 0; r < batch.Length; r++)
                    result[idCol.GetValue(r)!.Value] = rowIdCol.GetValue(r)!.Value;
            }
        }
        return result;
    }

    private static List<long> ReadIds(IcebergTable table)
    {
        var result = new List<long>();
        foreach (var batch in QueryEngine.BindIceberg(table, columns: ["id"]).Read(CancellationToken.None))
        {
            using (batch)
            {
                var idCol = (Int64Array)batch.Column("id");
                for (int r = 0; r < batch.Length; r++) result.Add(idCol.GetValue(r)!.Value);
            }
        }
        result.Sort();
        return result;
    }

    private sealed class LocalTreeS3Handler(string rootDir, string prefix, Action<string, long> onGet) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            string key = Uri.UnescapeDataString(request.RequestUri!.AbsolutePath.TrimStart('/'));
            string rel = key.StartsWith(prefix + "/", StringComparison.Ordinal) ? key[(prefix.Length + 1)..] : key;
            string fullPath = Path.Combine(rootDir, rel.Replace('/', Path.DirectorySeparatorChar));
            if (!File.Exists(fullPath)) return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request });
            byte[] data = File.ReadAllBytes(fullPath);
            string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(data))[..16]}\"";
            if (request.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = request, Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = data.Length;
                h.Headers.ETag = new EntityTagHeaderValue(etag);
                return Task.FromResult(h);
            }
            if (request.Headers.Range is not null)
            {
                var range = request.Headers.Range.Ranges.Single();
                int from = (int)range.From!.Value, to = Math.Min(data.Length - 1, (int)range.To!.Value);
                byte[] slice = data[from..(to + 1)];
                onGet(rel, slice.Length);
                var r = new HttpResponseMessage(HttpStatusCode.PartialContent) { RequestMessage = request, Content = new ByteArrayContent(slice) };
                r.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, data.Length);
                r.Content.Headers.ContentLength = slice.Length;
                r.Headers.ETag = new EntityTagHeaderValue(etag);
                return Task.FromResult(r);
            }
            onGet(rel, data.Length);
            var full = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = request, Content = new ByteArrayContent(data) };
            full.Content.Headers.ContentLength = data.Length;
            full.Headers.ETag = new EntityTagHeaderValue(etag);
            return Task.FromResult(full);
        }
    }

    private sealed class FixedClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
    }

    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAWAVE3", "wave3-secret", "wave3-tok", new(2026, 6, 1, 13, 0, 0, TimeSpan.Zero)));
    }
}
