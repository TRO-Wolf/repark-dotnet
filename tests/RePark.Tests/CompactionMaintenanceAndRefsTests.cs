using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;
using ArrowField = Apache.Arrow.Field;
using ArrowSchema = Apache.Arrow.Schema;

namespace QEngine.Tests;

public sealed class CompactionMaintenanceAndRefsTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-compaction-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { }
    }

    [Fact]
    public async Task StreamingCompactionHandlesPartitionedSortedNestedV3TableAndCompactsPuffinDVsAway()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":2,"name":"region","required":false,"type":"string"},
          {"id":3,"name":"meta","required":false,"type":{"type":"struct","fields":[
            {"id":4,"name":"tag","required":false,"type":"string"}
          ]}}
        ]}
        """;
        var metaStructType = new StructType([new ArrowField("tag", StringType.Default, true)]);
        var arrowSchema = new ArrowSchema([
            new ArrowField("id", Int64Type.Default, false),
            new ArrowField("region", StringType.Default, true),
            new ArrowField("meta", metaStructType, true)
        ], null);

        RecordBatch MakeBatch(params (long Id, string Region, string Tag)[] rows)
        {
            var ids = new Int64Array.Builder();
            var regs = new StringArray.Builder();
            var tags = new StringArray.Builder();
            foreach (var (id, reg, tag) in rows) { ids.Append(id); regs.Append(reg); tags.Append(tag); }
            var metaArr = new StructArray(metaStructType, rows.Length, [tags.Build()], ArrowBuffer.Empty, 0);
            return new RecordBatch(arrowSchema, [ids.Build(), regs.Build(), metaArr], rows.Length);
        }

        // Create partitioned V3 table
        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "compact_v3"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson,
                InitialPartition: [new IcebergPartitionChange("add", "region", SourceColumn: "region", Transform: "identity")])
            { FormatVersion = 3 },
            (schema, spec, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(
                    new Relation(arrowSchema, _ => [MakeBatch((1, "us", "t1"), (3, "us", "t3"), (10, "eu", "t10"))]),
                    schema, spec, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });

        // Evolve sort order: id DESC NULLS FIRST
        var sortRec = await catalog.EvolveSortOrderAsync(new IcebergSortOrderEvolutionRequest(
            ["db", "compact_v3"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId, 0,
            [new IcebergSortFieldSpec("id", "identity", "desc", "nulls-first")]));
        int sortOrderId = (int)sortRec.Rows;
        Assert.True(sortOrderId > 0);

        // Append a second small file to partition "us"
        var r2 = await catalog.WriteWithMetadataAsync(
            new IcebergWriteRequest(["db", "compact_v3"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId),
            (meta, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteForTableWithDigest(
                    new Relation(arrowSchema, _ => [MakeBatch((2, "us", "t2"), (4, "us", "t4"))]),
                    meta, dataDir, cancellationToken: ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });

        // Apply MOR Puffin DV deleting id=3 from partition "us"
        using var delPred = JsonDocument.Parse("""{"op":"eq","left":{"col":"id"},"right":{"lit":3}}""");
        var delRec = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(
            catalog,
            new IcebergDeleteCommitRequest(["db", "compact_v3"], Guid.NewGuid(), r1.TableUuid, r2.SnapshotId),
            delPred.RootElement, new EngineOptions(), CancellationToken.None);
        Assert.Equal(1, delRec.Rows);

        var before = await catalog.LoadTableAsync(["db", "compact_v3"]);
        // Capture pre-compaction V3 row lineage for surviving rows
        var beforeLineage = ReadLineage(before);
        Assert.Equal(4, beforeLineage.Count);
        Assert.DoesNotContain(3L, beforeLineage.Keys);

        // Run streaming partition-, sort- and delete-aware compaction!
        var compactRec = await IcebergCompaction.CompactAsync(catalog, new IcebergCompactionRequest(
            ["db", "compact_v3"], Guid.NewGuid(), before.Metadata.TableUuid,
            before.Metadata.CurrentSnapshotId, before.Metadata.CurrentSchemaId,
            new IcebergCompactionOptions { SmallFileBytes = 10 << 20 }));
        Assert.False(compactRec.Unchanged);
        Assert.Equal(2, compactRec.InputFiles); // both "us" files compacted; single delete-free "eu" file untouched!
        Assert.Equal(1, compactRec.OutputFiles); // 1 compacted sorted "us" file
        Assert.Equal(3, compactRec.Rows); // 4 - 1 deleted = 3 surviving "us" rows

        var after = await catalog.LoadTableAsync(["db", "compact_v3"]);
        // Verify V3 row lineage is preserved across compaction
        Assert.Equal(beforeLineage, ReadLineage(after));

        // Verify Puffin DV was tombstoned (no live delete files remain!) and compacted "us" file has SortOrderId stamped
        var tasksAfter = new List<IcebergScanTask>();
        await foreach (var t in new IcebergScanPlanner().PlanAsync(after))
            tasksAfter.Add(t);
        Assert.Equal(2, tasksAfter.Count); // 1 untouched "eu" + 1 compacted "us"
        Assert.All(tasksAfter, t => Assert.Empty(t.Deletes));
        var usFile = Assert.Single(tasksAfter, t => Equals(t.Data.DataFile.Partition[1000], "us")).Data.DataFile;
        Assert.Equal(sortOrderId, usFile.SortOrderId);
        Assert.Equal(3, usFile.RecordCount);

        // Verify total-* summary counts were preserved and updated
        var snap = after.Metadata.SelectSnapshot()!;
        Assert.Equal("replace", snap.Summary["operation"]);
        Assert.Equal("0", snap.Summary["total-delete-files"]);
        Assert.Equal("2", snap.Summary["total-data-files"]);
        Assert.Equal("4", snap.Summary["total-records"]);

        static Dictionary<long, (string Region, string Tag, long RowId, long LastSeq)> ReadLineage(IcebergTable tbl)
        {
            var dict = new Dictionary<long, (string, string, long, long)>();
            foreach (var b in QueryEngine.BindIceberg(tbl, columns: ["id", "region", "meta", "_row_id", "_last_updated_sequence_number"]).Read(CancellationToken.None))
            {
                using (b)
                {
                    var ids = (Int64Array)b.Column("id");
                    var regs = (StringArray)b.Column("region");
                    var metas = (StructArray)b.Column("meta");
                    var tags = (StringArray)metas.Fields[0];
                    var rids = (Int64Array)b.Column("_row_id");
                    var seqs = (Int64Array)b.Column("_last_updated_sequence_number");
                    for (int i = 0; i < b.Length; i++)
                        dict[ids.GetValue(i)!.Value] = (regs.GetString(i), tags.GetString(i), rids.GetValue(i)!.Value, seqs.GetValue(i)!.Value);
                }
            }
            return dict;
        }
    }

    [Fact]
    public async Task ExecutableExpireSnapshotsAndRemoveOrphanFilesHonorReaderPinsRefsAndMinAge()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""";
        var arrowSchema = new ArrowSchema([new ArrowField("id", Int64Type.Default, false)], null);

        RecordBatch Batch(long id) => new(arrowSchema, [new Int64Array.Builder().Append(id).Build()], 1);

        // Create s1 and register an active reader pinning s1 BEFORE later overwrites advance HEAD
        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "maint"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson),
            (s, d, ct) => { var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(1)]), s, d, ct); return new(w.Files, w.InputSha256); });
        var t1 = await catalog.LoadTableAsync(["db", "maint"]);
        var readerPin = new IcebergReaderRegistration(Guid.NewGuid(), r1.SnapshotId!.Value, t1.MetadataSha256);
        await catalog.RegisterReaderAsync(["db", "maint"], readerPin);

        var r2 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "maint"], IcebergWriteMode.Overwrite, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId),
            (s, d, ct) => { var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(2)]), s, d, ct); return new(w.Files, w.InputSha256); });
        var r3 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "maint"], IcebergWriteMode.Overwrite, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r2.SnapshotId),
            (s, d, ct) => { var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(3)]), s, d, ct); return new(w.Files, w.InputSha256); });

        long futureMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 60_000;
        // Dry-run must NOT mutate metadata or delete files
        var dryRes = await catalog.ExpireSnapshotsAsync(["db", "maint"], new IcebergExpirationDryRunOptions(futureMs, RetainLast: 1), apply: false);
        Assert.False(dryRes.Applied);
        Assert.Equal([r2.SnapshotId!.Value], dryRes.Plan.ExpirableSnapshotIds);
        Assert.Contains(r1.SnapshotId!.Value, dryRes.Plan.RetainedSnapshotIds);

        // Apply: expires ONLY s2 (s1 is protected by active reader pin, s3 is current)
        var exp1 = await catalog.ExpireSnapshotsAsync(["db", "maint"], new IcebergExpirationDryRunOptions(futureMs, RetainLast: 1), apply: true);
        Assert.True(exp1.Applied);
        Assert.Equal(1, exp1.ExpiredSnapshotCount);
        Assert.True(exp1.DeletedDataFiles >= 1);
        var mid = await catalog.LoadTableAsync(["db", "maint"]);
        Assert.Equal(new[] { r1.SnapshotId.Value, r3.SnapshotId!.Value }.Order().ToArray(), mid.Metadata.Snapshots.Select(s => s.SnapshotId).Order().ToArray());

        // Release reader pin -> now s1 expires too!
        catalog.ReleaseReader(["db", "maint"], readerPin);
        var exp2 = await catalog.ExpireSnapshotsAsync(["db", "maint"], new IcebergExpirationDryRunOptions(futureMs, RetainLast: 1), apply: true);
        Assert.True(exp2.Applied);
        Assert.Equal(1, exp2.ExpiredSnapshotCount);
        var finalTbl = await catalog.LoadTableAsync(["db", "maint"]);
        Assert.Single(finalTbl.Metadata.Snapshots);
        Assert.Equal(r3.SnapshotId.Value, finalTbl.Metadata.CurrentSnapshotId);

        // Verify RemoveOrphanFilesAsync: drop 1 old orphan + 1 fresh orphan under table data/
        string tableDir = catalog.Files.Resolve(finalTbl.Metadata.Location);
        string oldOrphan = Path.Combine(tableDir, "data", "old-orphan.parquet");
        string freshOrphan = Path.Combine(tableDir, "data", "fresh-orphan.parquet");
        await File.WriteAllBytesAsync(oldOrphan, [1, 2, 3, 4]);
        await File.WriteAllBytesAsync(freshOrphan, [5, 6, 7, 8]);
        File.SetLastWriteTimeUtc(oldOrphan, DateTime.UtcNow.AddDays(-5));

        long cutoffMs = DateTimeOffset.UtcNow.AddDays(-1).ToUnixTimeMilliseconds();
        var orphanDry = await catalog.RemoveOrphanFilesAsync(["db", "maint"], new IcebergOrphanDryRunOptions(cutoffMs), apply: false);
        Assert.False(orphanDry.Applied);
        Assert.Single(orphanDry.Plan.CandidateOrphans);
        Assert.True(File.Exists(oldOrphan));

        var orphanApply = await catalog.RemoveOrphanFilesAsync(["db", "maint"], new IcebergOrphanDryRunOptions(cutoffMs), apply: true);
        Assert.True(orphanApply.Applied);
        Assert.Equal(1, orphanApply.DeletedFiles);
        Assert.False(File.Exists(oldOrphan));
        Assert.True(File.Exists(freshOrphan));

        // Live table data still reads cleanly
        var liveIds = new List<long>();
        foreach (var b in QueryEngine.BindIceberg(await catalog.LoadTableAsync(["db", "maint"])).Read(CancellationToken.None))
            using (b)
                for (int i = 0; i < b.Length; i++) liveIds.Add(((Int64Array)b.Column(0)).GetValue(i)!.Value);
        Assert.Equal([3L], liveIds);
    }

    [Fact]
    public async Task NonFastForwardCherryPickAndLocalAndGlueRenameTableWorkWithRollback()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db1", "db2"]);
        catalog.CreateNamespace("db1");
        catalog.CreateNamespace("db2");
        string schemaJson = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""";
        var arrowSchema = new ArrowSchema([new ArrowField("id", Int64Type.Default, false)], null);
        RecordBatch Batch(long id) => new(arrowSchema, [new Int64Array.Builder().Append(id).Build()], 1);

        // s1 on main: [1]
        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db1", "t"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
            (s, d, ct) => { var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(1)]), s, d, ct); return new(w.Files, w.InputSha256); });

        // Create branch "staging" at s1 and append [100] to "staging"
        await catalog.CreateBranchAsync(["db1", "t"], Guid.NewGuid(), "staging", r1.SnapshotId!.Value, r1.TableUuid);
        var rBranch = await catalog.WriteAsync(
            new IcebergWriteRequest(["db1", "t"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId)
            { Branch = "staging" },
            (s, d, ct) => { var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(100)]), s, d, ct); return new(w.Files, w.InputSha256); });

        // Advance main independently with [2] so rBranch's parent != main!
        var rMain2 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db1", "t"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId),
            (s, d, ct) => { var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(2)]), s, d, ct); return new(w.Files, w.InputSha256); });

        // Non-fast-forward cherry-pick rBranch onto advanced main
        var cp = await catalog.CherryPickAsync(["db1", "t"], Guid.NewGuid(), rBranch.SnapshotId!.Value, r1.TableUuid);
        Assert.NotEqual(rMain2.SnapshotId, cp.SnapshotId);
        Assert.NotEqual(rBranch.SnapshotId, cp.SnapshotId);

        var afterCp = await catalog.LoadTableAsync(["db1", "t"]);
        var cpSnap = afterCp.Metadata.SelectSnapshot()!;
        Assert.Equal(rBranch.SnapshotId.Value.ToString(), cpSnap.Summary["source-snapshot-id"]);
        Assert.Equal(rMain2.SnapshotId, cpSnap.ParentSnapshotId);

        var ids = new List<long>();
        foreach (var b in QueryEngine.BindIceberg(afterCp).Read(CancellationToken.None))
            using (b)
                for (int i = 0; i < b.Length; i++) ids.Add(((Int64Array)b.Column(0)).GetValue(i)!.Value);
        ids.Sort();
        Assert.Equal([1L, 2L, 100L], ids);

        // Cherry-picking the same snapshot a second time must conflict via source-snapshot-id
        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            catalog.CherryPickAsync(["db1", "t"], Guid.NewGuid(), rBranch.SnapshotId.Value, r1.TableUuid));

        // Local SQLite RenameTable across namespaces
        catalog.RenameTable(["db1", "t"], ["db2", "t_renamed"]);
        Assert.False(catalog.TableExists(["db1", "t"]));
        Assert.True(catalog.TableExists(["db2", "t_renamed"]));
        var renamedIds = new List<long>();
        foreach (var b in QueryEngine.BindIceberg(await catalog.LoadTableAsync(["db2", "t_renamed"])).Read(CancellationToken.None))
            using (b)
                for (int i = 0; i < b.Length; i++) renamedIds.Add(((Int64Array)b.Column(0)).GetValue(i)!.Value);
        renamedIds.Sort();
        Assert.Equal([1L, 2L, 100L], renamedIds);

        // Glue RPC RenameTableAsync with rollback on source DeleteTable failure
        var glueActions = new List<(string Target, string Db, string Table)>();
        bool failSourceDelete = true;
        var handler = new FakeGlueRenameHandler(glueActions, () => failSourceDelete);
        using var http = new HttpClient(handler);
        using var glue = IcebergGlueCatalog.Connect(http, new StaticMetadataFileIO(), new FakeCreds(),
            new IcebergGlueCatalogOptions("us-east-1", "123456789012")
            {
                Endpoint = new Uri("http://127.0.0.1:19999/"),
                AllowLoopbackEndpoint = true,
                MaxRetries = 0
            });

        // When DeleteTable(src) fails, Glue RenameTableAsync must roll back CreateTable(dest) by calling DeleteTable(dest)
        await Assert.ThrowsAsync<HttpRequestException>(() => glue.RenameTableAsync(["db1", "src"], ["db2", "dst"]));
        Assert.Contains(("AWSGlue.CreateTable", "db2", "dst"), glueActions);
        Assert.Contains(("AWSGlue.DeleteTable", "db1", "src"), glueActions);
        Assert.Contains(("AWSGlue.DeleteTable", "db2", "dst"), glueActions);

        // When DeleteTable(src) succeeds, rename succeeds cleanly without deleting destination
        glueActions.Clear();
        failSourceDelete = false;
        await glue.RenameTableAsync(["db1", "src"], ["db2", "dst"]);
        Assert.Contains(("AWSGlue.CreateTable", "db2", "dst"), glueActions);
        Assert.Contains(("AWSGlue.DeleteTable", "db1", "src"), glueActions);
        Assert.DoesNotContain(("AWSGlue.DeleteTable", "db2", "dst"), glueActions);
    }

    private sealed class FakeCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAFAKE", "secret-fake"));
    }

    private sealed class StaticMetadataFileIO : IIcebergFileIO
    {
        private static readonly byte[] MetaBytes = Encoding.UTF8.GetBytes("""
        {"format-version":2,"table-uuid":"11111111-2222-3333-4444-555555555555","location":"s3://bucket/db1/src",
         "last-sequence-number":0,"last-updated-ms":1000,"last-column-id":1,"current-schema-id":0,
         "schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}],
         "default-spec-id":0,"last-partition-id":999,"partition-specs":[{"spec-id":0,"fields":[]}],
         "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],"properties":{}}
        """);
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<Stream>(new MemoryStream(MetaBytes, writable: false));
    }

    private sealed class FakeGlueRenameHandler(List<(string Target, string Db, string Table)> actions, Func<bool> failSourceDelete) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string target = request.Headers.GetValues("X-Amz-Target").Single();
            string body = await request.Content!.ReadAsStringAsync(cancellationToken);
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            string db = root.TryGetProperty("DatabaseName", out var d) ? d.GetString()! :
                        root.TryGetProperty("Name", out var n) ? n.GetString()! : "";
            string tbl = root.TryGetProperty("Name", out var tn) ? tn.GetString()! :
                         root.TryGetProperty("TableInput", out var ti) ? ti.GetProperty("Name").GetString()! : "";
            actions.Add((target, db, tbl));

            if (target == "AWSGlue.GetDatabase")
                return JsonResp(request, HttpStatusCode.OK, new { Database = new { Name = db } });
            if (target == "AWSGlue.GetTable")
            {
                if (db == "db1" && tbl == "src")
                {
                    return JsonResp(request, HttpStatusCode.OK, new
                    {
                        Table = new
                        {
                            CatalogId = "123456789012",
                            DatabaseName = "db1",
                            Name = "src",
                            VersionId = "1",
                            TableType = "EXTERNAL_TABLE",
                            Parameters = new Dictionary<string, string>
                            {
                                ["table_type"] = "ICEBERG",
                                ["metadata_location"] = "s3://bucket/db1/src/metadata/v1.metadata.json"
                            }
                        }
                    });
                }
                return JsonResp(request, HttpStatusCode.BadRequest, new { __type = "EntityNotFoundException", message = "Not found" });
            }
            if (target == "AWSGlue.CreateTable")
                return JsonResp(request, HttpStatusCode.OK, new { });
            if (target == "AWSGlue.DeleteTable")
            {
                if (db == "db1" && tbl == "src" && failSourceDelete())
                    return JsonResp(request, HttpStatusCode.InternalServerError, new { __type = "InternalServiceException", message = "Simulated delete failure" });
                return JsonResp(request, HttpStatusCode.OK, new { });
            }
            return JsonResp(request, HttpStatusCode.BadRequest, new { __type = "InvalidInputException", message = target });
        }

        private static HttpResponseMessage JsonResp(HttpRequestMessage request, HttpStatusCode status, object payload) =>
            new(status) { RequestMessage = request, Content = new StringContent(JsonSerializer.Serialize(payload), Encoding.UTF8, "application/x-amz-json-1.1") };
    }
}
