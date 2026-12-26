using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using RePark.Iceberg.Tests.Catalogs.Rest;
using Xunit;

namespace RePark.Iceberg.Tests;

[Collection("Remote S3 settings")]
public sealed class IcebergHardeningWave5Tests
{
    private const string SimpleSchemaJson = """
        {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}
        """;

    private static IcebergStagedData StageParquet(string dir, string name, long rows, string inputSha)
    {
        string path = Path.Combine(dir, name);
        byte[] bytes = Encoding.UTF8.GetBytes($"PAR1-{name}-{rows}-{inputSha[..8]}-PAR1");
        File.WriteAllBytes(path, bytes);
        return new([
            new IcebergDataFile
            {
                Content = IcebergFileContent.Data,
                FilePath = path,
                FileFormat = "PARQUET",
                Partition = new Dictionary<int, object?>().AsReadOnly(),
                RecordCount = rows,
                FileSizeInBytes = bytes.Length
            }
        ], inputSha);
    }

    // -------------------------------------------------------------------------
    // C1: Rebase upload plan journaled before S3 PUT + post-409 failure Reject
    //     + RebaseAttempt total_changes() delta verification
    // -------------------------------------------------------------------------

    [Fact]
    public async Task C1_RestRebase_RecordsUploadPlanBeforeS3PutAndAbandonsAndRejectsOnUploadFailure()
    {
        await using var fixture = new RestPublicationFixture { ConcurrentRequests = true };
        using var writer = await fixture.OpenAsync();
        using var competing = await fixture.OpenAsync();
        Guid opId = Guid.NewGuid();
        int injectedConflict = 0;
        bool rebaseUploadSawJournalRow = false;

        fixture.BeforeCommitAsync = async () =>
        {
            if (Interlocked.Exchange(ref injectedConflict, 1) == 0)
            {
                await competing.WriteAsync(
                    fixture.Request() with { RequireExpectedSnapshot = false, ExpectedSnapshotId = null },
                    (_, dir, _) => StageParquet(dir, "competing.parquet", 2, RestPublicationFixture.InputDigest),
                    CancellationToken.None, fixture.Digest);
                // Now intercept the rebased manifest upload on commitAttempt == 1.
                fixture.BeforeUpload = (destination, _) =>
                {
                    if (!destination.EndsWith(".avro", StringComparison.Ordinal)) return;
                    // Verify upload_plan ALREADY has an active (abandoned=0) row containing this destination BEFORE PUT finishes!
                    var plans = new IcebergRestJournal(readOnly: true).ReadUploadPlans(opId);
                    if (plans.Any(p => !p.Abandoned && !p.Claimed && p.Plan.Objects.Any(o => o.Location == destination)))
                        rebaseUploadSawJournalRow = true;
                };
                fixture.RejectNextManifestUpload = true;
            }
        };

        var req = fixture.Request() with { OperationId = opId, RequireExpectedSnapshot = false, ExpectedSnapshotId = null };
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            writer.WriteAsync(req,
                (_, dir, _) => StageParquet(dir, "data.parquet", 4, RestPublicationFixture.InputDigest),
                CancellationToken.None, fixture.Digest));

        Assert.True(rebaseUploadSawJournalRow, "Expected rebased upload_plan row to exist in journal BEFORE S3 PUT.");

        // Both the abandoned attempt-1 upload plan and rejected publication state must be recorded cleanly.
        var obs = new IcebergRestJournal(readOnly: true).Observe(opId);
        Assert.True(obs.Rejected);
        Assert.Equal(2, obs.Plans.Count);
        Assert.Contains(obs.Plans, p => p.Abandoned && !p.Claimed);
        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.ReconcileAsync(opId, CancellationToken.None));
    }

    [Fact]
    public async Task C1_RestRebase_Post409RetryPrepFailureTransitionsJournalToRejected()
    {
        await using var fixture = new RestPublicationFixture { ConcurrentRequests = true };
        using var writer = await fixture.OpenAsync();
        using var competing = await fixture.OpenAsync();
        Guid opId = Guid.NewGuid();
        int injected = 0;

        fixture.BeforeCommitAsync = async () =>
        {
            if (Interlocked.Exchange(ref injected, 1) == 0)
            {
                await competing.WriteAsync(
                    fixture.Request() with { RequireExpectedSnapshot = false, ExpectedSnapshotId = null },
                    (_, dir, _) => StageParquet(dir, "c.parquet", 1, RestPublicationFixture.InputDigest),
                    CancellationToken.None, fixture.Digest);
                // Trigger ValidateTable failure (NotSupportedException) during post-409 reload.
                fixture.Mutate(meta => meta["properties"]!["encryption.key"] = "kms-enabled");
            }
        };

        var req = fixture.Request() with { OperationId = opId, RequireExpectedSnapshot = false, ExpectedSnapshotId = null };
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            writer.WriteAsync(req,
                (_, dir, _) => StageParquet(dir, "d.parquet", 3, RestPublicationFixture.InputDigest),
                CancellationToken.None, fixture.Digest));

        var obs = new IcebergRestJournal(readOnly: true).Observe(opId);
        Assert.True(obs.Rejected, "Definitively 409-rejected attempt must transition to rejected=1 when post-409 prep throws.");
    }

    [Fact]
    public void C1_RestJournal_RebaseAttempt_VerifiesExactTotalChangesDelta()
    {
        string temp = Directory.CreateTempSubdirectory("rest-journal-rebase-delta-").FullName;
        string? prior = Environment.GetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL");
        try
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", temp);
            var journal = new IcebergRestJournal();
            Guid opId = Guid.NewGuid();
            Guid attempt0 = Guid.NewGuid();
            Guid attempt1 = Guid.NewGuid();
            string target = new('1', 64);
            string fp = new('2', 64);
            string tableUuid = Guid.NewGuid().ToString("D");
            string tableLoc = "s3://bucket/wh/ns/t";
            string manifest0 = tableLoc + "/metadata/m0.avro";
            string manifest1 = tableLoc + "/metadata/m1.avro";

            var plan0 = new IcebergRestJournal.UploadPlan(opId, attempt0, target, tableUuid, tableLoc, fp,
                [new(manifest0, 10, new('a', 64))]);
            string d0 = journal.RecordUploadPlan(plan0);
            var intent0 = new IcebergRestJournal.Intent(target, fp, manifest0,
                new(tableUuid, 101, opId, 2, false), null, attempt0, d0);
            journal.Claim(intent0);

            var plan1 = new IcebergRestJournal.UploadPlan(opId, attempt1, target, tableUuid, tableLoc, fp,
                [new(manifest1, 12, new('b', 64))]);
            string d1 = journal.RecordRebaseUploadPlan(intent0, plan1);
            var intent1 = new IcebergRestJournal.Intent(target, fp, manifest1,
                new(tableUuid, 102, opId, 2, false), null, attempt1, d1);

            // Inject a trigger that writes an extra audit row on UPDATE publication; SELECT changes()
            // would still return 1, while total_changes() delta catches the extra write and rolls back!
            string dbPath = Path.Combine(temp, "iceberg-publications.db");
            using (var db = new SqliteConnection($"Data Source={dbPath};Pooling=False"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = """
                    CREATE TABLE audit_log(x INTEGER);
                    CREATE TRIGGER extra_write AFTER UPDATE ON publication
                    BEGIN INSERT INTO audit_log VALUES(1); END;
                    """;
                cmd.ExecuteNonQuery();
            }

            Assert.Throws<IcebergCommitUnknownException>(() => journal.RebaseAttempt(intent0, intent1));
            // Rollback preserved attempt0 claim and attempt0 active upload_plan!
            var afterRollback = journal.Observe(opId);
            Assert.Equal(attempt0, afterRollback.Publication!.UploadAttempt);
            Assert.Contains(afterRollback.Plans, p => p.Plan.AttemptId == attempt0 && !p.Abandoned);

            // Removing the extra trigger allows RebaseAttempt to succeed cleanly.
            using (var db = new SqliteConnection($"Data Source={dbPath};Pooling=False"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = "DROP TRIGGER extra_write;";
                cmd.ExecuteNonQuery();
            }
            journal.RebaseAttempt(intent0, intent1);
            var afterSuccess = journal.Observe(opId);
            Assert.Equal(attempt1, afterSuccess.Publication!.UploadAttempt);
            Assert.Contains(afterSuccess.Plans, p => p.Plan.AttemptId == attempt0 && p.Abandoned);
            Assert.Contains(afterSuccess.Plans, p => p.Plan.AttemptId == attempt1 && p.Claimed && !p.Abandoned);
        }
        finally
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", prior);
            Directory.Delete(temp, recursive: true);
        }
    }

    // -------------------------------------------------------------------------
    // C2: Remote CTAS InputSha256 fingerprint, Glue CTAS upload journaling,
    //     and crash recovery reconciliation before TableExists conflict
    // -------------------------------------------------------------------------

    [Fact]
    public async Task C2_RestCtas_BindsInputSha256AndReconcilesAfterCrashBeforeMetadataOp()
    {
        await using var server = new LoopbackCtasServer(glueMode: false);
        Guid opId = Guid.NewGuid();
        string shaA = new('a', 64);
        string shaB = new('b', 64);

        var req = new IcebergWriteRequest(["lab", "ctas_rest"], IcebergWriteMode.Create, opId, SimpleSchemaJson);
        var created = await IcebergRestWriter.CreateTableWithDataAsync(
            server.Settings, ["lab", "ctas_rest"], ["lab"], req, explicitLocation: null,
            (_, _, dir, _) => StageParquet(dir, "part.parquet", 7, shaA), 64L << 20);
        Assert.False(created.Replayed);
        Assert.Equal(7, created.Rows);

        // Same operationId + SAME InputSha256 -> replayed.
        var replayed = await IcebergRestWriter.CreateTableWithDataAsync(
            server.Settings, ["lab", "ctas_rest"], ["lab"], req, explicitLocation: null,
            (_, _, dir, _) => StageParquet(dir, "part.parquet", 7, shaA), 64L << 20);
        Assert.True(replayed.Replayed);
        Assert.Equal(created.SnapshotId, replayed.SnapshotId);

        // Same operationId + DIFFERENT InputSha256 -> IcebergConflictException!
        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            IcebergRestWriter.CreateTableWithDataAsync(
                server.Settings, ["lab", "ctas_rest"], ["lab"], req, explicitLocation: null,
                (_, _, dir, _) => StageParquet(dir, "part2.parquet", 7, shaB), 64L << 20));

        // Simulate crash AFTER publication committed, BEFORE RecordMetadataOp ran: delete metadata_op row.
        server.ExecuteJournalSql($"DELETE FROM metadata_op WHERE operation='{opId:D}'");

        // Replay with SAME InputSha256 reconciles via publication even though TableExistsAsync is true!
        var recovered = await IcebergRestWriter.CreateTableWithDataAsync(
            server.Settings, ["lab", "ctas_rest"], ["lab"], req, explicitLocation: null,
            (_, _, dir, _) => StageParquet(dir, "part.parquet", 7, shaA), 64L << 20);
        Assert.True(recovered.Replayed);
        Assert.Equal(created.SnapshotId, recovered.SnapshotId);

        // Delete metadata_op again and replay with DIFFERENT InputSha256 -> must conflict!
        server.ExecuteJournalSql($"DELETE FROM metadata_op WHERE operation='{opId:D}'");
        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            IcebergRestWriter.CreateTableWithDataAsync(
                server.Settings, ["lab", "ctas_rest"], ["lab"], req, explicitLocation: null,
                (_, _, dir, _) => StageParquet(dir, "part2.parquet", 7, shaB), 64L << 20));
    }

    [Fact]
    public async Task C2_GlueCtas_JournalsUploadsBeforePutBindsInputSha256AndReconcilesAfterCrash()
    {
        await using var server = new LoopbackCtasServer(glueMode: true);
        Guid opId = Guid.NewGuid();
        string shaA = new('c', 64);
        string shaB = new('d', 64);
        bool sawUploadPlanBeforeFirstPut = false;
        server.BeforeS3Put = dest =>
        {
            var plans = new IcebergRestJournal(readOnly: true).ReadUploadPlans(opId);
            if (plans.Any(p => !p.Abandoned && p.Plan.Objects.Any(o => o.Location == dest)))
                sawUploadPlanBeforeFirstPut = true;
        };

        var req = new IcebergWriteRequest(["lab", "ctas_glue"], IcebergWriteMode.Create, opId, SimpleSchemaJson);
        var created = await IcebergGlueWriter.CreateTableWithDataAsync(
            server.Settings, ["lab", "ctas_glue"], ["lab"], req, explicitLocation: null,
            (_, _, dir, _) => StageParquet(dir, "glue.parquet", 9, shaA), 64L << 20);
        Assert.False(created.Replayed);
        Assert.Equal(9, created.Rows);
        Assert.True(sawUploadPlanBeforeFirstPut, "Glue CTAS must record upload_plan BEFORE calling UploadPlannedAsync.");

        // Same operationId + SAME InputSha256 -> replayed.
        var replayed = await IcebergGlueWriter.CreateTableWithDataAsync(
            server.Settings, ["lab", "ctas_glue"], ["lab"], req, explicitLocation: null,
            (_, _, dir, _) => StageParquet(dir, "glue.parquet", 9, shaA), 64L << 20);
        Assert.True(replayed.Replayed);
        Assert.Equal(created.SnapshotId, replayed.SnapshotId);

        // Same operationId + DIFFERENT InputSha256 -> conflict!
        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            IcebergGlueWriter.CreateTableWithDataAsync(
                server.Settings, ["lab", "ctas_glue"], ["lab"], req, explicitLocation: null,
                (_, _, dir, _) => StageParquet(dir, "glue2.parquet", 9, shaB), 64L << 20));

        // Simulate crash AFTER Glue CreateTable succeeded BEFORE RecordMetadataOp: delete metadata_op.
        server.ExecuteJournalSql($"DELETE FROM metadata_op WHERE operation='{opId:D}'");

        var recovered = await IcebergGlueWriter.CreateTableWithDataAsync(
            server.Settings, ["lab", "ctas_glue"], ["lab"], req, explicitLocation: null,
            (_, _, dir, _) => StageParquet(dir, "glue.parquet", 9, shaA), 64L << 20);
        Assert.True(recovered.Replayed);
        Assert.Equal(created.SnapshotId, recovered.SnapshotId);

        // Crash recovery with DIFFERENT InputSha256 -> conflict!
        server.ExecuteJournalSql($"DELETE FROM metadata_op WHERE operation='{opId:D}'");
        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            IcebergGlueWriter.CreateTableWithDataAsync(
                server.Settings, ["lab", "ctas_glue"], ["lab"], req, explicitLocation: null,
                (_, _, dir, _) => StageParquet(dir, "glue2.parquet", 9, shaB), 64L << 20));
    }

    // -------------------------------------------------------------------------
    // H1: Unrecognized "properties" staging kind crash recovery
    // -------------------------------------------------------------------------

    [Fact]
    public async Task H1_PropertiesStagingKind_InspectMetadataAndWriteStagingSucceedCleanly()
    {
        string root = Directory.CreateTempSubdirectory("iceberg-props-staging-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["sales"]);
            catalog.CreateNamespace("sales");
            await catalog.WriteAsync(
                new(["sales", "orders"], IcebergWriteMode.Create, Guid.NewGuid(), SimpleSchemaJson),
                (_, dir, _) => StageParquet(dir, "d0.parquet", 3, new('1', 64)));
            var table = await catalog.LoadTableAsync(["sales", "orders"]);
            Guid crashedOp = Guid.NewGuid();
            Guid crashedAttempt = Guid.NewGuid();
            string metaFile = Path.Combine(catalog.Files.Resolve(table.Metadata.Location), "metadata", $"{crashedAttempt:N}.metadata.json");
            File.WriteAllText(metaFile, "{}");

            using (var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = """
                    CREATE TABLE IF NOT EXISTS repark_iceberg_write_staging (
                        catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                        table_uuid TEXT NOT NULL, kind TEXT NOT NULL, operation_id TEXT NOT NULL,
                        attempt_id TEXT NOT NULL, base_sha256 TEXT NOT NULL,
                        PRIMARY KEY(catalog_name,attempt_id));
                    INSERT INTO repark_iceberg_write_staging
                        (catalog_name,namespace,table_name,table_uuid,kind,operation_id,attempt_id,base_sha256)
                        VALUES('repark','sales','orders',$uuid,'properties',$op,$att,$sha);
                    """;
                cmd.Parameters.AddWithValue("$uuid", table.Metadata.TableUuid);
                cmd.Parameters.AddWithValue("$op", crashedOp.ToString("D"));
                cmd.Parameters.AddWithValue("$att", crashedAttempt.ToString("D"));
                cmd.Parameters.AddWithValue("$sha", table.MetadataSha256);
                cmd.ExecuteNonQuery();
            }

            var metaInv = await catalog.InspectMetadataAsync(["sales", "orders"]);
            Assert.NotNull(metaInv.Activity);
            Assert.Equal(1, metaInv.Activity!.SchemaStagingAttempts);

            var stagingInv = await catalog.InspectWriteStagingAsync(
                ["sales", "orders"], crashedOp, Guid.Parse(table.Metadata.TableUuid));
            Assert.Equal(1, stagingInv.RegisteredAttempts);
            Assert.Equal(1, stagingInv.AttemptsWithFiles);
            Assert.Equal(1, stagingInv.ObservedFiles);
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    // -------------------------------------------------------------------------
    // H2: Legacy UpdateDigest ("QEngine.Iceberg.update.v1") replay compatibility
    // -------------------------------------------------------------------------

    [Fact]
    public async Task H2_UpdateReplay_AcceptsLegacyQEngineUpdateDigestOnLocalAndRest()
    {
        // Verify exact legacy digest constant
        Assert.Equal(
            Convert.ToHexStringLower(SHA256.HashData("QEngine.Iceberg.update.v1"u8)),
            IcebergLocalCatalog.LegacyUpdateDigest);

        // 1. Local catalog replay with legacy QEngine update fingerprint
        string localRoot = Directory.CreateTempSubdirectory("iceberg-legacy-update-local-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(localRoot, ["sales"]);
            catalog.CreateNamespace("sales");
            var seed = await catalog.WriteAsync(
                new(["sales", "orders"], IcebergWriteMode.Create, Guid.NewGuid(), SimpleSchemaJson),
                (_, dir, _) => StageParquet(dir, "d0.parquet", 5, new('a', 64)));
            var pred = JsonSerializer.SerializeToElement(new { op = "eq", left = new { col = "id" }, right = new { lit = 1 } });
            var asgn = JsonSerializer.SerializeToElement(new[] { new { name = "id", expr = new { lit = 2 } } });
            Guid opId = Guid.NewGuid();
            var req = new IcebergWriteRequest(["sales", "orders"], IcebergWriteMode.Overwrite, opId, "update",
                seed.TableUuid, seed.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
            var committed = await catalog.UpdateAsync(req, pred, asgn,
                (_, dir, _) => new IcebergRewriteData(StageParquet(dir, "u0.parquet", 5, IcebergLocalCatalog.UpdateDigest), 1, 0));

            // Rewrite stored fingerprint in repark_iceberg_commits to what pre-rename QEngine computed with LegacyUpdateDigest.
            string baseFp = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
            {
                ns = "sales", name = "orders", req.Mode, req.InputSchemaJson, req.ExpectedTableUuid, req.ExpectedSnapshotId,
                req.RequireExpectedSnapshot, InputSha256 = IcebergLocalCatalog.LegacyUpdateDigest
            })));
            string expectedSpecFp = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
            {
                fingerprint = baseFp, req.ExpectedSchemaId, req.ExpectedSpecId
            })));
            string legacyUpdateFp = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
            {
                fingerprint = expectedSpecFp, operation = "update", Predicate = pred, Assignments = asgn
            })));
            using (var db = new SqliteConnection($"Data Source={Path.Combine(localRoot, "catalog.db")};Pooling=False"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = "UPDATE repark_iceberg_commits SET fingerprint=$fp WHERE operation_id=$op";
                cmd.Parameters.AddWithValue("$fp", legacyUpdateFp);
                cmd.Parameters.AddWithValue("$op", opId.ToString("D"));
                Assert.Equal(1, cmd.ExecuteNonQuery());
            }

            var replayed = await catalog.UpdateAsync(req, pred, asgn,
                (_, _, _) => throw new InvalidOperationException("Must replay without restaging."), CancellationToken.None);
            Assert.True(replayed.Replayed);
            Assert.Equal(committed.SnapshotId, replayed.SnapshotId);

            // Different predicate must STILL fail with IcebergConflictException!
            var wrongPred = JsonSerializer.SerializeToElement(new { op = "eq", left = new { col = "id" }, right = new { lit = 999 } });
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                catalog.UpdateAsync(req, wrongPred, asgn,
                    (_, _, _) => throw new InvalidOperationException("Must conflict."), CancellationToken.None));
        }
        finally
        {
            Directory.Delete(localRoot, recursive: true);
        }

        // 2. REST writer replay with legacy QEngine update fingerprint
        await using var fixture = new RestPublicationFixture();
        using var restWriter = await fixture.OpenAsync();
        var restSeed = await restWriter.WriteAsync(fixture.Request(),
            (_, dir, _) => StageParquet(dir, "s.parquet", 4, RestPublicationFixture.InputDigest),
            CancellationToken.None, fixture.Digest);
        var restPred = JsonSerializer.SerializeToElement(new { op = "eq", left = new { col = "id" }, right = new { lit = 1 } });
        var restAsgn = JsonSerializer.SerializeToElement(new[] { new { name = "id", expr = new { lit = 2 } } });
        Guid restOp = Guid.NewGuid();
        var restReq = fixture.Request() with
        {
            Mode = IcebergWriteMode.Overwrite,
            OperationId = restOp,
            ExpectedSnapshotId = restSeed.SnapshotId,
            ExpectedSchemaId = 0,
            ExpectedSpecId = 0
        };
        var restCommitted = await restWriter.UpdateAsync(restReq, restPred, restAsgn,
            (_, dir, _) => new IcebergRewriteData(StageParquet(dir, "u.parquet", 4, IcebergLocalCatalog.UpdateDigest), 1, 0),
            64L << 20);

        // Compute legacy fingerprint for REST update and rewrite both journal intent and snapshot summary.
        var existingIntent = new IcebergRestJournal(readOnly: true).Read(restOp)!;
        string legacyRestFp = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            operation = "rest-row-rewrite-v1",
            target = existingIntent.Target,
            kind = IcebergRewriteKind.Update,
            restReq.Mode,
            restReq.RequireExpectedSnapshot,
            restReq.ExpectedSnapshotId,
            restReq.ExpectedSchemaId,
            restReq.ExpectedSpecId,
            restReq.InputSchemaJson,
            predicate = restPred,
            assignments = restAsgn,
            inputSha256 = IcebergLocalCatalog.LegacyUpdateDigest
        })));
        var legacyIntent = existingIntent with { Fingerprint = legacyRestFp };
        string legacyJson = JsonSerializer.Serialize(legacyIntent);
        string signedIntent = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(legacyJson))) + ":" + legacyJson;
        fixture.ExecuteJournalSql($"UPDATE publication SET intent='{signedIntent.Replace("'", "''")}' WHERE operation='{restOp:D}'");
        fixture.Mutate(meta =>
        {
            var snap = meta["snapshots"]!.AsArray().Last()!.AsObject();
            snap["summary"]!["qengine.commit-id"] = restOp.ToString("D");
            snap["summary"]!["qengine.input-sha256"] = legacyRestFp;
            snap["summary"]!.AsObject().Remove("repark.commit-id");
            snap["summary"]!.AsObject().Remove("repark.input-sha256");
        });

        var restReplayed = await restWriter.UpdateAsync(restReq, restPred, restAsgn,
            (_, _, _) => throw new InvalidOperationException("Must replay without restaging."), 64L << 20);
        Assert.True(restReplayed.Replayed);
        Assert.Equal(restCommitted.SnapshotId, restReplayed.SnapshotId);
    }

    // -------------------------------------------------------------------------
    // H3: IcebergDiskCache cold-dir concurrency, throttled TryRead,
    //     O(1) cache_meta consistency, and corrupt NULL/non-TEXT row cleanup
    // -------------------------------------------------------------------------

    [Fact]
    public async Task H3_DiskCache_ConcurrentColdDirectoryOpensSucceedWithoutSqliteBusy()
    {
        string coldDir = Path.Combine(Path.GetTempPath(), "repark-cold-open-" + Guid.NewGuid().ToString("N"));
        try
        {
            const int workers = 16;
            using var barrier = new Barrier(workers);
            var tasks = Enumerable.Range(0, workers).Select(i => Task.Factory.StartNew(() =>
            {
                Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(15)));
                using var cache = new IcebergDiskCache(coldDir, 64 * 1024);
                byte[] payload = Encoding.UTF8.GetBytes($"worker-{i:D2}-payload-bytes");
                cache.Write($"key-{i}", payload);
                Assert.True(cache.TryRead($"key-{i}", out byte[] got));
                Assert.Equal(payload, got);
            }, TaskCreationOptions.LongRunning)).ToArray();

            await Task.WhenAll(tasks);

            if (!OperatingSystem.IsWindows())
            {
                Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute,
                    File.GetUnixFileMode(coldDir));
                string dbPath = Path.Combine(coldDir, "cache_index.sqlite");
                Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(dbPath));
            }
            using var finalCache = new IcebergDiskCache(coldDir, 64 * 1024);
            Assert.Equal(workers, finalCache.GetDiskStats().Entries);
        }
        finally
        {
            if (Directory.Exists(coldDir)) Directory.Delete(coldDir, recursive: true);
        }
    }

    [Fact]
    public void H3_DiskCache_TryReadThrottlesLastAccessUpdateAndPreservesWarmDataVersion()
    {
        string dir = Path.Combine(Path.GetTempPath(), "repark-cache-throttle-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var cache = new IcebergDiskCache(dir, 64 * 1024);
            byte[] data = Encoding.UTF8.GetBytes("warm-read-throttling-payload");
            cache.Write("hot-key", data);
            string keyHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes("hot-key")));
            string dbPath = Path.Combine(dir, "cache_index.sqlite");

            using var observer = new SqliteConnection($"Data Source={dbPath};Pooling=False");
            observer.Open();
            long ReadAccessMs()
            {
                using var cmd = observer.CreateCommand();
                cmd.CommandText = "SELECT last_access_ms FROM cache_entries WHERE key_hash=$h";
                cmd.Parameters.AddWithValue("$h", keyHash);
                return Convert.ToInt64(cmd.ExecuteScalar());
            }
            long ReadDataVersion()
            {
                using var cmd = observer.CreateCommand();
                cmd.CommandText = "PRAGMA data_version;";
                return Convert.ToInt64(cmd.ExecuteScalar());
            }

            long initialAccess = ReadAccessMs();
            long initialVersion = ReadDataVersion();
            Thread.Sleep(25);

            // Warm reads inside the 60s window must NOT write SQLite or advance PRAGMA data_version.
            for (int i = 0; i < 5; i++)
            {
                Assert.True(cache.TryRead("hot-key", out byte[] got));
                Assert.Equal(data, got);
            }
            Assert.Equal(initialAccess, ReadAccessMs());
            Assert.Equal(initialVersion, ReadDataVersion());

            // Age last_access_ms beyond 60s; next TryRead MUST persist updated last_access_ms.
            long agedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 120_000;
            using (var upd = observer.CreateCommand())
            {
                upd.CommandText = "UPDATE cache_entries SET last_access_ms=$ts WHERE key_hash=$h";
                upd.Parameters.AddWithValue("$ts", agedMs);
                upd.Parameters.AddWithValue("$h", keyHash);
                upd.ExecuteNonQuery();
            }
            Assert.True(cache.TryRead("hot-key", out _));
            Assert.True(ReadAccessMs() > agedMs + 60_000);
        }
        finally
        {
            if (Directory.Exists(dir)) Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public void H3_DiskCache_CacheMetaConsistencyAndNullNonTextRowCleanup()
    {
        string dir = Path.Combine(Path.GetTempPath(), "repark-cache-meta-" + Guid.NewGuid().ToString("N"));
        try
        {
            string dbPath = Path.Combine(dir, "cache_index.sqlite");
            (int Entries, long Bytes) ReadMeta()
            {
                using var db = new SqliteConnection($"Data Source={dbPath};Pooling=False");
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = "SELECT entry_count, total_bytes FROM cache_meta WHERE id = 1;";
                using var r = cmd.ExecuteReader();
                Assert.True(r.Read());
                return (r.GetInt32(0), r.GetInt64(1));
            }

            using (var cache = new IcebergDiskCache(dir, 100))
            {
                cache.Write("k1", new byte[30]);
                Assert.Equal((1, 30L), ReadMeta());
                cache.Write("k1", new byte[40]); // overwrite same key changes size
                Assert.Equal((1, 40L), ReadMeta());
                cache.Write("k2", new byte[45]);
                Assert.Equal((2, 85L), ReadMeta());
                cache.Write("k3", new byte[40]); // triggers eviction of k1 (40) -> 85 total
                Assert.Equal((2, 85L), ReadMeta());
                cache.Remove("k2");
                Assert.Equal((1, 40L), ReadMeta());
                cache.Clear();
                Assert.Equal((0, 0L), ReadMeta());
            }

            // Simulate a legacy DB table without NOT NULL containing NULL, BLOB, and INTEGER key_hash rows.
            Directory.Delete(dir, recursive: true);
            Directory.CreateDirectory(Path.Combine(dir, "blobs"));
            using (var legacyDb = new SqliteConnection($"Data Source={dbPath};Pooling=False"))
            {
                legacyDb.Open();
                using var cmd = legacyDb.CreateCommand();
                cmd.CommandText = """
                    PRAGMA journal_mode=WAL;
                    CREATE TABLE cache_entries (
                        key_hash TEXT PRIMARY KEY,
                        size_bytes INTEGER NOT NULL,
                        sha256 TEXT NOT NULL,
                        last_access_ms INTEGER NOT NULL
                    );
                    CREATE INDEX idx_cache_lru ON cache_entries(last_access_ms);
                    INSERT INTO cache_entries VALUES (NULL, 16, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 1);
                    INSERT INTO cache_entries VALUES (X'deadbeef', 16, 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 2);
                    INSERT INTO cache_entries VALUES (12345, 16, 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 3);
                    """;
                cmd.ExecuteNonQuery();
            }

            using (var healed = new IcebergDiskCache(dir, 1024))
            {
                Assert.Equal((0, 0L, 1024L), healed.GetDiskStats());
                Assert.Equal((0, 0L), ReadMeta());
                using var verifyDb = new SqliteConnection($"Data Source={dbPath};Pooling=False");
                verifyDb.Open();
                using var countCmd = verifyDb.CreateCommand();
                countCmd.CommandText = "SELECT COUNT(*) FROM cache_entries;";
                Assert.Equal(0L, Convert.ToInt64(countCmd.ExecuteScalar()));
            }
        }
        finally
        {
            if (Directory.Exists(dir)) Directory.Delete(dir, recursive: true);
        }
    }

    // -------------------------------------------------------------------------
    // H4: ExpireSnapshotsAsync in-transaction reader pin protection &
    //     ReplaceTableAsync replay/guard/flush hardening
    // -------------------------------------------------------------------------

    [Fact]
    public async Task H4_ExpireSnapshots_PublishRejectsWhenActiveReaderPinsExpiredSnapshot()
    {
        string root = Directory.CreateTempSubdirectory("iceberg-expire-race-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["sales"]);
            catalog.CreateNamespace("sales");
            var r1 = await catalog.WriteAsync(
                new(["sales", "orders"], IcebergWriteMode.Create, Guid.NewGuid(), SimpleSchemaJson),
                (_, dir, _) => StageParquet(dir, "d1.parquet", 2, new('1', 64)));
            var r2 = await catalog.WriteAsync(
                new(["sales", "orders"], IcebergWriteMode.Overwrite, Guid.NewGuid(), SimpleSchemaJson, r1.TableUuid, r1.SnapshotId, RequireExpectedSnapshot: true),
                (_, dir, _) => StageParquet(dir, "d2.parquet", 3, new('2', 64)));
            var t2 = await catalog.LoadTableAsync(["sales", "orders"]);

            // Pin snapshot r1 on current table t2 (simulating a concurrent reader racing right before Publish!).
            await catalog.RegisterReaderAsync(["sales", "orders"],
                new(Guid.NewGuid(), r1.SnapshotId!.Value, t2.MetadataSha256));

            // Directly invoke Publish with ExpiredSnapshotIds containing the pinned snapshot r1
            // (matching the exact in-transaction guard when a reader registers between planning and Publish).
            Assert.Throws<IcebergConflictException>(() => catalog.Publish(
                new("sales", "orders", Guid.NewGuid(), new('f', 64), t2.MetadataLocation,
                    t2.MetadataLocation + ".next", t2.Metadata.TableUuid, t2.Metadata.CurrentSnapshotId, 0, "properties",
                    ExpiredSnapshotIds: [r1.SnapshotId!.Value]),
                CancellationToken.None));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task H4_ReplaceTableAsync_ReplaysWithStaleExpectedSnapshotAndValidatesStagedFiles()
    {
        string root = Directory.CreateTempSubdirectory("iceberg-replace-hardening-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["sales"]);
            catalog.CreateNamespace("sales");
            var seed = await catalog.WriteAsync(
                new(["sales", "orders"], IcebergWriteMode.Create, Guid.NewGuid(), SimpleSchemaJson),
                (_, dir, _) => StageParquet(dir, "seed.parquet", 2, new('1', 64)));

            string newSchema = """
                {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"},{"id":2,"name":"label","required":false,"type":"string"}]}
                """;
            Guid opId = Guid.NewGuid();
            string shaA = new('a', 64);
            var replaced = await catalog.ReplaceTableAsync(
                ["sales", "orders"], opId, newSchema,
                stage: (_, _, dir, _) => StageParquet(dir, "rep.parquet", 5, shaA),
                expectedTableUuid: seed.TableUuid,
                expectedSnapshotId: seed.SnapshotId);
            Assert.False(replaced.Replayed);
            Assert.Equal(5, replaced.Rows);
            Assert.NotEqual(seed.SnapshotId, replaced.SnapshotId);

            // Replaying the same operationId with the ORIGINAL (now stale!) expectedSnapshotId MUST return Replayed=true!
            var replayed = await catalog.ReplaceTableAsync(
                ["sales", "orders"], opId, newSchema,
                stage: (_, _, dir, _) => StageParquet(dir, "rep.parquet", 5, shaA),
                expectedTableUuid: seed.TableUuid,
                expectedSnapshotId: seed.SnapshotId);
            Assert.True(replayed.Replayed);
            Assert.Equal(replaced.SnapshotId, replayed.SnapshotId);

            // Replaying with different input data MUST conflict!
            await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.ReplaceTableAsync(
                ["sales", "orders"], opId, newSchema,
                stage: (_, _, dir, _) => StageParquet(dir, "rep2.parquet", 5, new('b', 64)),
                expectedTableUuid: seed.TableUuid,
                expectedSnapshotId: seed.SnapshotId));

            // Invalid staged file (mismatched FileSizeInBytes) MUST fail validation before Publish!
            await Assert.ThrowsAsync<InvalidDataException>(() => catalog.ReplaceTableAsync(
                ["sales", "orders"], Guid.NewGuid(), newSchema,
                stage: (_, _, dir, _) =>
                {
                    var staged = StageParquet(dir, "bad.parquet", 1, new('c', 64));
                    return new([staged.Files[0] with { FileSizeInBytes = staged.Files[0].FileSizeInBytes + 999 }], staged.InputSha256);
                },
                expectedTableUuid: seed.TableUuid,
                expectedSnapshotId: replaced.SnapshotId));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    // -------------------------------------------------------------------------
    // M3 & L1: Journal preserves abandoned upload plans, readOnly query_only,
    //          and architecture-aware O_DIRECTORY / O_NOFOLLOW flags
    // -------------------------------------------------------------------------

    [Fact]
    public void M3_And_L1_RestJournalRetainsAbandonedPlansReadOnlyQueryOnlyAndDurabilityArchFlags()
    {
        // L1: Verify Linux x86_64 vs Arm64 open(2) directory sync flags.
        Assert.Equal(0x10000 | 0x20000 | 0x80000, IcebergDurability.OpenDirectoryFlags(Architecture.X64));
        Assert.Equal(0x4000 | 0x8000 | 0x80000, IcebergDurability.OpenDirectoryFlags(Architecture.Arm64));

        // M3: Aged abandoned=1 upload_plan rows must NOT be auto-pruned on reopen.
        string temp = Directory.CreateTempSubdirectory("rest-journal-m3-").FullName;
        string? prior = Environment.GetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL");
        try
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", temp);
            var journal = new IcebergRestJournal();
            Guid opId = Guid.NewGuid();
            Guid attempt = Guid.NewGuid();
            string target = new('1', 64);
            string fp = new('2', 64);
            string tableUuid = Guid.NewGuid().ToString("D");
            string tableLoc = "s3://bucket/wh/ns/t";
            string manifest = tableLoc + "/metadata/m0.avro";
            var plan = new IcebergRestJournal.UploadPlan(opId, attempt, target, tableUuid, tableLoc, fp,
                [new(manifest, 10, new('a', 64))]);
            string digest = journal.RecordUploadPlan(plan);
            journal.AbandonUploadPlan(new(target, fp, manifest, new(tableUuid, 1, opId, 1, false), null, attempt, digest));

            // Backdate created_at_ms to 30 days ago.
            string dbPath = Path.Combine(temp, "iceberg-publications.db");
            long oldTs = DateTimeOffset.UtcNow.AddDays(-30).ToUnixTimeMilliseconds();
            using (var db = new SqliteConnection($"Data Source={dbPath};Pooling=False"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = "UPDATE upload_plan SET created_at_ms=$ts WHERE attempt=$att";
                cmd.Parameters.AddWithValue("$ts", oldTs);
                cmd.Parameters.AddWithValue("$att", attempt.ToString("D"));
                Assert.Equal(1, cmd.ExecuteNonQuery());
            }

            // Reopen writable journal (runs PruneAgedRows) -> abandoned upload_plan MUST still be retained!
            var reopened = new IcebergRestJournal();
            var plans = reopened.ReadUploadPlans(opId);
            Assert.Single(plans);
            Assert.True(plans[0].Abandoned);

            // Read-only journal works for Observe/Read and has query_only=ON (refuses writes).
            var roJournal = new IcebergRestJournal(readOnly: true);
            Assert.Single(roJournal.ReadUploadPlans(opId));
            Assert.Throws<SqliteException>(() => roJournal.Reject(opId));
        }
        finally
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", prior);
            Directory.Delete(temp, recursive: true);
        }
    }

    // -------------------------------------------------------------------------
    // Minimal loopback REST + Glue + S3 server for C2 CTAS tests
    // -------------------------------------------------------------------------

    private sealed class LoopbackCtasServer : IAsyncDisposable
    {
        private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("ctas-loopback-");
        private readonly HttpListener listener = new();
        private readonly Task serving;
        private readonly Dictionary<string, string?> previous;
        private readonly object gate = new();
        private readonly Dictionary<string, byte[]> s3Objects = new(StringComparer.Ordinal);
        private readonly Dictionary<string, JsonObject> restTables = new(StringComparer.Ordinal);
        private readonly Dictionary<string, (JsonObject Table, string VersionId)> glueTables = new(StringComparer.Ordinal);
        private readonly string uri;
        private readonly bool glueMode;
        internal Action<string>? BeforeS3Put { get; set; }

        internal LoopbackCtasServer(bool glueMode)
        {
            this.glueMode = glueMode;
            using var port = new TcpListener(IPAddress.Loopback, 0);
            port.Start();
            int number = ((IPEndPoint)port.LocalEndpoint).Port;
            port.Stop();
            uri = $"http://127.0.0.1:{number}/";
            string scratch = root.CreateSubdirectory("scratch").FullName;
            string journal = root.CreateSubdirectory("journal").FullName;

            Dictionary<string, string?> policy = new()
            {
                ["REPARK_ICEBERG_REST_ORIGIN"] = glueMode ? null : uri,
                ["REPARK_ICEBERG_GLUE_ORIGIN"] = glueMode ? uri : null,
                ["REPARK_ICEBERG_GLUE_CATALOG_ID"] = glueMode ? "123456789012" : null,
                ["REPARK_ICEBERG_REST_TOKEN"] = null,
                ["REPARK_ICEBERG_S3_ORIGIN"] = uri,
                ["REPARK_ICEBERG_S3_ALLOWED_LOCATIONS"] = "[\"s3://ctas-bucket/wh/\"]",
                ["REPARK_ICEBERG_SCRATCH_ROOT"] = scratch,
                ["REPARK_ICEBERG_SCRATCH_MAX_BYTES"] = null,
                ["REPARK_ICEBERG_REST_JOURNAL"] = journal,
                ["REPARK_ICEBERG_REST_WRITE_TABLE"] = null,
                ["REPARK_ICEBERG_REMOTE_CATALOG_WRITE"] = "1",
                ["AWS_ACCESS_KEY_ID"] = "SYNTHETICACCESSKEY1234",
                ["AWS_SECRET_ACCESS_KEY"] = "syntheticSecretForOfflineProtocolTests1234",
                ["AWS_SESSION_TOKEN"] = null,
                ["AWS_CREDENTIAL_EXPIRATION"] = null
            };
            previous = policy.Keys.ToDictionary(k => k, Environment.GetEnvironmentVariable);
            foreach (var (k, v) in policy) Environment.SetEnvironmentVariable(k, v);

            listener.Prefixes.Add(uri);
            listener.Start();
            serving = ServeAsync();
        }

        internal IcebergRemoteReadSettings Settings => new()
        {
            Uri = uri,
            Warehouse = glueMode ? "s3://ctas-bucket/wh" : "ctas-wh",
            GlueCatalogId = glueMode ? "123456789012" : null,
            GlueUseRest = false,
            Storage = new IcebergRemoteS3Storage
            {
                Endpoint = uri,
                Region = "us-east-1",
                AllowedLocations = ["s3://ctas-bucket/wh/"],
                ScratchDirectory = Path.Combine(root.FullName, "scratch")
            }
        };

        internal void ExecuteJournalSql(string sql)
        {
            using var db = new SqliteConnection($"Data Source={Path.Combine(root.FullName, "journal", "iceberg-publications.db")};Pooling=False");
            db.Open();
            using var cmd = db.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        private async Task ServeAsync()
        {
            while (listener.IsListening)
            {
                HttpListenerContext ctx;
                try { ctx = await listener.GetContextAsync(); }
                catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException) { break; }
                try { await HandleAsync(ctx); }
                finally { ctx.Response.Close(); }
            }
        }

        private async Task HandleAsync(HttpListenerContext ctx)
        {
            var req = ctx.Request;
            var resp = ctx.Response;
            string path = req.Url!.AbsolutePath;

            // Glue JSON-RPC target header
            string? glueTarget = req.Headers["X-Amz-Target"];
            if (glueMode && glueTarget is not null)
            {
                using var bodyReader = new StreamReader(req.InputStream, Encoding.UTF8);
                var payload = JsonNode.Parse(await bodyReader.ReadToEndAsync())!.AsObject();
                switch (glueTarget)
                {
                    case "AWSGlue.GetDatabase":
                        await WriteJsonAsync(resp, """{"Database":{"Name":"lab","LocationUri":"s3://ctas-bucket/wh/lab"}}""");
                        return;
                    case "AWSGlue.GetTable":
                    {
                        string key = payload["DatabaseName"]!.GetValue<string>() + "." + payload["Name"]!.GetValue<string>();
                        string? tableJson = null;
                        lock (gate)
                        {
                            if (glueTables.TryGetValue(key, out var entry))
                            {
                                var tbl = entry.Table.DeepClone().AsObject();
                                tbl["VersionId"] = entry.VersionId;
                                tableJson = new JsonObject { ["Table"] = tbl }.ToJsonString();
                            }
                        }
                        if (tableJson is null)
                        {
                            resp.StatusCode = 400;
                            await WriteJsonAsync(resp, """{"__type":"EntityNotFoundException","message":"Not found"}""");
                            return;
                        }
                        await WriteJsonAsync(resp, tableJson);
                        return;
                    }
                    case "AWSGlue.CreateTable":
                    {
                        string db = payload["DatabaseName"]!.GetValue<string>();
                        var input = payload["TableInput"]!.AsObject();
                        string name = input["Name"]!.GetValue<string>();
                        string key = db + "." + name;
                        bool exists;
                        lock (gate)
                        {
                            exists = glueTables.ContainsKey(key);
                            if (!exists)
                            {
                                var stored = input.DeepClone().AsObject();
                                stored["DatabaseName"] = db;
                                glueTables[key] = (stored, "1");
                            }
                        }
                        if (exists)
                        {
                            resp.StatusCode = 400;
                            await WriteJsonAsync(resp, """{"__type":"AlreadyExistsException","message":"Exists"}""");
                            return;
                        }
                        await WriteJsonAsync(resp, "{}");
                        return;
                    }
                }
            }

            // REST Catalog endpoints
            if (path == "/v1/config")
            {
                await WriteJsonAsync(resp, """
                    {"defaults":{},"overrides":{},"endpoints":[
                      "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                      "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                      "POST /v1/{prefix}/namespaces/{namespace}/tables",
                      "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                      "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}"
                    ]}
                    """);
                return;
            }
            if (path == "/v1/namespaces/lab/tables" && req.HttpMethod == "POST")
            {
                using var bodyReader = new StreamReader(req.InputStream, Encoding.UTF8);
                var body = JsonNode.Parse(await bodyReader.ReadToEndAsync())!.AsObject();
                string name = body["name"]!.GetValue<string>();
                string tableLoc = $"s3://ctas-bucket/wh/lab/{name}";
                string metaLoc = $"{tableLoc}/metadata/00000-{Guid.NewGuid():N}.metadata.json";
                var meta = JsonNode.Parse($$"""
                    {"format-version":2,"table-uuid":"{{Guid.NewGuid():D}}","location":"{{tableLoc}}","last-sequence-number":0,
                    "last-updated-ms":1700000000000,"last-column-id":1,"current-schema-id":0,
                    "schemas":[{{SimpleSchemaJson}}],
                    "partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
                    "sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"properties":{},
                    "snapshots":[],"snapshot-log":[],"refs":{} }
                    """)!.AsObject();
                string? createdJson = null;
                lock (gate)
                {
                    if (!restTables.ContainsKey(name))
                    {
                        s3Objects[new Uri(metaLoc).AbsolutePath] = Encoding.UTF8.GetBytes(meta.ToJsonString());
                        var env = new JsonObject { ["metadata-location"] = metaLoc, ["metadata"] = meta };
                        restTables[name] = env;
                        createdJson = env.ToJsonString();
                    }
                }
                if (createdJson is null)
                {
                    resp.StatusCode = 409;
                    await WriteJsonAsync(resp, "{}");
                    return;
                }
                await WriteJsonAsync(resp, createdJson);
                return;
            }
            if (path.StartsWith("/v1/namespaces/lab/tables/", StringComparison.Ordinal))
            {
                string name = path["/v1/namespaces/lab/tables/".Length..];
                if (req.HttpMethod == "HEAD" || req.HttpMethod == "GET")
                {
                    lock (gate)
                    {
                        if (!restTables.TryGetValue(name, out var env)) { resp.StatusCode = 404; return; }
                        if (req.HttpMethod == "HEAD") { resp.StatusCode = 204; return; }
                        byte[] bytes = Encoding.UTF8.GetBytes(env.ToJsonString());
                        resp.ContentType = "application/json";
                        resp.ContentLength64 = bytes.Length;
                        resp.OutputStream.Write(bytes);
                        return;
                    }
                }
                if (req.HttpMethod == "POST")
                {
                    using var bodyReader = new StreamReader(req.InputStream, Encoding.UTF8);
                    var body = JsonNode.Parse(await bodyReader.ReadToEndAsync())!.AsObject();
                    lock (gate)
                    {
                        if (!restTables.TryGetValue(name, out var env)) { resp.StatusCode = 404; return; }
                        var meta = env["metadata"]!.AsObject();
                        var snap = body["updates"]![0]!["snapshot"]!.DeepClone();
                        meta["snapshots"]!.AsArray().Add(snap);
                        long snapId = snap["snapshot-id"]!.GetValue<long>();
                        meta["current-snapshot-id"] = snapId;
                        meta["last-sequence-number"] = snap["sequence-number"]!.DeepClone();
                        meta["last-updated-ms"] = snap["timestamp-ms"]!.DeepClone();
                        meta["refs"]!["main"] = new JsonObject { ["snapshot-id"] = snapId, ["type"] = "branch" };
                        meta["snapshot-log"]!.AsArray().Add(new JsonObject { ["snapshot-id"] = snapId, ["timestamp-ms"] = snap["timestamp-ms"]!.DeepClone() });
                        string newMetaLoc = $"{meta["location"]!.GetValue<string>()}/metadata/{Guid.NewGuid():N}.metadata.json";
                        s3Objects[new Uri(newMetaLoc).AbsolutePath] = Encoding.UTF8.GetBytes(meta.ToJsonString());
                        env["metadata-location"] = newMetaLoc;
                        byte[] bytes = Encoding.UTF8.GetBytes(env.ToJsonString());
                        resp.ContentType = "application/json";
                        resp.ContentLength64 = bytes.Length;
                        resp.OutputStream.Write(bytes);
                        return;
                    }
                }
                if (req.HttpMethod == "DELETE")
                {
                    lock (gate) restTables.Remove(name);
                    resp.StatusCode = 204;
                    return;
                }
            }

            // S3 object endpoints (/ctas-bucket/...)
            if (path.StartsWith("/ctas-bucket/", StringComparison.Ordinal))
            {
                string keyPath = path["/ctas-bucket".Length..];
                if (req.HttpMethod == "PUT")
                {
                    using var ms = new MemoryStream();
                    await req.InputStream.CopyToAsync(ms);
                    string s3Uri = "s3://ctas-bucket" + keyPath;
                    BeforeS3Put?.Invoke(s3Uri);
                    lock (gate) s3Objects[keyPath] = ms.ToArray();
                    resp.Headers["ETag"] = "\"ctas-etag\"";
                    resp.ContentLength64 = 0;
                    return;
                }
                byte[] data;
                lock (gate)
                {
                    if (!s3Objects.TryGetValue(keyPath, out data!)) { resp.StatusCode = 404; return; }
                }
                resp.Headers["ETag"] = "\"ctas-etag\"";
                resp.Headers["x-amz-version-id"] = "v1";
                if (req.HttpMethod == "HEAD") { resp.ContentLength64 = data.Length; return; }
                if (req.Headers["Range"] is { } range)
                {
                    string[] parts = range["bytes=".Length..].Split('-');
                    int start = int.Parse(parts[0], System.Globalization.CultureInfo.InvariantCulture);
                    int end = int.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture);
                    byte[] slice = data[start..(end + 1)];
                    resp.StatusCode = 206;
                    resp.Headers["Content-Range"] = $"bytes {start}-{end}/{data.Length}";
                    resp.ContentLength64 = slice.Length;
                    await resp.OutputStream.WriteAsync(slice);
                    return;
                }
                resp.ContentLength64 = data.Length;
                await resp.OutputStream.WriteAsync(data);
                return;
            }

            resp.StatusCode = 404;
        }

        private static async Task WriteJsonAsync(HttpListenerResponse resp, string json)
        {
            byte[] bytes = Encoding.UTF8.GetBytes(json);
            resp.ContentType = "application/json";
            resp.ContentLength64 = bytes.Length;
            await resp.OutputStream.WriteAsync(bytes);
        }

        public async ValueTask DisposeAsync()
        {
            listener.Stop();
            listener.Close();
            try { await serving; }
            finally
            {
                foreach (var (k, v) in previous) Environment.SetEnvironmentVariable(k, v);
                root.Delete(recursive: true);
            }
        }
    }
}
