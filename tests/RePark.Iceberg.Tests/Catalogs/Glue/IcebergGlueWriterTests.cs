using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using RePark.Iceberg;
using Xunit;

namespace RePark.Iceberg.Tests.Catalogs.Glue;

[Collection("Remote S3 settings")]
public sealed class IcebergGlueWriterTests
{
    private const string Account = "123456789012";
    private const string TableUuid = "44444444-4444-4444-4444-444444444444";
    private const string TableLocation = "s3://warehouse/sales/events";
    private static readonly DateTimeOffset Now = new(2026, 12, 17, 19, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task GlueWriterPublishesConditionallyReconcilesLostAckAndRejectsConflict()
    {
        string temp = Directory.CreateTempSubdirectory("glue-writer-").FullName;
        string journalDir = Path.Combine(temp, "journal");
        string scratchDir = Path.Combine(temp, "scratch");
        Directory.CreateDirectory(journalDir);
        Directory.CreateDirectory(scratchDir);
        string? priorJournal = Environment.GetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL");
        try
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", journalDir);
            var s3Store = new Dictionary<string, byte[]>(StringComparer.Ordinal);
            int s3Puts = 0;
            bool dropNextUpdateReply = false;
            var glueHandler = new GlueTestHandler(Account, () =>
            {
                if (!dropNextUpdateReply) return false;
                dropNextUpdateReply = false;
                return true;
            });

            using var s3Http = new HttpClient(new S3TestHandler(s3Store, () => s3Puts++));
            using var s3 = new IcebergS3FileIO(s3Http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "sales/")], new FixedCreds(), new(scratchDir) { Clock = new FixedClock() });
            using var glueHttp = new HttpClient(glueHandler);
            using var glue = IcebergGlueCatalog.Connect(glueHttp, s3, new FixedCreds(),
                new("us-east-1", Account) { Clock = new FixedClock(), MaxRetries = 0 });

            await glue.CreateDatabaseAsync("sales");
            var initial = SampleMetadata(TableUuid, TableLocation);
            await glue.CreateTableAsync(["sales", "events"], initial, TableLocation + "/metadata/v1.metadata.json", s3);

            using var writer = IcebergGlueWriter.Open(glue, s3, ["sales", "events"], TableUuid, TableLocation);
            Guid op1 = Guid.NewGuid();
            var r1 = await writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, op1, "{}", ExpectedTableUuid: TableUuid),
                (schema, dataDir, ct) => StageFile(dataDir, 10, "a".PadRight(64, 'a')));
            Assert.False(r1.Replayed);
            Assert.Equal(10, r1.Rows);
            Assert.NotNull(r1.SnapshotId);

            // Simulate lost UpdateTable acknowledgement after Glue actually committed version 3.
            dropNextUpdateReply = true;
            Guid op2 = Guid.NewGuid();
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, op2, "{}", ExpectedTableUuid: TableUuid),
                    (schema, dataDir, ct) => StageFile(dataDir, 5, "b".PadRight(64, 'b'))));
            int putsAfterDrop = s3Puts;
            var reconciled = await writer.ReconcileAsync(op2);
            Assert.NotNull(reconciled);
            Assert.True(reconciled!.Replayed);
            Assert.Equal(5, reconciled.Rows);
            Assert.Equal(putsAfterDrop, s3Puts);

            // Force a pinned concurrent modification conflict; subsequent retry must stay rejected with zero uploads.
            glueHandler.ForceNextConflict = true;
            Guid op3 = Guid.NewGuid();
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, op3, "{}", ExpectedTableUuid: TableUuid,
                        ExpectedSnapshotId: reconciled.SnapshotId, RequireExpectedSnapshot: true),
                    (schema, dataDir, ct) => StageFile(dataDir, 3, "c".PadRight(64, 'c'))));
            int putsAfterConflict = s3Puts;
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, op3, "{}", ExpectedTableUuid: TableUuid,
                        ExpectedSnapshotId: reconciled.SnapshotId, RequireExpectedSnapshot: true),
                    (schema, dataDir, ct) => StageFile(dataDir, 3, "c".PadRight(64, 'c'))));
            Assert.Equal(putsAfterConflict, s3Puts);
        }
        finally
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", priorJournal);
            Directory.Delete(temp, recursive: true);
        }
    }

    [Fact]
    public async Task GlueWriterSupportsUpdateRewriteAndSqlMergeWithCasAndReplay()
    {
        string temp = Directory.CreateTempSubdirectory("glue-mut-").FullName;
        string journalDir = Path.Combine(temp, "journal");
        string scratchDir = Path.Combine(temp, "scratch");
        Directory.CreateDirectory(journalDir);
        Directory.CreateDirectory(scratchDir);
        string? priorJournal = Environment.GetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL");
        try
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", journalDir);
            var s3Store = new Dictionary<string, byte[]>(StringComparer.Ordinal);
            bool dropNextUpdateReply = false;
            var glueHandler = new GlueTestHandler(Account, () =>
            {
                if (!dropNextUpdateReply) return false;
                dropNextUpdateReply = false;
                return true;
            });

            using var s3Http = new HttpClient(new S3TestHandler(s3Store, () => { }));
            using var s3 = new IcebergS3FileIO(s3Http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "sales/")], new FixedCreds(), new(scratchDir) { Clock = new FixedClock() });
            using var glueHttp = new HttpClient(glueHandler);
            using var glue = IcebergGlueCatalog.Connect(glueHttp, s3, new FixedCreds(),
                new("us-east-1", Account) { Clock = new FixedClock(), MaxRetries = 0 });

            await glue.CreateDatabaseAsync("sales");
            var initial = SampleMetadata(TableUuid, TableLocation);
            await glue.CreateTableAsync(["sales", "events"], initial, TableLocation + "/metadata/v1.metadata.json", s3);

            using var writer = IcebergGlueWriter.Open(glue, s3, ["sales", "events"], TableUuid, TableLocation);
            var seed = await writer.WriteAsync(
                new(["sales", "events"], IcebergWriteMode.Append, Guid.NewGuid(), "{}", ExpectedTableUuid: TableUuid),
                (schema, dataDir, ct) => StageFile(dataDir, 10, "a".PadRight(64, 'a')));
            Assert.NotNull(seed.SnapshotId);

            // UPDATE with lost ack + replay reconciliation
            var pred = JsonSerializer.SerializeToElement(new { op = "eq", left = new { col = "id" }, right = new { lit = 1 } });
            var asgn = JsonSerializer.SerializeToElement(new[] { new { name = "id", expr = new { lit = 2 } } });
            Guid updateOp = Guid.NewGuid();
            dropNextUpdateReply = true;
            var updateReq = new IcebergWriteRequest(["sales", "events"], IcebergWriteMode.Overwrite, updateOp, "update",
                TableUuid, seed.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
                writer.UpdateAsync(updateReq, pred, asgn,
                    (tbl, dataDir, ct) => new IcebergRewriteData(StageFile(dataDir, 10, IcebergLocalCatalog.UpdateDigest), 1, 0),
                    64L << 20));
            var replayedUpdate = await writer.UpdateAsync(updateReq, pred, asgn,
                (_, _, _) => throw new InvalidOperationException("Replayed update must not restage."), 64L << 20);
            Assert.True(replayedUpdate.Replayed);
            Assert.Equal(1, replayedUpdate.Rows);

            // SQL MERGE with VersionId CAS conflict rejection
            var intent = JsonSerializer.SerializeToElement(new { clause = new { bound = 1 }, pins = Array.Empty<object>() });
            glueHandler.ForceNextConflict = true;
            Guid mergeOp = Guid.NewGuid();
            var mergeReq = new IcebergWriteRequest(["sales", "events"], IcebergWriteMode.Overwrite, mergeOp, "{}",
                TableUuid, replayedUpdate.SnapshotId, RequireExpectedSnapshot: true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                writer.SqlMergeAsync(mergeReq, intent,
                    (tbl, dataDir, ct) => new IcebergRewriteData(StageFile(dataDir, 12, "b".PadRight(64, 'b')), 1, 2) { UpdatedRows = 1 },
                    _ => "b".PadRight(64, 'b'), new IcebergMergeOptions()));

            // Clean SQL MERGE succeeds and updates row counts
            Guid mergeOp2 = Guid.NewGuid();
            var mergeReceipt = await writer.SqlMergeAsync(mergeReq with { OperationId = mergeOp2 }, intent,
                (tbl, dataDir, ct) => new IcebergRewriteData(StageFile(dataDir, 12, "b".PadRight(64, 'b')), 1, 2) { UpdatedRows = 1 },
                _ => "b".PadRight(64, 'b'), new IcebergMergeOptions());
            Assert.False(mergeReceipt.Replayed);
            Assert.Equal(2, mergeReceipt.Inserted);
            Assert.Equal(1, mergeReceipt.Updated);
            Assert.Equal(0, mergeReceipt.Deleted);
            Assert.Equal(3, mergeReceipt.Rows);
        }
        finally
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", priorJournal);
            Directory.Delete(temp, recursive: true);
        }
    }

    [Fact]
    public void RemoteFactoryValidatesS3TablesOriginArnAndRegionPolicy()
    {
        string scratch = Directory.CreateTempSubdirectory("s3tables-policy-").FullName;
        const string arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/prod-tables";
        Dictionary<string, string?> env = new()
        {
            ["REPARK_ICEBERG_S3TABLES_ORIGIN"] = "http://127.0.0.1:4000/",
            ["REPARK_ICEBERG_S3TABLES_BUCKET_ARN"] = arn,
            ["REPARK_ICEBERG_S3_ORIGIN"] = "http://127.0.0.1:4001/",
            ["REPARK_ICEBERG_S3_ALLOWED_LOCATIONS"] = "[\"s3://managed-bucket/table/\"]",
            ["REPARK_ICEBERG_SCRATCH_ROOT"] = scratch
        };
        var previous = env.Keys.ToDictionary(k => k, Environment.GetEnvironmentVariable);
        try
        {
            foreach (var (k, v) in env) Environment.SetEnvironmentVariable(k, v);
            var valid = new IcebergRemoteReadSettings
            {
                Uri = "http://127.0.0.1:4000/iceberg/",
                S3TableBucketArn = arn,
                RequestVendedCredentials = true,
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "http://127.0.0.1:4001/",
                    Region = "us-east-1",
                    AllowedLocations = ["s3://managed-bucket/table/"],
                    ScratchDirectory = scratch
                }
            };
            using (var ctx = IcebergRemoteReadFactory.Open(valid)) Assert.NotNull(ctx.Files);

            // Wrong region must fail policy check.
            var wrongRegion = valid with
            {
                Storage = ((IcebergRemoteS3Storage)valid.Storage) with { Region = "us-west-2" }
            };
            Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(wrongRegion));

            // Wrong table bucket ARN must fail policy check.
            var wrongArn = valid with { S3TableBucketArn = "arn:aws:s3tables:us-east-1:123456789012:bucket/other-bucket" };
            Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(wrongArn));

            // OpenS3TablesControlPlane must enforce trusted ARN, region, and catalog policy.
            using (var ctx = IcebergRemoteReadFactory.Open(valid))
            {
                using (var cp = ctx.OpenS3TablesControlPlane()) Assert.Equal(arn, cp.TableBucket.Arn);
                Assert.Throws<UnauthorizedAccessException>(() =>
                    ctx.OpenS3TablesControlPlane("arn:aws:s3tables:us-east-1:123456789012:bucket/other-bucket"));
                Environment.SetEnvironmentVariable("REPARK_ICEBERG_S3TABLES_BUCKET_ARN",
                    "arn:aws:s3tables:us-east-1:123456789012:bucket/rotated-bucket");
                Assert.Throws<UnauthorizedAccessException>(() => ctx.OpenS3TablesControlPlane());
                Environment.SetEnvironmentVariable("REPARK_ICEBERG_S3TABLES_BUCKET_ARN", arn);
            }

            // RequireAllowedS3Location enforces REPARK_ICEBERG_S3_ALLOWED_LOCATIONS.
            IcebergRemoteReadFactory.RequireAllowedS3Location("s3://managed-bucket/table/sub", (IcebergRemoteS3Storage)valid.Storage);
            Assert.Throws<UnauthorizedAccessException>(() =>
                IcebergRemoteReadFactory.RequireAllowedS3Location("s3://managed-bucket/other/sub", (IcebergRemoteS3Storage)valid.Storage));
            Assert.Throws<UnauthorizedAccessException>(() =>
                IcebergRemoteReadFactory.RequireAllowedS3Location("s3://managed-bucket/table/../other/", (IcebergRemoteS3Storage)valid.Storage));
        }
        finally
        {
            foreach (var (k, v) in previous) Environment.SetEnvironmentVariable(k, v);
            Directory.Delete(scratch, recursive: true);
        }
    }

    [Fact]
    public async Task GlueWriterChecksIntentBeforeLoadAndEnforcesTableVersionIdAndStagedInvariants()
    {
        string temp = Directory.CreateTempSubdirectory("glue-writer-inv-").FullName;
        string journalDir = Path.Combine(temp, "journal");
        string scratchDir = Path.Combine(temp, "scratch");
        Directory.CreateDirectory(journalDir);
        Directory.CreateDirectory(scratchDir);
        string? priorJournal = Environment.GetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL");
        try
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", journalDir);
            var s3Store = new Dictionary<string, byte[]>(StringComparer.Ordinal);
            int s3Puts = 0;
            bool dropUpdate = false;
            var glueHandler = new GlueTestHandler(Account, () =>
            {
                if (!dropUpdate) return false;
                dropUpdate = false;
                return true;
            });

            using var s3Http = new HttpClient(new S3TestHandler(s3Store, () => s3Puts++));
            using var s3 = new IcebergS3FileIO(s3Http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "sales/")], new FixedCreds(), new(scratchDir) { Clock = new FixedClock() });
            using var glueHttp = new HttpClient(glueHandler);
            using var glue = IcebergGlueCatalog.Connect(glueHttp, s3, new FixedCreds(),
                new("us-east-1", Account) { Clock = new FixedClock(), MaxRetries = 0 });

            await glue.CreateDatabaseAsync("sales");
            await glue.CreateTableAsync(["sales", "events"], SampleMetadata(TableUuid, TableLocation), TableLocation + "/metadata/v1.metadata.json", s3);
            using var writer = IcebergGlueWriter.Open(glue, s3, ["sales", "events"], TableUuid, TableLocation);

            // 1. Existing intent + GetTable failure wraps in IcebergCommitUnknownException without calling stage.
            dropUpdate = true;
            Guid opLost = Guid.NewGuid();
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, opLost, "{}", ExpectedTableUuid: TableUuid),
                    (schema, dataDir, ct) => StageFile(dataDir, 2, new string('a', 64))));
            glueHandler.FailNextGetTable = true;
            bool stageCalled = false;
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, opLost, "{}", ExpectedTableUuid: TableUuid),
                    (schema, dataDir, ct) => { stageCalled = true; return StageFile(dataDir, 2, new string('a', 64)); }));
            Assert.False(stageCalled);

            // 2. Invalid InputSha256 and invalid staged file format fail before S3 uploads.
            int putsBefore = s3Puts;
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, Guid.NewGuid(), "{}", ExpectedTableUuid: TableUuid),
                    (schema, dataDir, ct) => StageFile(dataDir, 1, "not-64-hex")));
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, Guid.NewGuid(), "{}", ExpectedTableUuid: TableUuid),
                    (schema, dataDir, ct) =>
                    {
                        var staged = StageFile(dataDir, 1, new string('d', 64));
                        return new([staged.Files[0] with { FileFormat = "ORC" }], staged.InputSha256);
                    }));
            Assert.Equal(putsBefore, s3Puts);

            // 3. Missing VersionId fails before stage or S3 uploads.
            glueHandler.OmitVersionId = true;
            stageCalled = false;
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                writer.WriteAsync(new(["sales", "events"], IcebergWriteMode.Append, Guid.NewGuid(), "{}", ExpectedTableUuid: TableUuid),
                    (schema, dataDir, ct) => { stageCalled = true; return StageFile(dataDir, 1, new string('e', 64)); }));
            Assert.False(stageCalled);
            Assert.Equal(putsBefore, s3Puts);
            glueHandler.OmitVersionId = false;

            // 4. Partitioned table writes succeed when staged files match the active partition spec.
            const string partUuid = "77777777-7777-7777-7777-777777777777";
            const string partLoc = "s3://warehouse/sales/partitioned";
            var partitionedMeta = IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(new JsonObject
            {
                ["format-version"] = 2,
                ["table-uuid"] = partUuid,
                ["location"] = partLoc,
                ["last-sequence-number"] = 0,
                ["last-updated-ms"] = 1700000000000,
                ["last-column-id"] = 1,
                ["schemas"] = new JsonArray(new JsonObject
                {
                    ["type"] = "struct", ["schema-id"] = 0,
                    ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
                }),
                ["current-schema-id"] = 0,
                ["partition-specs"] = new JsonArray(new JsonObject
                {
                    ["spec-id"] = 0,
                    ["fields"] = new JsonArray(new JsonObject { ["source-id"] = 1, ["field-id"] = 1000, ["name"] = "id_part", ["transform"] = "identity" })
                }),
                ["default-spec-id"] = 0, ["last-partition-id"] = 1000,
                ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-sort-order-id"] = 0, ["properties"] = new JsonObject()
            }));
            await glue.CreateTableAsync(["sales", "partitioned"], partitionedMeta, partLoc + "/metadata/v1.metadata.json", s3);
            using var partWriter = IcebergGlueWriter.Open(glue, s3, ["sales", "partitioned"], partUuid, partLoc);
            var partReceipt = await partWriter.WriteAsync(
                new(["sales", "partitioned"], IcebergWriteMode.Append, Guid.NewGuid(), "{}", ExpectedTableUuid: partUuid),
                (schema, spec, dataDir, ct) =>
                {
                    var staged = StageFile(dataDir, 2, new string('f', 64));
                    var pf = staged.Files[0] with
                    {
                        Partition = new Dictionary<int, object?> { [1000] = 42L }.AsReadOnly(),
                        PartitionFieldNames = new Dictionary<int, string> { [1000] = "id_part" }.AsReadOnly()
                    };
                    return new([pf], staged.InputSha256);
                });
            Assert.Equal(2, partReceipt.Rows);

            // 5. Encrypted table still fails table-invariant validation before stage or S3 uploads.
            const string encUuid = "88888888-8888-8888-8888-888888888888";
            const string encLoc = "s3://warehouse/sales/encrypted";
            var encMeta = IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(new JsonObject
            {
                ["format-version"] = 2,
                ["table-uuid"] = encUuid,
                ["location"] = encLoc,
                ["last-sequence-number"] = 0,
                ["last-updated-ms"] = 1700000000000,
                ["last-column-id"] = 1,
                ["schemas"] = new JsonArray(new JsonObject
                {
                    ["type"] = "struct", ["schema-id"] = 0,
                    ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
                }),
                ["current-schema-id"] = 0,
                ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-spec-id"] = 0, ["last-partition-id"] = 999,
                ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-sort-order-id"] = 0,
                ["properties"] = new JsonObject { ["encryption.key-id"] = "kms-test" }
            }));
            await glue.CreateTableAsync(["sales", "encrypted"], encMeta, encLoc + "/metadata/v1.metadata.json", s3);
            using var encWriter = IcebergGlueWriter.Open(glue, s3, ["sales", "encrypted"], encUuid, encLoc);
            putsBefore = s3Puts;
            stageCalled = false;
            await Assert.ThrowsAsync<NotSupportedException>(() =>
                encWriter.WriteAsync(new(["sales", "encrypted"], IcebergWriteMode.Append, Guid.NewGuid(), "{}", ExpectedTableUuid: encUuid),
                    (schema, dataDir, ct) => { stageCalled = true; return StageFile(dataDir, 1, new string('e', 64)); }));
            Assert.False(stageCalled);
            Assert.Equal(putsBefore, s3Puts);
        }
        finally
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", priorJournal);
            Directory.Delete(temp, recursive: true);
        }
    }

    [Fact]
    public async Task ReadOnlyJournalFailsClosedWhenMissingAndGlueReconcilesMetadataOpCreate()
    {
        string temp = Directory.CreateTempSubdirectory("glue-journal-ro-").FullName;
        string journalDir = Path.Combine(temp, "journal");
        string scratchDir = Path.Combine(temp, "scratch");
        Directory.CreateDirectory(journalDir);
        Directory.CreateDirectory(scratchDir);
        string? priorJournal = Environment.GetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL");
        try
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", journalDir);
            var roJournal = new IcebergRestJournal(readOnly: true);
            Guid unknownOp = Guid.NewGuid();
            Assert.Throws<Microsoft.Data.Sqlite.SqliteException>(() => roJournal.Read(unknownOp));
            Assert.Throws<Microsoft.Data.Sqlite.SqliteException>(() => roJournal.TryReadMetadataOpByOperation(unknownOp));
            Assert.Throws<Microsoft.Data.Sqlite.SqliteException>(() => roJournal.Observe(unknownOp));
            Assert.False(File.Exists(Path.Combine(journalDir, "iceberg-publications.db")));

            var rwJournal = new IcebergRestJournal(readOnly: false);
            Assert.Null(roJournal.Read(unknownOp));
            Assert.Null(roJournal.TryReadMetadataOp(unknownOp, "fp"));
            Assert.Null(roJournal.TryReadMetadataOpByOperation(unknownOp));
            var emptyObs = roJournal.Observe(unknownOp);
            Assert.Null(emptyObs.Publication);
            Assert.False(emptyObs.Rejected);
            Assert.Empty(emptyObs.Plans);

            var s3Store = new Dictionary<string, byte[]>(StringComparer.Ordinal);
            var glueHandler = new GlueTestHandler(Account, () => false);
            using var s3Http = new HttpClient(new S3TestHandler(s3Store, () => { }));
            using var s3 = new IcebergS3FileIO(s3Http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "sales/")], new FixedCreds(), new(scratchDir) { Clock = new FixedClock() });
            using var glueHttp = new HttpClient(glueHandler);
            using var glue = IcebergGlueCatalog.Connect(glueHttp, s3, new FixedCreds(),
                new("us-east-1", Account) { Clock = new FixedClock(), MaxRetries = 0 });

            await glue.CreateDatabaseAsync("sales");
            await glue.CreateTableAsync(["sales", "events"], SampleMetadata(TableUuid, TableLocation),
                TableLocation + "/metadata/v1.metadata.json", s3);

            Guid ctasOp = Guid.NewGuid();
            var expected = new IcebergWriteReceipt(TableUuid, 42L, ctasOp, 7, false);
            rwJournal.RecordMetadataOp(ctasOp, "ctas-fp", expected);

            using var writer = IcebergGlueWriter.Open(glue, s3, ["sales", "events"], TableUuid, TableLocation);
            Assert.Null(await writer.ReconcileAsync(unknownOp));
            var reconciled = await writer.ReconcileAsync(ctasOp);
            Assert.NotNull(reconciled);
            Assert.True(reconciled!.Replayed);
            Assert.Equal(ctasOp, reconciled.OperationId);
            Assert.Equal(TableUuid, reconciled.TableUuid);
            Assert.Equal(42L, reconciled.SnapshotId);
            Assert.Equal(7, reconciled.Rows);
        }
        finally
        {
            Environment.SetEnvironmentVariable("REPARK_ICEBERG_REST_JOURNAL", priorJournal);
            Directory.Delete(temp, recursive: true);
        }
    }

    private static IcebergStagedData StageFile(string dataDir, long rows, string inputSha)
    {
        string path = Path.Combine(dataDir, Guid.NewGuid().ToString("N") + ".parquet");
        byte[] content = "PAR1fake-parquet-payloadPAR1"u8.ToArray();
        File.WriteAllBytes(path, content);
        var file = new IcebergDataFile
        {
            Content = IcebergFileContent.Data,
            FilePath = new Uri(path).AbsoluteUri,
            FileFormat = "PARQUET",
            Partition = new Dictionary<int, object?>().AsReadOnly(),
            RecordCount = rows,
            FileSizeInBytes = content.Length
        };
        return new([file], inputSha);
    }

    private static IcebergTableMetadata SampleMetadata(string uuid, string location) =>
        IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(new JsonObject
        {
            ["format-version"] = 2,
            ["table-uuid"] = uuid,
            ["location"] = location,
            ["last-sequence-number"] = 0,
            ["last-updated-ms"] = 1700000000000,
            ["last-column-id"] = 1,
            ["schemas"] = new JsonArray(new JsonObject
            {
                ["type"] = "struct", ["schema-id"] = 0,
                ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
            }),
            ["current-schema-id"] = 0,
            ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
            ["default-spec-id"] = 0, ["last-partition-id"] = 999,
            ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
            ["default-sort-order-id"] = 0, ["properties"] = new JsonObject()
        }));

    private sealed class FixedClock : TimeProvider { public override DateTimeOffset GetUtcNow() => Now; }
    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAGLUE", "glue-secret", "glue-tok", Now.AddHours(1)));
    }

    private sealed class S3TestHandler(Dictionary<string, byte[]> objects, Action onPut) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            string key = request.RequestUri!.AbsolutePath.TrimStart('/');
            if (request.Method == HttpMethod.Put)
            {
                onPut();
                if (request.Headers.IfNoneMatch.ToString() == "*" && objects.ContainsKey(key))
                    return Resp(request, HttpStatusCode.PreconditionFailed, []);
                byte[] body = await request.Content!.ReadAsByteArrayAsync(ct);
                objects[key] = body;
                var ok = Resp(request, HttpStatusCode.OK, []);
                ok.Headers.ETag = new EntityTagHeaderValue($"\"{Convert.ToHexStringLower(SHA256.HashData(body))[..16]}\"");
                return ok;
            }
            if (!objects.TryGetValue(key, out byte[]? data)) return Resp(request, HttpStatusCode.NotFound, []);
            string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(data))[..16]}\"";
            if (request.Method == HttpMethod.Head)
            {
                var head = Resp(request, HttpStatusCode.OK, []);
                head.Content.Headers.ContentLength = data.Length;
                head.Headers.ETag = new EntityTagHeaderValue(etag);
                return head;
            }
            var range = request.Headers.Range!.Ranges.Single();
            int from = (int)range.From!.Value, to = (int)range.To!.Value;
            byte[] slice = data[from..(to + 1)];
            var part = Resp(request, HttpStatusCode.PartialContent, slice);
            part.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, data.Length);
            part.Content.Headers.ContentLength = slice.Length;
            part.Headers.ETag = new EntityTagHeaderValue(etag);
            return part;
        }
        private static HttpResponseMessage Resp(HttpRequestMessage req, HttpStatusCode status, byte[] body) =>
            new(status) { RequestMessage = req, Content = new ByteArrayContent(body) };
    }

    private sealed class GlueTestHandler(string account, Func<bool> dropReplyAfterCommit) : HttpMessageHandler
    {
        private readonly HashSet<string> dbs = new(StringComparer.Ordinal);
        private readonly Dictionary<(string Db, string Name), List<JsonObject>> tables = new();
        public bool ForceNextConflict { get; set; }
        public bool FailNextGetTable { get; set; }
        public bool OmitVersionId { get; set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            string target = request.Headers.GetValues("X-Amz-Target").Single();
            var body = JsonNode.Parse(await request.Content!.ReadAsStringAsync(ct))!.AsObject();
            switch (target)
            {
                case "AWSGlue.CreateDatabase":
                    dbs.Add(body["DatabaseInput"]!["Name"]!.GetValue<string>());
                    return Ok(request, "{}");
                case "AWSGlue.CreateTable":
                {
                    string db = body["DatabaseName"]!.GetValue<string>();
                    var input = (JsonObject)body["TableInput"]!.DeepClone();
                    input["CatalogId"] = account; input["DatabaseName"] = db; input["VersionId"] = "1";
                    tables[(db, input["Name"]!.GetValue<string>())] = [input];
                    return Ok(request, "{}");
                }
                case "AWSGlue.GetTable":
                {
                    if (FailNextGetTable) { FailNextGetTable = false; throw new IOException("Simulated GetTable failure."); }
                    var key = (body["DatabaseName"]!.GetValue<string>(), body["Name"]!.GetValue<string>());
                    if (!tables.TryGetValue(key, out var list)) return Err(request, "EntityNotFoundException");
                    var tableObj = (JsonObject)list[^1].DeepClone();
                    if (OmitVersionId) tableObj.Remove("VersionId");
                    return Ok(request, new JsonObject { ["Table"] = tableObj }.ToJsonString());
                }
                case "AWSGlue.UpdateTable":
                {
                    if (ForceNextConflict) { ForceNextConflict = false; return Err(request, "ConcurrentModificationException"); }
                    var input = (JsonObject)body["TableInput"]!.DeepClone();
                    var key = (body["DatabaseName"]!.GetValue<string>(), input["Name"]!.GetValue<string>());
                    var list = tables[key];
                    if (body["VersionId"]?.GetValue<string>() != list[^1]["VersionId"]!.GetValue<string>())
                        return Err(request, "ConcurrentModificationException");
                    input["CatalogId"] = account; input["DatabaseName"] = key.Item1; input["VersionId"] = (list.Count + 1).ToString();
                    list.Add(input);
                    if (dropReplyAfterCommit()) throw new IOException("Simulated network drop after Glue commit.");
                    return Ok(request, "{}");
                }
                default:
                    throw new InvalidOperationException(target);
            }
        }
        private static HttpResponseMessage Ok(HttpRequestMessage req, string json) =>
            new(HttpStatusCode.OK) { RequestMessage = req, Content = new StringContent(json, Encoding.UTF8, "application/x-amz-json-1.1") };
        private static HttpResponseMessage Err(HttpRequestMessage req, string type) =>
            new(HttpStatusCode.BadRequest) { RequestMessage = req, Content = new StringContent($"{{\"__type\":\"com.amazonaws.glue#{type}\"}}", Encoding.UTF8, "application/x-amz-json-1.1") };
    }
}
