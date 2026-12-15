using System.Text.Json;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed partial class WriteStagingTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "events"];
    private static readonly string Digest = new('a', 64);
    private readonly string root = Directory.CreateTempSubdirectory("qengine-write-staging-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public WriteStagingTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData(IcebergWriteMode.Append)]
    [InlineData(IcebergWriteMode.Append, true)]
    [InlineData(IcebergWriteMode.Append, true, true)]
    [InlineData(IcebergWriteMode.Overwrite)]
    [InlineData(IcebergWriteMode.OverwritePartitions)]
    public async Task DuplicateWritesRetireOnlyTheirOwnAttempt(IcebergWriteMode mode, bool epoch = false,
        bool includeAttemptId = false)
    {
        await Seed(Name);
        string[] other = ["db", "other"];
        await Seed(other);
        var before = await catalog.LoadTableAsync(Name);
        var request = new IcebergWriteRequest(Name, mode, Guid.NewGuid(), Schema);
        if (epoch)
            request = request with
            {
                ExpectedTableUuid = before.Metadata.TableUuid, ExpectedSnapshotId = before.Metadata.CurrentSnapshotId,
                RequireExpectedSnapshot = true,
                Epoch = new(Guid.NewGuid(), Guid.NewGuid(), "main", 1, 2, "v1", null, Digest, Digest),
                EpochAttemptId = includeAttemptId ? Guid.NewGuid() : null
            };
        string? loser = null, winner = null;
        var replay = await catalog.WriteAsync(request, (_, directory, token) =>
        {
            loser = directory;
            Assert.Equal(1, Pending(epoch: epoch).GetAwaiter().GetResult());
            Assert.Equal(0, Pending(other, epoch).GetAwaiter().GetResult());
            using (var db = Open())
            using (var sql = db.CreateCommand())
            {
                sql.CommandText = """
                    SELECT attempt_id,operation_id,base_sha256,kind FROM qengine_iceberg_write_staging
                    """;
                using var rows = sql.ExecuteReader();
                Assert.True(rows.Read());
                Assert.Equal(Guid.ParseExact(Path.GetFileName(directory), "N"), Guid.Parse(rows.GetString(0)));
                Assert.Equal(request.OperationId.ToString("D"), rows.GetString(1));
                Assert.Equal(before.MetadataSha256, rows.GetString(2));
                Assert.Equal(epoch ? "epoch" : "data", rows.GetString(3));
                Assert.NotEqual(request.EpochAttemptId, Guid.Parse(rows.GetString(0)));
                Assert.False(rows.Read());
            }
            var staged = Stage(directory);
            var committed = IcebergLocalCatalog.OpenForRecovery(root, ["db"]).WriteAsync(request, (_, path, _) =>
            {
                winner = path;
                Assert.NotEqual(directory, path);
                Assert.Equal(2, Pending(epoch: epoch).GetAwaiter().GetResult());
                return Stage(path);
            }, token).GetAwaiter().GetResult();
            Assert.False(committed.Replayed);
            Assert.Equal(1, Pending(epoch: epoch).GetAwaiter().GetResult());
            return staged;
        });
        Assert.True(replay.Replayed);
        Assert.Equal("data", replay.Kind);
        Assert.Equal(request.Epoch?.ContextSha256, replay.ContextSha256);
        Assert.False(Directory.Exists(loser));
        Assert.True(Directory.Exists(winner));
        Assert.Equal(0, await Pending(epoch: epoch));
        Assert.Equal(2, (await catalog.LoadTableAsync(Name)).Metadata.Snapshots.Count);

        Execute("CREATE TRIGGER refuse BEFORE INSERT ON qengine_iceberg_write_staging BEGIN SELECT RAISE(IGNORE); END");
        var fastReplay = await catalog.WriteAsync(request, (_, _, _, _) => throw new InvalidOperationException(),
            default, (_, _, _) => Digest);
        Assert.Equal(replay, fastReplay);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request with { OperationId = Guid.NewGuid() },
            (_, _, _) => throw new InvalidOperationException("Staging ran without a registration.")));
    }

    [Theory]
    [InlineData(IcebergWriteMode.Append)]
    [InlineData(IcebergWriteMode.OverwritePartitions)]
    public async Task EmptySubmissionRetiresOnlyAfterCleaningPrivateOutput(IcebergWriteMode mode)
    {
        await Seed(Name);
        string? path = null;
        var receipt = await catalog.WriteAsync(new(Name, mode, Guid.NewGuid(), Schema), (_, directory, _) =>
        {
            Assert.Equal(1, Pending().GetAwaiter().GetResult());
            path = directory;
            File.WriteAllText(Path.Combine(directory, "unused"), "scratch");
            return new([], Digest);
        });
        Assert.True(receipt.Unchanged);
        Assert.False(Directory.Exists(path));
        Assert.Equal(0, await Pending());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CancellationPreservesEvidenceWhenCleanupCannotBeConfirmed(bool moveDirectory)
    {
        await Seed(Name);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema);
        using var source = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => catalog.WriteAsync(request, (_, directory, _) =>
        {
            var staged = Stage(directory);
            if (moveDirectory) Directory.Move(directory, directory + "-moved");
            source.Cancel();
            return staged;
        }, source.Token));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(moveDirectory ? 1 : 0, await Pending());
    }

    [Fact]
    public async Task FailedRetirementRollsBackPublicationAndSurvivesRetry()
    {
        await Seed(Name);
        var before = await catalog.LoadTableAsync(Name);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema);
        await Assert.ThrowsAsync<SqliteException>(() => catalog.WriteAsync(request, (_, directory, _) =>
        {
            Execute("""
                CREATE TRIGGER refuse BEFORE DELETE ON qengine_iceberg_write_staging
                BEGIN SELECT RAISE(ABORT,'test retirement failure'); END
                """);
            return Stage(directory);
        }));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(before.MetadataSha256, (await catalog.LoadTableAsync(Name)).MetadataSha256);
        Assert.Equal(1, await Pending());
        Execute("DROP TRIGGER refuse");
        var success = await catalog.WriteAsync(request, (_, directory, _) => Stage(directory));
        Assert.False(success.Replayed);
        Assert.Equal(1, await Pending());
        Execute("UPDATE qengine_iceberg_write_staging SET kind='future'");
        await Assert.ThrowsAsync<InvalidDataException>(() => Pending());
    }

    [Fact]
    public async Task SkippedReceiptCannotAdvanceThePointerOrStrandAnUnprovableWrite()
    {
        await Seed(Name);
        var before = await catalog.LoadTableAsync(Name);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema);
        Execute("CREATE TRIGGER refuse BEFORE INSERT ON qengine_iceberg_commits BEGIN SELECT RAISE(IGNORE); END");
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request, (_, directory, _) => Stage(directory)));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(before.MetadataSha256, (await catalog.LoadTableAsync(Name)).MetadataSha256);
        Assert.Equal(0, await Pending());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RowRewriteWithoutMatchesCleansStaging(bool delete)
    {
        await Seed(Name);
        var receipt = await catalog.RewriteAsync(new(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema),
            JsonSerializer.SerializeToElement(new { literal = true }), delete, (_, directory, _) =>
            {
                Assert.Equal(1, Pending().GetAwaiter().GetResult());
                return new(Stage(directory), 0, 0);
            }, (_, _, _) => Digest);
        Assert.True(receipt.Unchanged);
        Assert.Equal(0, await Pending());
    }

    [Theory]
    [InlineData("schema")]
    [InlineData("partition")]
    public async Task EvolutionBindsItsOwnFileAndBaseToThePublicationTransaction(string kind)
    {
        var seed = await Seed(Name);
        await catalog.WriteAsync(new(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema),
            (_, directory, _) => Stage(directory));
        var before = await catalog.LoadTableAsync(Name);
        var snapshot = before.Metadata.CurrentSnapshotId;
        var operation = Guid.NewGuid();
        Task<IcebergWriteReceipt> Submit() => kind == "schema"
            ? catalog.EvolveSchemaAsync(new(Name, operation, seed.TableUuid, snapshot, 0,
                [new("add", "label", Type: "string")]))
            : catalog.EvolvePartitionAsync(new(Name, operation, seed.TableUuid, snapshot, 0, 0,
                [new("add", "bucket", "id", "bucket[4]")]));

        Execute("""
            CREATE TABLE observed(kind TEXT, attempt TEXT, digest TEXT, head TEXT);
            CREATE TRIGGER observe BEFORE DELETE ON qengine_iceberg_write_staging
            BEGIN
                INSERT INTO observed
                SELECT OLD.kind, OLD.attempt_id, OLD.base_sha256, t.metadata_location
                FROM iceberg_tables t JOIN qengine_iceberg_commits c ON c.catalog_name=t.catalog_name
                    AND c.namespace=t.table_namespace AND c.table_name=t.table_name AND c.metadata_location=t.metadata_location
                WHERE c.operation_id=OLD.operation_id AND c.kind=OLD.kind AND c.table_uuid=OLD.table_uuid;
            END;
            """);
        var receipt = await Submit();
        Assert.Equal(kind, receipt.Kind);
        Assert.Equal(1, receipt.Rows);
        Assert.Equal(snapshot, receipt.SnapshotId);
        var after = await catalog.LoadTableAsync(Name);
        Assert.Equal(before.MetadataLocation, after.Metadata.MetadataLog[^1].MetadataFile);
        using var db = Open();
        using var sql = db.CreateCommand();
        sql.CommandText = "SELECT kind,attempt,digest,head FROM observed";
        using (var rows = sql.ExecuteReader())
        {
            Assert.True(rows.Read());
            Assert.Equal(kind, rows.GetString(0));
            Assert.EndsWith($"/{Guid.Parse(rows.GetString(1)):N}.metadata.json", after.MetadataLocation);
            Assert.Equal(before.MetadataSha256, rows.GetString(2));
            Assert.Equal(after.MetadataLocation, rows.GetString(3));
            Assert.False(rows.Read());
        }

        Execute("CREATE TRIGGER refuse BEFORE INSERT ON qengine_iceberg_write_staging BEGIN SELECT RAISE(IGNORE); END");
        Assert.Equal(receipt with { Replayed = true }, await Submit());
        var unchanged = kind == "schema"
            ? await catalog.EvolveSchemaAsync(new(Name, Guid.NewGuid(), seed.TableUuid, snapshot, 1, [new("move_first", "id")]))
            : await catalog.EvolvePartitionAsync(new(Name, Guid.NewGuid(), seed.TableUuid, snapshot, 0, 1,
                [new("rename", "bucket", To: "bucket")]));
        Assert.True(unchanged.Unchanged);
        Assert.Equal(after.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Equal(new IcebergCatalogActivity(0, 0, 0, 0, 0), (await catalog.InspectMetadataAsync(Name)).Activity);
    }

    [Fact]
    public async Task FailedEvolutionAndKeyedMergeKeepTheirOwnRecordsWithoutChangingTheHead()
    {
        var seed = await Seed(Name);
        var head = await catalog.WriteAsync(new(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema),
            (_, directory, _) => Stage(directory));
        var before = await catalog.LoadTableAsync(Name);
        var snapshot = head.SnapshotId!.Value;
        var files = FilesOnDisk();
        Execute("""
            CREATE TRIGGER refuse BEFORE DELETE ON qengine_iceberg_write_staging
            BEGIN SELECT RAISE(IGNORE); END
            """);
        var schema = new IcebergSchemaEvolutionRequest(Name, Guid.NewGuid(), seed.TableUuid, snapshot, 0,
            [new("add", "note", Type: "string")]);
        var partition = new IcebergPartitionEvolutionRequest(Name, Guid.NewGuid(), seed.TableUuid, snapshot, 0, 0,
            [new("add", "bucket", "id", "bucket[4]")]);
        var merge = new IcebergMergeRequest(Name, Guid.NewGuid(), seed.TableUuid, snapshot, ["id"]);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.EvolveSchemaAsync(schema));
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.EvolvePartitionAsync(partition));
        var expected = new IcebergCatalogActivity(0, 0, 0, 0, 0)
        {
            SchemaStagingAttempts = 1, PartitionStagingAttempts = 1, KeyedMergeStagingAttempts = 1
        };
        Task<IcebergWriteReceipt> Merge() => catalog.MergeAsync(merge, Digest, (_, directory, _) =>
        {
            Assert.Equal(expected, new IcebergLocalCatalog(root).InspectMetadataAsync(Name).GetAwaiter().GetResult().Activity);
            return new(Stage(directory).Files, new(0, 1, 1, 0));
        });
        await Assert.ThrowsAsync<IcebergConflictException>(() => Merge());
        Assert.Equal(before.MetadataSha256, (await catalog.LoadTableAsync(Name)).MetadataSha256);
        Assert.Equal(files, FilesOnDisk());
        foreach (var operation in new[] { schema.OperationId, partition.OperationId, merge.OperationId })
            Assert.Null(catalog.Reconcile(Name, operation));
        Assert.Equal(expected, (await catalog.InspectMetadataAsync(Name)).Activity);

        Execute("DROP TRIGGER refuse");
        expected = expected with { KeyedMergeStagingAttempts = 2 };
        var result = await Merge();
        Assert.NotEqual(snapshot, result.SnapshotId);
        Assert.Equal(result with { Replayed = true }, await Merge());
        Assert.Equal(expected with { KeyedMergeStagingAttempts = 1 }, (await catalog.InspectMetadataAsync(Name)).Activity);
    }

    private async Task<int> Pending(string[]? name = null, bool epoch = false)
    {
        var inventory = await new IcebergLocalCatalog(root).InspectMetadataAsync(name ?? Name);
        Assert.Equal(0, inventory.Activity!.CompactionStagingAttempts);
        Assert.Equal(0, epoch ? inventory.Activity.DataStagingAttempts : inventory.Activity.EpochStagingAttempts);
        return epoch ? inventory.Activity.EpochStagingAttempts : inventory.Activity.DataStagingAttempts;
    }

    private Task<IcebergWriteReceipt> Seed(string[] name) =>
        catalog.WriteAsync(new(name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, dir, _) => Stage(dir));

    private static IcebergStagedData Stage(string directory)
    {
        string path = Path.Combine(directory, "part.parquet");
        File.WriteAllText(path, "data");
        return new([new IcebergDataFile
        {
            FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET", RecordCount = 1,
            FileSizeInBytes = 4, Partition = new Dictionary<int, object?>(), Content = IcebergFileContent.Data
        }], Digest);
    }

    private string[] FilesOnDisk() =>
        Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();

    private SqliteConnection Open()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        return db;
    }

    private void Execute(string command)
    {
        using var db = Open();
        using var sql = db.CreateCommand();
        sql.CommandText = command;
        sql.ExecuteNonQuery();
    }

    public void Dispose() => Directory.Delete(root, recursive: true);
}
