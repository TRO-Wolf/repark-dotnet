using System.Text.Json;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed class WriteStagingTests : IDisposable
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
    [InlineData(IcebergWriteMode.Overwrite)]
    [InlineData(IcebergWriteMode.OverwritePartitions)]
    public async Task DuplicateWritesRetireOnlyTheirOwnAttempt(IcebergWriteMode mode)
    {
        await Seed(Name);
        string[] other = ["db", "other"];
        await Seed(other);
        var before = await catalog.LoadTableAsync(Name);
        var request = new IcebergWriteRequest(Name, mode, Guid.NewGuid(), Schema);
        string? loser = null, winner = null;
        var replay = await catalog.WriteAsync(request, (_, directory, token) =>
        {
            loser = directory;
            Assert.Equal(1, Pending().GetAwaiter().GetResult());
            Assert.Equal(0, Pending(other).GetAwaiter().GetResult());
            using (var db = Open())
            using (var sql = db.CreateCommand())
            {
                sql.CommandText = """
                    SELECT attempt_id,operation_id,base_sha256 FROM qengine_iceberg_write_staging WHERE kind='data'
                    """;
                using var rows = sql.ExecuteReader();
                Assert.True(rows.Read());
                Assert.Equal(Guid.ParseExact(Path.GetFileName(directory), "N"), Guid.Parse(rows.GetString(0)));
                Assert.Equal(request.OperationId.ToString("D"), rows.GetString(1));
                Assert.Equal(before.MetadataSha256, rows.GetString(2));
                Assert.False(rows.Read());
            }
            var staged = Stage(directory);
            var committed = IcebergLocalCatalog.OpenForRecovery(root, ["db"]).WriteAsync(request, (_, path, _) =>
            {
                winner = path;
                Assert.NotEqual(directory, path);
                Assert.Equal(2, Pending().GetAwaiter().GetResult());
                return Stage(path);
            }, token).GetAwaiter().GetResult();
            Assert.False(committed.Replayed);
            Assert.Equal(1, Pending().GetAwaiter().GetResult());
            return staged;
        });
        Assert.True(replay.Replayed);
        Assert.False(Directory.Exists(loser));
        Assert.True(Directory.Exists(winner));
        Assert.Equal(0, await Pending());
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

    private async Task<int> Pending(string[]? name = null)
    {
        var inventory = await new IcebergLocalCatalog(root).InspectMetadataAsync(name ?? Name);
        Assert.Equal(0, inventory.Activity!.CompactionStagingAttempts);
        return inventory.Activity.DataStagingAttempts;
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
