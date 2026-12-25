using System.Diagnostics;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed partial class MergeStagingRecoveryTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "orders"];
    private static readonly JsonElement Clause = JsonSerializer.SerializeToElement(new { actions = "synthetic-merge" });
    private static readonly string Digest = new('0', 64);
    private readonly string root = Directory.CreateTempSubdirectory("qengine-staging-recovery-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public MergeStagingRecoveryTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task PreviewApplyAndIdempotencePreservePublishedHistoryAndUnrelatedData()
    {
        var initial = await Create();
        var first = await Merge(Request(initial), (_, directory, _) => Data(directory));
        var history = await catalog.LoadTableAsync(Name);
        await Merge(Request(first), (_, directory, _) => Data(directory, matched: 1));
        var warehouse = Inventory(catalog.Files.Warehouse);
        var operation = Guid.NewGuid();
        var one = Abandoned(first.TableUuid, operation, "partial-one");
        var two = Abandoned(first.TableUuid, operation, "partial-two");
        var unrelated = Abandoned(first.TableUuid, Guid.NewGuid(), "unrelated");
        var unknown = new IcebergMergeStaging(root, catalog.Name, "db", "orders", first.TableUuid, operation);
        File.WriteAllText(Path.Combine(unknown.Payload, "unknown.parquet"), "unregistered");
        unknown.Dispose();
        var legacy = Path.Combine(catalog.Files.Warehouse, "legacy-partial.parquet");
        File.WriteAllText(legacy, "legacy");

        var unfenced = catalog.RecoverMergeStaging(Name, operation, apply: true);
        Assert.Equal((2, 0, 2), (unfenced.ExaminedAttempts, unfenced.DeletedAttempts, unfenced.SkippedAttempts));
        Assert.Null(catalog.Reconcile(Name, operation)); // Recovery did not establish a fence.
        catalog.FenceUnacknowledged(Name, operation);
        var preview = catalog.RecoverMergeStaging(Name, operation);
        Assert.False(preview.Applied);
        Assert.Equal((2, 2, 22L, 0), (preview.EligibleAttempts, preview.EligibleFiles, preview.EligibleBytes, preview.DeletedAttempts));
        Assert.True(Directory.Exists(one));
        Assert.True(Directory.Exists(two));
        var result = catalog.RecoverMergeStaging(Name, operation, apply: true);
        Assert.True(result.Applied);
        Assert.Equal((2, 2, 22L), (result.DeletedAttempts, result.DeletedFiles, result.DeletedBytes));
        Assert.False(Directory.Exists(one));
        Assert.False(Directory.Exists(two));
        Assert.Equal(0, catalog.RecoverMergeStaging(Name, operation, apply: true).ExaminedAttempts);
        Assert.True(Directory.Exists(unrelated));
        Assert.True(Directory.Exists(unknown.DirectoryPath));
        Assert.Equal("legacy", File.ReadAllText(legacy));
        Assert.Equal(warehouse.Append(legacy).Order(), Inventory(catalog.Files.Warehouse));
        Assert.All(await Paths(history), path => Assert.True(File.Exists(catalog.Files.Resolve(path))));
        Assert.All(await Paths(await catalog.LoadTableAsync(Name)), path => Assert.DoesNotContain(IcebergMergeStaging.DirectoryName, path));
    }

    [Fact]
    public async Task LiveWriterLeaseProtectsPayloadWhileAnotherAttemptOfSameOperationIsRecovered()
    {
        var first = await Create();
        var request = Request(first);
        using var started = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        string? livePayload = null;
        var writer = Task.Run(() => Merge(request, (_, directory, _) =>
        {
            livePayload = directory;
            var data = Data(directory);
            started.Set();
            if (!release.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException("Synthetic writer was not released.");
            return data;
        }));
        try
        {
            Assert.True(started.Wait(TimeSpan.FromSeconds(10)));
            Assert.False(Path.GetFullPath(livePayload!).StartsWith(catalog.Files.Warehouse + Path.DirectorySeparatorChar, StringComparison.Ordinal));
            var abandoned = Abandoned(first.TableUuid, request.OperationId, "partial");
            catalog.FenceUnacknowledged(Name, request.OperationId);
            var result = catalog.RecoverMergeStaging(Name, request.OperationId, apply: true);
            Assert.Equal((2, 1, 1), (result.ExaminedAttempts, result.ActiveAttempts, result.DeletedAttempts));
            Assert.True(Directory.Exists(livePayload));
            Assert.False(Directory.Exists(abandoned));
        }
        finally { release.Set(); }
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer);
        Assert.Equal(first.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
        Assert.Empty(Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
    }

    [Fact]
    public async Task LeaseIsExclusiveAcrossProcessesAndReleaseProvesAbandonment()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        using var staging = catalog.StartMergeStaging("db", "orders", first.TableUuid, operation);
        File.WriteAllText(Path.Combine(staging.Payload, "partial.parquet"), "partial");
        int LockFromAnotherProcess()
        {
            using var process = Process.Start(new ProcessStartInfo("flock")
            {
                ArgumentList = { "-n", Path.Combine(staging.DirectoryPath, "lease"), "true" },
                UseShellExecute = false
            })!;
            Assert.True(process.WaitForExit(5000));
            return process.ExitCode;
        }
        Assert.Equal(1, LockFromAnotherProcess());
        staging.Dispose();
        Assert.Equal(0, LockFromAnotherProcess());
        catalog.FenceUnacknowledged(Name, operation);
        Assert.Equal(1, catalog.RecoverMergeStaging(Name, operation, apply: true).DeletedAttempts);
    }

    [Theory]
    [InlineData("missing-owner")]
    [InlineData("wrong-owner")]
    [InlineData("missing-lease")]
    [InlineData("payload-link")]
    [InlineData("file-link")]
    [InlineData("nested")]
    public async Task MissingOrInvalidFilesystemProofFailsClosedPerAttempt(string damage)
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        var damaged = Abandoned(first.TableUuid, operation, "keep");
        var good = Abandoned(first.TableUuid, operation, "delete");
        string payload = Path.Combine(damaged, "payload");
        string outside = Path.Combine(root, "unrelated.parquet");
        File.WriteAllText(outside, "do not delete");
        switch (damage)
        {
            case "missing-owner": File.Delete(Path.Combine(damaged, "owner.json")); break;
            case "wrong-owner": File.WriteAllText(Path.Combine(damaged, "owner.json"), "{}"); break;
            case "missing-lease": File.Delete(Path.Combine(damaged, "lease")); break;
            case "payload-link": Directory.Delete(payload, true); Directory.CreateSymbolicLink(payload, root); break;
            case "file-link": File.Delete(Path.Combine(payload, "partial.parquet")); File.CreateSymbolicLink(Path.Combine(payload, "partial.parquet"), outside); break;
            case "nested": Directory.CreateDirectory(Path.Combine(payload, "unexpected")); break;
        }
        catalog.FenceUnacknowledged(Name, operation);
        var result = catalog.RecoverMergeStaging(Name, operation, apply: true);
        Assert.Equal((2, 1, 1), (result.ExaminedAttempts, result.DeletedAttempts, result.SkippedAttempts));
        Assert.True(Directory.Exists(damaged));
        Assert.False(Directory.Exists(good));
        Assert.Equal("do not delete", File.ReadAllText(outside));
    }

    [Fact]
    public async Task PromotedPayloadAndPublishedOperationAreNeverRecoveryCandidates()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        var staging = catalog.StartMergeStaging("db", "orders", first.TableUuid, operation);
        var file = Assert.Single(Data(staging.Payload).Staged.Files);
        var table = await catalog.LoadTableAsync(Name);
        var target = Path.Combine(catalog.Files.Resolve(table.Metadata.Location), "data", Guid.NewGuid().ToString("N"));
        var promoted = Assert.Single(staging.Promote([file], target, catalog.Files));
        staging.Dispose(); // Simulates a kill after promotion and before manifests/publication.
        catalog.FenceUnacknowledged(Name, operation);
        Assert.Equal(1, catalog.RecoverMergeStaging(Name, operation, apply: true).SkippedAttempts);
        Assert.Equal("data", File.ReadAllText(catalog.Files.Resolve(promoted.FilePath)));

        var committed = await Merge(Request(first), (_, directory, _) => Data(directory));
        var abandoned = Abandoned(first.TableUuid, committed.OperationId, "keep");
        var result = catalog.RecoverMergeStaging(Name, committed.OperationId, apply: true);
        Assert.Equal((1, 0, 1), (result.ExaminedAttempts, result.DeletedAttempts, result.SkippedAttempts));
        Assert.True(Directory.Exists(abandoned));
        Assert.Equal(committed with { Replayed = true }, catalog.Reconcile(Name, committed.OperationId));
    }

    [Fact]
    public async Task ConcurrentRecoverySerializesAndCanResumeAClaimedAttempt()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        var attempt = Abandoned(first.TableUuid, operation, "partial");
        Directory.Move(attempt, attempt + ".recovering"); // Recovery interrupted immediately after claiming.
        catalog.FenceUnacknowledged(Name, operation);
        var results = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(() =>
            catalog.RecoverMergeStaging(Name, operation, apply: true))));
        Assert.Equal(1, results.Sum(result => result.DeletedAttempts));
        Assert.Equal(1, results.Sum(result => result.DeletedFiles));
        Assert.False(Directory.Exists(attempt + ".recovering"));
        Assert.Equal(0, catalog.RecoverMergeStaging(Name, operation).ExaminedAttempts);
    }

    [Fact]
    public async Task CatalogAndTableIdentityAndWriteGrantScopeRecovery()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        var abandoned = Abandoned(first.TableUuid, operation, "keep");
        catalog.FenceUnacknowledged(Name, operation);
        Assert.Throws<UnauthorizedAccessException>(() => new IcebergLocalCatalog(root).RecoverMergeStaging(Name, operation, true));
        Assert.Throws<ArgumentException>(() => catalog.RecoverMergeStaging(["db", "../orders"], operation, true));
        var other = IcebergLocalCatalog.OpenWritable(root, ["db"], "other-catalog");
        other.CreateNamespace("db");
        await other.WriteAsync(new(Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, _, _) => new([], Digest));
        other.FenceUnacknowledged(Name, operation);
        Assert.Equal(0, other.RecoverMergeStaging(Name, operation, true).ExaminedAttempts);
        Assert.True(Directory.Exists(abandoned));
        using (var db = Connection())
        using (var sql = db.CreateCommand())
        {
            sql.CommandText = "UPDATE qengine_iceberg_merge_staging SET table_uuid=$uuid";
            sql.Parameters.AddWithValue("$uuid", Guid.NewGuid().ToString("D"));
            sql.ExecuteNonQuery();
        }
        Assert.Equal(0, catalog.RecoverMergeStaging(Name, operation, true).ExaminedAttempts);
        Assert.True(Directory.Exists(abandoned));
    }

    [Fact]
    public async Task LegacyCatalogPreviewDoesNotCreateSchemaOrFenceAndFailedStageCleansItsAttempt()
    {
        var first = await Create();
        var request = Request(first);
        await Assert.ThrowsAsync<IOException>(() => Merge(request, (_, directory, _) =>
        {
            File.WriteAllText(Path.Combine(directory, "partial.parquet"), "partial");
            throw new IOException("synthetic failure");
        }));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = "DROP TABLE qengine_iceberg_merge_staging";
        sql.ExecuteNonQuery();
        var legacy = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Equal(0, legacy.RecoverMergeStaging(Name, Guid.NewGuid()).ExaminedAttempts);
        Assert.Equal(0, legacy.RecoverMergeStaging(Name, Guid.NewGuid(), true).ExaminedAttempts);
        sql.CommandText = "SELECT 1 FROM sqlite_master WHERE name='qengine_iceberg_merge_staging'";
        Assert.Null(sql.ExecuteScalar());
    }

    private Task<IcebergWriteReceipt> Create() => catalog.WriteAsync(new(Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema),
        (_, _, _) => new([], Digest));

    private static IcebergWriteRequest Request(IcebergWriteReceipt head) => new(Name, IcebergWriteMode.Overwrite,
        Guid.NewGuid(), "sqlMerge", head.TableUuid, head.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);

    private Task<IcebergWriteReceipt> Merge(IcebergWriteRequest request,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage) =>
        catalog.SqlMergeAsync(request, Clause, stage, _ => Digest);

    private static IcebergRewriteData Data(string directory, long matched = 0)
    {
        string path = Path.Combine(directory, "part.parquet");
        File.WriteAllText(path, "data");
        return new(new([new IcebergDataFile
        {
            FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET", RecordCount = 1, FileSizeInBytes = 4,
            Partition = new Dictionary<int, object?>(), Content = IcebergFileContent.Data
        }], Digest), matched, matched == 0 ? 1 : 0) { UpdatedRows = matched };
    }

    private string Abandoned(string uuid, Guid operation, string data)
    {
        using var staging = catalog.StartMergeStaging("db", "orders", uuid, operation);
        File.WriteAllText(Path.Combine(staging.Payload, "partial.parquet"), data);
        return staging.DirectoryPath;
    }

    private static async Task<string[]> Paths(IcebergTable table)
    {
        var result = new List<string>();
        await foreach (var file in new IcebergScanPlanner().PlanAsync(table)) result.Add(file.Data.DataFile.FilePath);
        return result.ToArray();
    }

    private static string[] Inventory(string path) => Directory.GetFiles(path, "*", SearchOption.AllDirectories).Order().ToArray();
    private SqliteConnection Connection()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        return db;
    }
    public void Dispose() => Directory.Delete(root, recursive: true);
}
