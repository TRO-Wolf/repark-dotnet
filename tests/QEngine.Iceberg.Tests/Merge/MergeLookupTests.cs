using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed partial class MergeLookupTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "orders"];
    private static readonly JsonElement Clause = JsonSerializer.SerializeToElement(new { actions = "synthetic-merge" });
    private static readonly string Digest = new('0', 64);
    private readonly string root = Directory.CreateTempSubdirectory("qengine-merge-lookup-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public MergeLookupTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db", "other"]);
        catalog.CreateNamespace("db");
        catalog.CreateNamespace("other");
    }

    [Fact]
    public async Task LookupObservesDurableReservationBeforeRegistrationAndFenceWithoutWrites()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        Assert.Equal(new(operation, first.TableUuid, "absent"), Observe(operation, first.TableUuid));
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Equal(new(operation, first.TableUuid, "reserved"), Observe(operation,
            Guid.Parse(first.TableUuid).ToString("N").ToUpperInvariant(), reader: replacement));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid);
        Assert.Equal(new(operation, first.TableUuid, "fenced"), Observe(operation, first.TableUuid, reader: replacement));
        Assert.Equal("fenced", Observe(operation, first.TableUuid, reader: replacement).Status);
    }

    [Fact]
    public async Task ReadOnlyLookupPreservesCatalogAndWarehouseWithAnOpenWalWriter()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        using var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        sql.CommandText = "PRAGMA journal_mode=WAL; UPDATE qengine_iceberg_commits SET row_count=row_count";
        sql.ExecuteNonQuery();
        Assert.Equal("reserved", Observe(operation, first.TableUuid).Status);
        Assert.Equal("conflict", Observe(first.OperationId, first.TableUuid).Status);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublicationReturnsOriginalVerifiedReceiptAfterStagingCleanup(bool noop)
    {
        var first = await Create();
        var request = Request(first);
        catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid);
        var written = await Merge(request, (_, directory, _) => Data(directory, noop));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        for (int iteration = 0; iteration < 2; iteration++)
        {
            var result = Observe(request.OperationId, first.TableUuid, reader: replacement);
            Assert.Equal("committed", result.Status);
            Assert.Equal(written with { Replayed = true }, result.Receipt);
        }
    }

    [Fact]
    public async Task RegisteredUnreservedWriterIsAbsentAndCanStillPublishAfterTheObservation()
    {
        var first = await Create();
        var request = Request(first);
        using var staged = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var writer = Task.Run(() => Merge(request, (_, directory, _) =>
        {
            var data = Data(directory, true);
            staged.Set();
            if (!release.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
            return data;
        }));
        try
        {
            Assert.True(staged.Wait(TimeSpan.FromSeconds(10)));
            Assert.Equal("absent", Observe(request.OperationId, first.TableUuid).Status);
        }
        finally { release.Set(); await writer; }
        var written = await writer;
        Assert.Equal(written with { Replayed = true }, Observe(request.OperationId, first.TableUuid).Receipt);
    }

    [Fact]
    public async Task FailedAttemptCleanupDoesNotLoseReservationAndUnreservedCleanupRemainsAbsent()
    {
        var first = await Create();
        foreach (bool reserved in new[] { false, true })
        {
            var request = Request(first);
            if (reserved) catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid);
            await Assert.ThrowsAsync<InvalidOperationException>(() => Merge(request, (_, directory, _) =>
            {
                File.WriteAllText(Path.Combine(directory, "partial.parquet"), "partial");
                throw new InvalidOperationException("synthetic attempt failure");
            }));
            Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
            Assert.Equal(reserved ? "reserved" : "absent", Observe(request.OperationId, first.TableUuid).Status);
        }
    }

    [Fact]
    public async Task RecoveredAbandonedAttemptRetainsItsScopedFenceAndReservation()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        using (var attempt = catalog.StartMergeStaging("db", "orders", first.TableUuid, operation))
            File.WriteAllText(Path.Combine(attempt.Payload, "partial.parquet"), "partial");
        Assert.Equal("reserved", Observe(operation, first.TableUuid).Status);
        catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid);
        Assert.Equal("fenced", Observe(operation, first.TableUuid).Status);
        Assert.Equal(1, catalog.RecoverMergeStaging(Name, operation, apply: true).DeletedAttempts);
        Assert.Equal("fenced", Observe(operation, first.TableUuid).Status);
    }

    [Fact]
    public async Task ReusedOrMissingNameCannotRecoverOldReservationOrReceipt()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid);
        Execute("DELETE FROM iceberg_tables");
        Assert.Equal("conflict", Observe(operation, first.TableUuid).Status);
        Assert.Equal("conflict", Observe(first.OperationId, first.TableUuid).Status);
        var recreated = await Create();
        Assert.Equal("conflict", Observe(operation, first.TableUuid).Status);
        Assert.Equal("conflict", Observe(first.OperationId, first.TableUuid).Status);
        Assert.Equal("absent", Observe(operation, recreated.TableUuid).Status);
        catalog.ReserveMergeOperation(Name, operation, recreated.TableUuid);
        Assert.Equal("reserved", Observe(operation, recreated.TableUuid).Status);
        Assert.Equal("conflict", Observe(first.OperationId, recreated.TableUuid).Status);
        Assert.Equal("conflict", Observe(operation, first.TableUuid, ["db", "missing"]).Status);
    }

    [Fact]
    public async Task UnrelatedReservationsAreScopedAndUnrelatedRegistrationsNeverSupplyAuthority()
    {
        var first = await Create();
        string[] otherName = ["db", "other"], otherNamespace = ["other", "orders"];
        var second = await Create(otherName);
        var third = await Create(otherNamespace);
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        Assert.Equal("absent", Observe(operation, second.TableUuid, otherName).Status);
        Assert.Equal("absent", Observe(operation, third.TableUuid, otherNamespace).Status);
        using var unrelated = catalog.StartMergeStaging("other", "orders", third.TableUuid, operation);
        Assert.Equal("reserved", Observe(operation, first.TableUuid).Status);
        Assert.Equal("conflict", Observe(operation, second.TableUuid, otherName).Status);
        using var matching = catalog.StartMergeStaging("db", "other", second.TableUuid, operation);
        Assert.Equal("absent", Observe(operation, second.TableUuid, otherName).Status);
        var alternate = IcebergLocalCatalog.OpenWritable(root, ["db"], "alternate");
        alternate.CreateNamespace("db");
        var fourth = await alternate.WriteAsync(new(Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, _, _) => new([], Digest));
        Assert.Equal("absent", Observe(operation, fourth.TableUuid, reader: alternate).Status);
        alternate.ReserveMergeOperation(Name, operation, fourth.TableUuid);
        Assert.Equal("reserved", Observe(operation, fourth.TableUuid, reader: alternate).Status);
    }

    [Fact]
    public async Task GlobalReceiptConflictWinsEvenOverAnExactScopedFence()
    {
        var first = await Create();
        string[] other = ["other", "orders"];
        var second = await Create(other);
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid);
        var written = await Merge(Request(second) with { Identifier = other, OperationId = operation }, (_, directory, _) => Data(directory, true));
        Assert.Equal(new(operation, first.TableUuid, "conflict"), Observe(operation, first.TableUuid));
        Assert.Equal(written with { Replayed = true }, Observe(operation, second.TableUuid, other).Receipt);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LegacyGlobalUncertaintyIsNeverReportedAsAbsentOrReserved(bool reserved)
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        if (reserved) catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        catalog.FenceUnacknowledged(Name, operation);
        Unchanged(() => Assert.Throws<IcebergCommitUnknownException>(() => catalog.LookupMergeOperation(Name, operation, first.TableUuid)));
        if (reserved)
        {
            catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid);
            Assert.Equal("fenced", Observe(operation, first.TableUuid).Status);
        }
        Execute($"INSERT INTO qengine_iceberg_uncertain(catalog_name,operation_id) VALUES('qengine','{first.OperationId:D}')");
        Assert.Equal("conflict", Observe(first.OperationId, first.TableUuid).Status);
    }

    [Fact]
    public async Task OldSchemasRemainReadableWithoutMigrationOrInstallingOptionalTables()
    {
        var first = await Create();
        Execute("DROP TRIGGER qengine_iceberg_merge_publication_family_guard; ALTER TABLE qengine_iceberg_commits DROP COLUMN operation_family");
        Execute("DROP TABLE qengine_iceberg_merge_staging; DROP TABLE qengine_iceberg_uncertain");
        foreach (string column in new[] { "kind", "unchanged", "input_files", "output_files", "context_sha256", "inserted", "updated", "deleted", "unchanged_rows" })
            Execute($"ALTER TABLE qengine_iceberg_commits DROP COLUMN {column}");
        var legacy = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Unchanged(() => Assert.Throws<IcebergCommitUnknownException>(() => legacy.LookupMergeOperation(Name, first.OperationId, first.TableUuid)));
        Assert.Equal(first.TableUuid, (await legacy.LoadTableAsync(Name)).Metadata.TableUuid);
        Assert.Equal("absent", Observe(Guid.NewGuid(), first.TableUuid, reader: legacy).Status);
        catalog.ReserveMergeOperation(Name, Guid.NewGuid(), first.TableUuid);
        Execute("DROP TABLE qengine_iceberg_commits");
        Unchanged(() => Assert.Throws<NotSupportedException>(() => legacy.LookupMergeOperation(Name, first.OperationId, first.TableUuid)));
    }

    [Theory]
    [InlineData("kind")]
    [InlineData("identity")]
    [InlineData("metadata")]
    public async Task ReceiptVerificationMatchesReservationAndNeverReturnsUnverifiedCommitted(string fault)
    {
        var first = await Create();
        first = await Merge(Request(first), (_, directory, _) => Data(directory, true));
        if (fault == "kind") Execute("UPDATE qengine_iceberg_commits SET kind='schema'");
        else if (fault == "identity") Execute($"UPDATE qengine_iceberg_commits SET table_uuid='{Guid.NewGuid():D}'");
        else
        {
            var table = await catalog.LoadTableAsync(Name);
            var metadata = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!.AsObject();
            metadata["snapshot-log"]!.AsArray().Insert(0, new JsonObject { ["timestamp-ms"] = 0, ["snapshot-id"] = long.MaxValue });
            File.WriteAllText(catalog.Files.Resolve(table.MetadataLocation), metadata.ToJsonString());
        }
        if (fault == "metadata")
            Unchanged(() => Assert.Throws<IcebergCommitUnknownException>(() => catalog.LookupMergeOperation(Name, first.OperationId, first.TableUuid)));
        else Assert.Equal(new(first.OperationId, first.TableUuid, "conflict"), Observe(first.OperationId, first.TableUuid));
    }

    [Fact]
    public async Task ValidationAndMissingCatalogNeverCreateOrChangeFiles()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        var dbOnly = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Unchanged(() =>
        {
            Assert.Throws<UnauthorizedAccessException>(() => new IcebergLocalCatalog(root).LookupMergeOperation(Name, operation, first.TableUuid));
            Assert.Throws<UnauthorizedAccessException>(() => dbOnly.LookupMergeOperation(["other", "orders"], operation, first.TableUuid));
            Assert.Throws<ArgumentException>(() => catalog.LookupMergeOperation(Name, Guid.Empty, first.TableUuid));
            Assert.Throws<ArgumentException>(() => catalog.LookupMergeOperation(Name, operation, "bad"));
            Assert.Throws<ArgumentException>(() => catalog.LookupMergeOperation(Name, operation, Guid.Empty.ToString("D")));
            Assert.Throws<ArgumentException>(() => catalog.LookupMergeOperation(["db", "../orders"], operation, first.TableUuid));
        });
        string absent = Path.Combine(root, "absent");
        Unchanged(() => Assert.Throws<DirectoryNotFoundException>(() => IcebergLocalCatalog.OpenForRecovery(absent, ["db"]).LookupMergeOperation(Name, operation, first.TableUuid)));
        Assert.False(Directory.Exists(absent));
        Directory.CreateDirectory(Path.Combine(absent, "warehouse"));
        var missing = IcebergLocalCatalog.OpenForRecovery(absent, ["db"]);
        Unchanged(() => Assert.Throws<SqliteException>(() => missing.LookupMergeOperation(Name, operation, first.TableUuid)));
        Assert.False(File.Exists(Path.Combine(absent, "catalog.db")));
        using (var db = new SqliteConnection($"Data Source={Path.Combine(absent, "catalog.db")};Pooling=False")) db.Open();
        Unchanged(() => Assert.Throws<NotSupportedException>(() => missing.LookupMergeOperation(Name, operation, first.TableUuid)));
    }

    private IcebergMergeLookupResult Observe(Guid operation, string uuid, string[]? identifier = null, IcebergLocalCatalog? reader = null)
    {
        IcebergMergeLookupResult? result = null;
        Unchanged(() => result = (reader ?? catalog).LookupMergeOperation(identifier ?? Name, operation, uuid));
        Assert.Equal(operation, result!.OperationId);
        Assert.Equal(Guid.Parse(uuid).ToString("D"), result.TableUuid);
        Assert.Equal(result.Status == "committed", result.Receipt is not null);
        return result;
    }

    private void Unchanged(Action action)
    {
        string[] before = Fingerprint();
        try { action(); }
        finally { Assert.Equal(before, Fingerprint()); }
    }

    // Include the SQLite database and all sidecars, warehouse bytes, staging proof, and directory
    // names, so neither lazy schema installation nor empty directory creation can pass unnoticed.
    // A live writer exclusively locks its lease file; observe that file's metadata without opening it.
    private string[] Fingerprint() => Directory.EnumerateFileSystemEntries(root, "*", SearchOption.AllDirectories)
        .Order(StringComparer.Ordinal).Select(path => Directory.Exists(path) ? path + "/" :
            Path.GetFileName(path) == "lease" ? path + ":" + new FileInfo(path).Length + ":" + File.GetLastWriteTimeUtc(path).Ticks :
            path + ":" + Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path)))).ToArray();

    private Task<IcebergWriteReceipt> Create(string[]? identifier = null) => catalog.WriteAsync(
        new(identifier ?? Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, _, _) => new([], Digest));
    private static IcebergWriteRequest Request(IcebergWriteReceipt head) => new(Name, IcebergWriteMode.Overwrite,
        Guid.NewGuid(), "sqlMerge", head.TableUuid, head.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
    private Task<IcebergWriteReceipt> Merge(IcebergWriteRequest request, Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage) =>
        catalog.SqlMergeAsync(request, Clause, stage, _ => Digest);
    private static IcebergRewriteData Data(string directory, bool noop)
    {
        if (noop) return new(new([], Digest), 0, 0);
        string path = Path.Combine(directory, "part.parquet");
        File.WriteAllText(path, "data");
        return new(new([new IcebergDataFile
        {
            FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET", RecordCount = 1, FileSizeInBytes = 4,
            Partition = new Dictionary<int, object?>(), Content = IcebergFileContent.Data
        }], Digest), 0, 1);
    }
    private void Execute(string statement)
    {
        using var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        sql.CommandText = statement;
        sql.ExecuteNonQuery();
    }
    public void Dispose() => Directory.Delete(root, recursive: true);
}
