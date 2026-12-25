using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed partial class MergeFenceTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "orders"];
    private static readonly JsonElement Clause = JsonSerializer.SerializeToElement(new { actions = "synthetic-merge" });
    private static readonly string Digest = new('0', 64);
    private readonly string root = Directory.CreateTempSubdirectory("qengine-merge-fence-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public MergeFenceTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FenceRejectsLiveWriterAndRetryIncludingNoop(bool noop)
    {
        var first = await Create();
        var request = Request(first);
        var before = await catalog.LoadTableAsync(Name);
        using var started = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var writer = Task.Run(() => Merge(request, (_, directory, _) =>
        {
            var data = Data(directory, noop);
            started.Set();
            if (!release.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
            return data;
        }));
        try
        {
            Assert.True(started.Wait(TimeSpan.FromSeconds(10)));
            var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
            Assert.Equal("fenced", replacement.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid).Status);
            Assert.Equal("already-fenced", replacement.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid).Status);
            var recovery = replacement.RecoverMergeStaging(Name, request.OperationId);
            Assert.Equal(1, recovery.ActiveAttempts);
            Assert.True((await replacement.InspectMergePromotionAsync(Name, request.OperationId, first.TableUuid)).Fenced);
        }
        finally { release.Set(); }
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer);
        bool called = false;
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Merge(request, (_, _, _) =>
        {
            called = true;
            throw new InvalidOperationException();
        }));
        Assert.False(called);
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(before.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Empty(Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReceiptWinsFenceAndDuplicateReturnsOriginalVerifiedReceipt(bool noop)
    {
        var first = await Create();
        var request = Request(first);
        var committed = await Merge(request, (_, directory, _) => Data(directory, noop));
        var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        for (int i = 0; i < 2; i++)
        {
            var result = replacement.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid);
            Assert.Equal("already-committed", result.Status);
            Assert.Equal(committed with { Replayed = true }, result.Receipt);
        }
        Assert.False(HasTable("qengine_iceberg_merge_fences"));
    }

    [Fact]
    public async Task NonDataReceiptIsAConflictAndLegacyFenceStillBlocksPublication()
    {
        var first = await Create();
        Execute("UPDATE qengine_iceberg_commits SET kind='schema'");
        Assert.Throws<IcebergConflictException>(() => catalog.FenceMergeUnacknowledged(Name, first.OperationId, first.TableUuid));
        Assert.False(HasTable("qengine_iceberg_merge_fences"));
        var request = Request(first);
        catalog.FenceUnacknowledged(Name, request.OperationId);
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Merge(request, (_, directory, _) => Data(directory, true)));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
    }

    [Fact]
    public async Task AlreadyCommittedUsesTheSameStrictMetadataVerificationAsReconcile()
    {
        var first = await Create();
        var request = Request(first);
        await Merge(request, (_, directory, _) => Data(directory, true));
        var table = await catalog.LoadTableAsync(Name);
        var metadata = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!.AsObject();
        var log = metadata["snapshot-log"]!.AsArray();
        log.Insert(0, new JsonObject { ["timestamp-ms"] = 0, ["snapshot-id"] = long.MaxValue });
        File.WriteAllText(catalog.Files.Resolve(table.MetadataLocation), metadata.ToJsonString());
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => catalog.ReconcileVerifiedAsync(Name, request.OperationId));
        Assert.Throws<IcebergCommitUnknownException>(() => catalog.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid));
        Assert.False(HasTable("qengine_iceberg_merge_fences"));
    }

    [Fact]
    public async Task ConcurrentPublicationAndFenceHaveOneDurableWinner()
    {
        var first = await Create();
        for (int iteration = 0; iteration < 12; iteration++)
        {
            // A real writer waits after it has registered and staged, then races a replacement.
            var request = Request(first);
            using var staged = new ManualResetEventSlim();
            using var race = new ManualResetEventSlim();
            var writer = Task.Run(async () =>
            {
                try
                {
                    return await Merge(request, (_, directory, _) =>
                    {
                        var data = Data(directory, true);
                        staged.Set();
                        if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                        return data;
                    });
                }
                catch (IcebergCommitUnknownException) { return null; }
            });
            Assert.True(staged.Wait(TimeSpan.FromSeconds(10)));
            var fencer = Task.Run(() =>
            {
                if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                return catalog.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid);
            });
            race.Set();
            var result = await fencer;
            var written = await writer;
            Assert.Contains(result.Status, new[] { "fenced", "already-committed" });
            Assert.Equal(result.Status == "already-committed", written is not null);
            Assert.Equal(written is not null, catalog.Reconcile(Name, request.OperationId) is not null);
        }

    }

    [Fact]
    public async Task OnlyMatchingRegisteredIdentityAuthorizesFenceAndUnrelatedWritesContinue()
    {
        var first = await Create();
        string[] otherName = ["db", "other"];
        var other = await Create(otherName);
        var operation = Guid.NewGuid();
        using var staging = catalog.StartMergeStaging("db", "orders", first.TableUuid, operation);
        Assert.Throws<IcebergConflictException>(() => catalog.FenceMergeUnacknowledged(otherName, operation, other.TableUuid));
        Assert.Throws<IcebergConflictException>(() => catalog.FenceMergeUnacknowledged(Name, operation, Guid.NewGuid().ToString("D")));
        Assert.False(HasTable("qengine_iceberg_merge_fences"));
        using var unrelatedStaging = catalog.StartMergeStaging("db", "other", other.TableUuid, operation);
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        Assert.Equal("already-fenced", catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        var unrelated = await Merge(Request(first), (_, directory, _) => Data(directory, true));
        Assert.True(unrelated.Unchanged);
        var differentTable = await Merge(Request(other) with { Identifier = otherName, OperationId = operation },
            (_, directory, _) => Data(directory, true));
        Assert.True(differentTable.Unchanged);
        Assert.Equal(unrelated with { Replayed = true }, catalog.Reconcile(Name, unrelated.OperationId));
    }

    [Fact]
    public async Task UnknownAndOldCatalogDoNotCreateFenceSchemaAndOldReceiptsRemainReadable()
    {
        var first = await Create();
        var schema = DatabaseSchema();
        var unknown = catalog.FenceMergeUnacknowledged(Name, Guid.NewGuid(), first.TableUuid);
        Assert.Equal("unknown", unknown.Status);
        Assert.Equal(schema, DatabaseSchema());
        Execute("DROP TABLE qengine_iceberg_merge_staging");
        var legacy = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        schema = DatabaseSchema();
        Assert.Equal("unknown", legacy.FenceMergeUnacknowledged(Name, Guid.NewGuid(), first.TableUuid).Status);
        Assert.Equal(schema, DatabaseSchema());
        foreach (var column in new[] { "kind", "unchanged", "input_files", "output_files", "context_sha256", "inserted", "updated", "deleted", "unchanged_rows" })
            Execute($"ALTER TABLE qengine_iceberg_commits DROP COLUMN {column}");
        Execute("DROP TRIGGER qengine_iceberg_merge_publication_family_guard; ALTER TABLE qengine_iceberg_commits DROP COLUMN operation_family");
        schema = DatabaseSchema();
        Assert.Throws<IcebergCommitUnknownException>(() => legacy.FenceMergeUnacknowledged(Name, first.OperationId, first.TableUuid));
        Assert.Equal(first.TableUuid, (await legacy.LoadTableAsync(Name)).Metadata.TableUuid);
        Assert.Equal(schema, DatabaseSchema());
    }

    [Fact]
    public async Task MissingCatalogUnsupportedCatalogGrantAndRecreatedNameFailWithoutWrites()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        using var staging = catalog.StartMergeStaging("db", "orders", first.TableUuid, operation);
        var schema = DatabaseSchema();
        Assert.Throws<UnauthorizedAccessException>(() => new IcebergLocalCatalog(root).FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        Assert.Throws<ArgumentException>(() => catalog.FenceMergeUnacknowledged(Name, Guid.Empty, first.TableUuid));
        Assert.Throws<ArgumentException>(() => catalog.FenceMergeUnacknowledged(Name, operation, "bad"));
        Assert.Throws<KeyNotFoundException>(() => catalog.FenceMergeUnacknowledged(["db", "missing"], operation, first.TableUuid));
        Assert.Equal(schema, DatabaseSchema());
        Execute("DELETE FROM iceberg_tables");
        await Create();
        Assert.Throws<IcebergConflictException>(() => catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        Assert.Equal(schema, DatabaseSchema());
        string absent = Path.Combine(root, "absent");
        Assert.Throws<DirectoryNotFoundException>(() => IcebergLocalCatalog.OpenForRecovery(absent, ["db"]).FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        Assert.False(Directory.Exists(absent));
        Directory.CreateDirectory(Path.Combine(absent, "warehouse"));
        Assert.Throws<SqliteException>(() => IcebergLocalCatalog.OpenForRecovery(absent, ["db"]).FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        Assert.False(File.Exists(Path.Combine(absent, "catalog.db")));
        Assert.Throws<SqliteException>(() => IcebergLocalCatalog.OpenForRecovery(absent, ["db"]).FenceUnacknowledged(Name, operation));
        Assert.False(File.Exists(Path.Combine(absent, "catalog.db")));
        string unsupported = Path.Combine(root, "unsupported");
        Directory.CreateDirectory(Path.Combine(unsupported, "warehouse"));
        using (var db = new SqliteConnection($"Data Source={Path.Combine(unsupported, "catalog.db")};Pooling=False")) db.Open();
        Assert.Throws<NotSupportedException>(() => IcebergLocalCatalog.OpenForRecovery(unsupported, ["db"]).FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        Assert.Empty(Directory.EnumerateFileSystemEntries(Path.Combine(unsupported, "warehouse")));
    }

    [Fact]
    public async Task LegacyReceiptInsertRollsBackPointerAndScopedFenceAllowsOtherOperations()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        using var staging = catalog.StartMergeStaging("db", "orders", first.TableUuid, operation);
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        var before = await catalog.LoadTableAsync(Name);
        using var db = Connection();
        using var tx = db.BeginTransaction();
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "UPDATE iceberg_tables SET metadata_location='must-roll-back' WHERE catalog_name='qengine' AND table_namespace='db' AND table_name='orders'";
        Assert.Equal(1, sql.ExecuteNonQuery());
        sql.CommandText = """
            INSERT INTO qengine_iceberg_commits(catalog_name,operation_id,kind,unchanged,input_files,output_files,context_sha256,
                inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location)
            SELECT catalog_name,$operation,kind,unchanged,input_files,output_files,context_sha256,
                inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location
            FROM qengine_iceberg_commits WHERE operation_id=$first
            """;
        sql.Parameters.AddWithValue("$operation", operation.ToString("D"));
        sql.Parameters.AddWithValue("$first", first.OperationId.ToString("D"));
        var error = Assert.Throws<SqliteException>(() => sql.ExecuteNonQuery());
        Assert.Contains("fenced", error.Message);
        Assert.Equal(before.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Null(catalog.Reconcile(Name, operation));
    }

    private Task<IcebergWriteReceipt> Create(string[]? identifier = null) => catalog.WriteAsync(
        new(identifier ?? Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, _, _) => new([], Digest));
    private static IcebergWriteRequest Request(IcebergWriteReceipt head) => new(Name, IcebergWriteMode.Overwrite,
        Guid.NewGuid(), "sqlMerge", head.TableUuid, head.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
    private Task<IcebergWriteReceipt> Merge(IcebergWriteRequest request, Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage) =>
        catalog.SqlMergeAsync(request, Clause, stage, _ => Digest);
    private static IcebergRewriteData Data(string directory, bool noop = false)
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
    private SqliteConnection Connection()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        return db;
    }
    private bool HasTable(string name)
    {
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = "SELECT 1 FROM sqlite_master WHERE type='table' AND name=$name";
        sql.Parameters.AddWithValue("$name", name);
        return sql.ExecuteScalar() is not null;
    }
    private string DatabaseSchema()
    {
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = "SELECT sql FROM sqlite_master ORDER BY name";
        using var rows = sql.ExecuteReader();
        var result = new List<string>();
        while (rows.Read()) if (!rows.IsDBNull(0)) result.Add(rows.GetString(0));
        return string.Join('\n', result);
    }
    private void Execute(string statement)
    {
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = statement;
        sql.ExecuteNonQuery();
    }
    public void Dispose() => Directory.Delete(root, recursive: true);
}
