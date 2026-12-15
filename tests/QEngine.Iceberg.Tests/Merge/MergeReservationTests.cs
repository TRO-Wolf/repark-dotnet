using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed class MergeReservationTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "orders"];
    private static readonly JsonElement Clause = JsonSerializer.SerializeToElement(new { actions = "synthetic-merge" });
    private static readonly string Digest = new('0', 64);
    private readonly string root = Directory.CreateTempSubdirectory("qengine-merge-reservation-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public MergeReservationTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db", "other"]);
        catalog.CreateNamespace("db");
        catalog.CreateNamespace("other");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActivitySeparatesUnresolvedReservationsFromStagingAndFinalOutcomes(bool commit)
    {
        var first = await Create();
        var request = Request(first);
        catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid);
        var reader = new IcebergLocalCatalog(root);
        Assert.Equal(new IcebergCatalogActivity(0, 0, 0, 0, 1), (await reader.InspectMetadataAsync(Name)).Activity);
        if (commit)
        {
            await Merge(request, (_, directory, _) =>
            {
                Assert.Equal(new IcebergCatalogActivity(0, 0, 0, 1, 1),
                    reader.InspectMetadataAsync(Name).GetAwaiter().GetResult().Activity);
                return Data(directory, false);
            });
        }
        else catalog.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid);
        Assert.Equal(new IcebergCatalogActivity(0, 0, 0, 0, 0), (await reader.InspectMetadataAsync(Name)).Activity);
    }

    [Fact]
    public async Task LostReservationResponseIsDurableAndAuthorizesFenceBeforeAnyRegistration()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        var warehouse = Warehouse();
        Assert.False(HasTable("qengine_iceberg_merge_reservations"));
        var reserved = catalog.ReserveMergeOperation(Name, operation, Guid.Parse(first.TableUuid).ToString("N").ToUpperInvariant());
        Assert.Equal(new IcebergMergeReservationResult(operation, first.TableUuid, "reserved"), reserved);
        var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Equal(reserved with { Status = "already-reserved" }, replacement.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        Assert.Equal("fenced", replacement.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        Assert.Equal("already-fenced", replacement.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        Assert.Equal(reserved with { Status = "already-fenced" }, replacement.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Equal(warehouse, Warehouse());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PreRegistrationFenceRejectsLateWriterWithoutConsumingItsSource(bool noop)
    {
        var first = await Create();
        var request = Request(first);
        catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid);
        catalog.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid);
        var warehouse = Warehouse();
        bool staged = false, consumed = false;
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => catalog.SqlMergeAsync(request, Clause,
            (_, directory, _) => { staged = true; return Data(directory, noop); }, _ => { consumed = true; return Digest; }));
        Assert.False(staged);
        Assert.False(consumed);
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(warehouse, Warehouse());
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ReservationPreservesBothPublicationOrdersForDataAndNoop(bool noop, bool fenceFirst)
    {
        var first = await Create();
        var before = await catalog.LoadTableAsync(Name);
        var request = Request(first);
        catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid);
        using var started = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var writer = Task.Run(() => Merge(request, (_, directory, _) =>
        {
            var data = Data(directory, noop);
            started.Set();
            if (!release.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
            return data;
        }));
        var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        try
        {
            Assert.True(started.Wait(TimeSpan.FromSeconds(10)));
            if (fenceFirst)
            {
                var warehouse = Warehouse();
                Assert.Equal("fenced", replacement.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid).Status);
                Assert.Equal("already-fenced", replacement.ReserveMergeOperation(Name, request.OperationId, first.TableUuid).Status);
                Assert.Equal(1, replacement.RecoverMergeStaging(Name, request.OperationId, apply: true).ActiveAttempts);
                Assert.Equal(warehouse, Warehouse());
            }
        }
        finally { release.Set(); }
        if (fenceFirst)
        {
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer);
            Assert.Null(catalog.Reconcile(Name, request.OperationId));
            Assert.Equal(before.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        }
        else
        {
            var written = await writer;
            var warehouse = Warehouse();
            var reservation = replacement.ReserveMergeOperation(Name, request.OperationId, first.TableUuid);
            Assert.Equal("already-committed", reservation.Status);
            Assert.Equal(written with { Replayed = true }, reservation.Receipt);
            var fence = replacement.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid);
            Assert.Equal("already-committed", fence.Status);
            Assert.Equal(reservation.Receipt, fence.Receipt);
            Assert.Equal(warehouse, Warehouse());
            Assert.Equal(noop, before.MetadataLocation == (await catalog.LoadTableAsync(Name)).MetadataLocation);
            Assert.False(HasTable("qengine_iceberg_merge_fences"));
        }
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        Assert.Equal(1L, Scalar("SELECT COUNT(*) FROM qengine_iceberg_merge_reservations"));
    }

    [Fact]
    public async Task ConcurrentReservationsHaveOneDurableInsertion()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        using var start = new ManualResetEventSlim();
        var tasks = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            if (!start.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
            return IcebergLocalCatalog.OpenForRecovery(root, ["db"]).ReserveMergeOperation(Name, operation, first.TableUuid);
        })).ToArray();
        start.Set();
        var results = await Task.WhenAll(tasks);
        Assert.Single(results, result => result.Status == "reserved");
        Assert.Equal(7, results.Count(result => result.Status == "already-reserved"));
        Assert.Equal(1L, Scalar("SELECT COUNT(*) FROM qengine_iceberg_merge_reservations"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConcurrentReservedWriterAndFenceHaveOneDurableWinner(bool noop)
    {
        for (int iteration = 0; iteration < 6; iteration++)
        {
            string[] name = ["db", "race_" + iteration];
            var first = await Create(name);
            var request = Request(first) with { Identifier = name };
            catalog.ReserveMergeOperation(name, request.OperationId, first.TableUuid);
            using var staged = new ManualResetEventSlim();
            using var race = new ManualResetEventSlim();
            var writer = Task.Run(async () =>
            {
                try
                {
                    return await Merge(request, (_, directory, _) =>
                    {
                        var data = Data(directory, noop);
                        staged.Set();
                        if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                        return data;
                    });
                }
                catch (IcebergCommitUnknownException) { return null; }
            });
            var fencer = Task.Run(() =>
            {
                if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                return catalog.FenceMergeUnacknowledged(name, request.OperationId, first.TableUuid);
            });
            try { Assert.True(staged.Wait(TimeSpan.FromSeconds(10))); }
            finally { race.Set(); }
            var result = await fencer;
            var written = await writer;
            Assert.Contains(result.Status, new[] { "fenced", "already-committed" });
            Assert.Equal(result.Status == "already-committed", written is not null);
            Assert.Equal(written is not null, catalog.Reconcile(name, request.OperationId) is not null);
            Assert.Equal(result.Status == "fenced" ? "already-fenced" : "already-committed",
                catalog.ReserveMergeOperation(name, request.OperationId, first.TableUuid).Status);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LegacyGlobalUncertaintyNeverCreatesOrAffirmsReservation(bool alreadyReserved)
    {
        var first = await Create();
        string[] other = ["other", "orders"];
        await Create(other);
        var operation = Guid.NewGuid();
        if (alreadyReserved) catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        catalog.FenceUnacknowledged(other, operation);
        var schema = DatabaseSchema();
        var warehouse = Warehouse();
        Assert.Throws<IcebergCommitUnknownException>(() => catalog.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Equal(schema, DatabaseSchema());
        Assert.Equal(warehouse, Warehouse());
        Assert.Equal(alreadyReserved, HasTable("qengine_iceberg_merge_reservations"));
        if (alreadyReserved) Assert.Equal(1L, Scalar("SELECT COUNT(*) FROM qengine_iceberg_merge_reservations"));
        Assert.Equal(alreadyReserved ? "fenced" : "unknown", catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        if (alreadyReserved) Assert.Equal("already-fenced", catalog.ReserveMergeOperation(Name, operation, first.TableUuid).Status);
        Execute($"INSERT INTO qengine_iceberg_uncertain(catalog_name,operation_id) VALUES('qengine','{first.OperationId:D}')");
        Assert.Throws<IcebergConflictException>(() => catalog.ReserveMergeOperation(Name, first.OperationId, first.TableUuid));
    }

    [Fact]
    public async Task RecreatedTableCannotUseOldReservationAndMayReserveItsOwnIdentity()
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        Execute("DELETE FROM iceberg_tables");
        var recreated = await Create();
        var warehouse = Warehouse();
        Assert.Throws<IcebergConflictException>(() => catalog.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Throws<IcebergConflictException>(() => catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        Assert.Equal("unknown", catalog.FenceMergeUnacknowledged(Name, operation, recreated.TableUuid).Status);
        Assert.False(HasTable("qengine_iceberg_merge_fences"));
        Assert.Equal("reserved", catalog.ReserveMergeOperation(Name, operation, recreated.TableUuid).Status);
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(Name, operation, recreated.TableUuid).Status);
        Assert.Equal(2L, Scalar("SELECT COUNT(*) FROM qengine_iceberg_merge_reservations"));
        Assert.Equal(warehouse, Warehouse());
    }

    [Fact]
    public async Task ReservationsAndRegistrationsAreScopedAcrossTablesNamespacesAndCatalogs()
    {
        var first = await Create();
        string[] otherTable = ["db", "other"], otherNamespace = ["other", "orders"];
        var second = await Create(otherTable);
        var third = await Create(otherNamespace);
        var operation = Guid.NewGuid();
        var dbOnly = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        dbOnly.ReserveMergeOperation(Name, operation, first.TableUuid);
        Assert.Equal("unknown", catalog.FenceMergeUnacknowledged(otherTable, operation, second.TableUuid).Status);
        Assert.Equal("unknown", catalog.FenceMergeUnacknowledged(otherNamespace, operation, third.TableUuid).Status);
        Assert.Throws<UnauthorizedAccessException>(() => dbOnly.ReserveMergeOperation(otherNamespace, operation, third.TableUuid));
        Assert.Throws<UnauthorizedAccessException>(() => dbOnly.FenceMergeUnacknowledged(otherNamespace, operation, third.TableUuid));
        using var unrelated = catalog.StartMergeStaging("other", "orders", third.TableUuid, operation);
        Assert.Equal("fenced", dbOnly.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        Assert.Equal("reserved", catalog.ReserveMergeOperation(otherTable, operation, second.TableUuid).Status);
        Assert.Equal("reserved", catalog.ReserveMergeOperation(otherNamespace, operation, third.TableUuid).Status);
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(otherTable, operation, second.TableUuid).Status);
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(otherNamespace, operation, third.TableUuid).Status);
        var alternate = IcebergLocalCatalog.OpenWritable(root, ["db"], "alternate");
        alternate.CreateNamespace("db");
        var fourth = await alternate.WriteAsync(new(Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, _, _) => new([], Digest));
        Assert.Equal("unknown", alternate.FenceMergeUnacknowledged(Name, operation, fourth.TableUuid).Status);
        Assert.Equal("reserved", alternate.ReserveMergeOperation(Name, operation, fourth.TableUuid).Status);
        Assert.Equal("fenced", alternate.FenceMergeUnacknowledged(Name, operation, fourth.TableUuid).Status);
        Assert.Equal(4L, Scalar("SELECT COUNT(*) FROM qengine_iceberg_merge_reservations"));
    }

    [Fact]
    public async Task ScopedFenceAllowsUnrelatedWriterButItsGlobalReceiptIsAConflict()
    {
        var first = await Create();
        string[] other = ["other", "orders"];
        var second = await Create(other);
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid);
        var written = await Merge(Request(second) with { Identifier = other, OperationId = operation }, (_, directory, _) => Data(directory, true));
        Assert.Equal("already-committed", catalog.ReserveMergeOperation(other, operation, second.TableUuid).Status);
        var schema = DatabaseSchema();
        Assert.Throws<IcebergConflictException>(() => catalog.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Throws<IcebergConflictException>(() => catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        Assert.Equal(schema, DatabaseSchema());
        Assert.Equal(written with { Replayed = true }, catalog.Reconcile(other, operation));
    }

    [Fact]
    public async Task FailedWriterCleanupAndAbandonedAttemptRecoveryPreserveReservation()
    {
        var first = await Create();
        var request = Request(first);
        catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Merge(request, (_, directory, _) =>
        {
            File.WriteAllText(Path.Combine(directory, "partial.parquet"), "partial");
            throw new InvalidOperationException("synthetic failed attempt");
        }));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        Assert.Equal("already-reserved", catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid).Status);
        using (var abandoned = catalog.StartMergeStaging("db", "orders", first.TableUuid, request.OperationId))
            File.WriteAllText(Path.Combine(abandoned.Payload, "partial.parquet"), "partial");
        var warehouse = Warehouse();
        catalog.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid);
        var recovered = catalog.RecoverMergeStaging(Name, request.OperationId, apply: true);
        Assert.Equal((1, 1, 7L), (recovered.DeletedAttempts, recovered.DeletedFiles, recovered.DeletedBytes));
        Assert.Equal(0, catalog.RecoverMergeStaging(Name, request.OperationId, apply: true).ExaminedAttempts);
        Assert.Equal(1L, Scalar("SELECT COUNT(*) FROM qengine_iceberg_merge_reservations"));
        Assert.Equal("already-fenced", catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid).Status);
        Assert.Equal(warehouse, Warehouse());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OlderCatalogReservationAndFenceProtectLegacyReceiptInsert(bool noop)
    {
        var first = await Create();
        Execute("DROP TRIGGER qengine_iceberg_merge_publication_family_guard; ALTER TABLE qengine_iceberg_commits DROP COLUMN operation_family");
        Execute("DROP TABLE qengine_iceberg_merge_staging");
        foreach (var column in new[] { "kind", "unchanged", "input_files", "output_files", "context_sha256", "inserted", "updated", "deleted", "unchanged_rows" })
            Execute($"ALTER TABLE qengine_iceberg_commits DROP COLUMN {column}");
        var legacy = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        var schema = DatabaseSchema();
        Assert.Throws<IcebergCommitUnknownException>(() => legacy.ReserveMergeOperation(Name, first.OperationId, first.TableUuid));
        Assert.Equal(schema, DatabaseSchema());
        var operation = Guid.NewGuid();
        var warehouse = Warehouse();
        Assert.Equal("reserved", legacy.ReserveMergeOperation(Name, operation, first.TableUuid).Status);
        Assert.False(HasTable("qengine_iceberg_merge_staging"));
        var beforeInventory = DatabaseSchema();
        Assert.Equal(1, (await legacy.InspectMetadataAsync(Name)).Activity!.UnresolvedMergeReservations);
        Assert.Equal(beforeInventory, DatabaseSchema());
        Assert.Equal("fenced", legacy.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        Assert.Equal(0, (await legacy.InspectMetadataAsync(Name)).Activity!.UnresolvedMergeReservations);
        using (var db = Connection())
        using (var tx = db.BeginTransaction())
        using (var sql = db.CreateCommand())
        {
            sql.Transaction = tx;
            if (!noop)
            {
                sql.CommandText = "UPDATE iceberg_tables SET metadata_location='must-roll-back' WHERE catalog_name='qengine' AND table_namespace='db' AND table_name='orders'";
                Assert.Equal(1, sql.ExecuteNonQuery());
            }
            sql.CommandText = """
                INSERT INTO qengine_iceberg_commits(catalog_name,operation_id,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location)
                SELECT catalog_name,$operation,namespace,table_name,fingerprint,upper(replace(table_uuid,'-','')),snapshot_id,row_count,metadata_location
                FROM qengine_iceberg_commits WHERE operation_id=$first
                """;
            sql.Parameters.AddWithValue("$operation", operation.ToString("D"));
            sql.Parameters.AddWithValue("$first", first.OperationId.ToString("D"));
            Assert.Contains("fenced", Assert.Throws<SqliteException>(() => sql.ExecuteNonQuery()).Message);
        }
        Assert.Equal(first.TableUuid, (await legacy.LoadTableAsync(Name)).Metadata.TableUuid);
        Assert.Equal("already-fenced", legacy.ReserveMergeOperation(Name, operation, first.TableUuid).Status);
        Assert.Equal(1L, Scalar("SELECT COUNT(*) FROM qengine_iceberg_commits"));
        Assert.Equal(warehouse, Warehouse());
    }

    [Fact]
    public async Task ValidationAndOrdinaryWritesNeverInstallReservationSchema()
    {
        var first = await Create();
        await Merge(Request(first), (_, directory, _) => Data(directory, true));
        var operation = Guid.NewGuid();
        var schema = DatabaseSchema();
        var warehouse = Warehouse();
        Assert.Throws<UnauthorizedAccessException>(() => new IcebergLocalCatalog(root).ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Throws<ArgumentException>(() => catalog.ReserveMergeOperation(Name, Guid.Empty, first.TableUuid));
        Assert.Throws<ArgumentException>(() => catalog.ReserveMergeOperation(Name, operation, "bad"));
        Assert.Throws<ArgumentException>(() => catalog.ReserveMergeOperation(Name, operation, Guid.Empty.ToString("D")));
        Assert.Throws<KeyNotFoundException>(() => catalog.ReserveMergeOperation(["db", "missing"], operation, first.TableUuid));
        Assert.Throws<IcebergConflictException>(() => catalog.ReserveMergeOperation(Name, operation, Guid.NewGuid().ToString("D")));
        Assert.Equal(schema, DatabaseSchema());
        Assert.Equal(warehouse, Warehouse());
        Assert.False(HasTable("qengine_iceberg_merge_reservations"));
        Execute("DELETE FROM iceberg_tables");
        await Create();
        schema = DatabaseSchema();
        Assert.Throws<IcebergConflictException>(() => catalog.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Equal(schema, DatabaseSchema());
        string absent = Path.Combine(root, "absent");
        Assert.Throws<DirectoryNotFoundException>(() => IcebergLocalCatalog.OpenForRecovery(absent, ["db"]).ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.False(Directory.Exists(absent));
        Directory.CreateDirectory(Path.Combine(absent, "warehouse"));
        Assert.Throws<SqliteException>(() => IcebergLocalCatalog.OpenForRecovery(absent, ["db"]).ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.False(File.Exists(Path.Combine(absent, "catalog.db")));
        using (var db = new SqliteConnection($"Data Source={Path.Combine(absent, "catalog.db")};Pooling=False")) db.Open();
        var unsupported = IcebergLocalCatalog.OpenForRecovery(absent, ["db"]);
        Assert.Throws<NotSupportedException>(() => unsupported.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Empty(Directory.EnumerateFileSystemEntries(Path.Combine(absent, "warehouse")));
    }

    [Theory]
    [InlineData("kind")]
    [InlineData("identity")]
    [InlineData("metadata")]
    public async Task ConflictingOrUnverifiableReceiptsFailWithoutInstallingSchema(string fault)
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
        var schema = DatabaseSchema();
        var warehouse = Warehouse();
        if (fault == "metadata")
        {
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => catalog.ReconcileVerifiedAsync(Name, first.OperationId));
            Assert.Throws<IcebergCommitUnknownException>(() => catalog.ReserveMergeOperation(Name, first.OperationId, first.TableUuid));
        }
        else Assert.Throws<IcebergConflictException>(() => catalog.ReserveMergeOperation(Name, first.OperationId, first.TableUuid));
        Assert.Equal(schema, DatabaseSchema());
        Assert.Equal(warehouse, Warehouse());
    }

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
    private string[] Warehouse() => Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories)
        .Order(StringComparer.Ordinal).Select(path => path + ":" + Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path)))).ToArray();
    private SqliteConnection Connection()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        return db;
    }
    private long Scalar(string statement)
    {
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = statement;
        return (long)sql.ExecuteScalar()!;
    }
    private bool HasTable(string name) => Scalar($"SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='{name}'") != 0;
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
