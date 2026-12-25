using System.Text.Json;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed class MergeOperationFamilyTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "orders"];
    private static readonly string Digest = new('0', 64);
    private static readonly JsonElement Clause = JsonSerializer.SerializeToElement(new { actions = "synthetic-merge" });
    private readonly string root = Directory.CreateTempSubdirectory("qengine-merge-family-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public MergeOperationFamilyTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData("data")]
    [InlineData("merge")]
    [InlineData("schema")]
    [InlineData("partition")]
    [InlineData("compaction")]
    public async Task ReservedMergeRejectsOtherFamiliesEvenForNoopPublication(string family)
    {
        var first = await Create();
        var head = await catalog.LoadTableAsync(Name);
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        Assert.Throws<IcebergConflictException>(() => catalog.Publish(new("db", "orders", operation, Digest,
            head.MetadataLocation, head.MetadataLocation, first.TableUuid, first.SnapshotId, 0,
            Kind: family, Unchanged: true), default));
        Assert.Null(catalog.Reconcile(Name, operation));
        Assert.Equal("reserved", catalog.LookupMergeOperation(Name, operation, first.TableUuid).Status);
        Assert.Equal(head.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReservationRejectsAppendThatAlreadyFinishedStaging(bool noop)
    {
        var first = await Create();
        var head = await catalog.LoadTableAsync(Name);
        var operation = Guid.NewGuid();
        using var staged = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var append = Task.Run(() => Append(operation, (_, directory, _) =>
        {
            var data = Data(directory, noop);
            staged.Set();
            if (!release.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
            return data;
        }));
        try
        {
            Assert.True(staged.Wait(TimeSpan.FromSeconds(10)));
            Assert.Equal("reserved", catalog.ReserveMergeOperation(Name, operation, first.TableUuid).Status);
        }
        finally { release.Set(); }
        await Assert.ThrowsAsync<IcebergConflictException>(() => append);
        Assert.Null(catalog.Reconcile(Name, operation));
        Assert.Equal(head.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AppendWinningFirstIsAConflictForEveryMergeEntryPoint(bool noop)
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        var append = await Append(operation, (_, directory, _) => Data(directory, noop));
        Assert.Equal(append with { Replayed = true }, await catalog.ReconcileVerifiedAsync(Name, operation));
        Assert.Equal("conflict", catalog.LookupMergeOperation(Name, operation, first.TableUuid).Status);
        Assert.Throws<IcebergConflictException>(() => catalog.ReserveMergeOperation(Name, operation, first.TableUuid));
        Assert.Throws<IcebergConflictException>(() => catalog.FenceMergeUnacknowledged(Name, operation, first.TableUuid));
        bool consumed = false;
        await Assert.ThrowsAsync<IcebergConflictException>(() => Merge(Request(first, operation),
            (_, _, _) => throw new InvalidOperationException(), _ => { consumed = true; return Digest; }));
        Assert.False(consumed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RacingReservationAndAppendChooseOneOperationFamily(bool noop)
    {
        var first = await Create();
        for (int iteration = 0; iteration < 4; iteration++)
        {
            var operation = Guid.NewGuid();
            using var staged = new ManualResetEventSlim();
            using var race = new ManualResetEventSlim();
            var writer = Task.Run(async () =>
            {
                try
                {
                    return await Append(operation, (_, directory, _) =>
                    {
                        var data = Data(directory, noop);
                        staged.Set();
                        if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                        return data;
                    });
                }
                catch (IcebergConflictException) { return null; }
            });
            var reserver = Task.Run(() =>
            {
                if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                try { return catalog.ReserveMergeOperation(Name, operation, first.TableUuid); }
                catch (IcebergConflictException) { return null; }
            });
            try { Assert.True(staged.Wait(TimeSpan.FromSeconds(10))); }
            finally { race.Set(); }
            var reserved = await reserver;
            var written = await writer;
            Assert.NotEqual(reserved is null, written is null);
            Assert.Equal(written is null ? "reserved" : "conflict",
                catalog.LookupMergeOperation(Name, operation, first.TableUuid).Status);
            Assert.Equal(written is not null, catalog.Reconcile(Name, operation) is not null);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LegacyDataReceiptNeverEstablishesMergeSuccessEvenWithExactFingerprint(bool noop)
    {
        var first = await Create();
        var request = Request(first, Guid.NewGuid());
        var written = await Merge(request, (_, directory, _) => Mutation(directory, noop));
        Execute($"UPDATE qengine_iceberg_commits SET operation_family=NULL WHERE operation_id='{request.OperationId:D}'");
        byte[] before = File.ReadAllBytes(Path.Combine(root, "catalog.db"));
        Assert.Throws<IcebergCommitUnknownException>(() => catalog.LookupMergeOperation(Name, request.OperationId, first.TableUuid));
        Assert.Throws<IcebergCommitUnknownException>(() => catalog.ReserveMergeOperation(Name, request.OperationId, first.TableUuid));
        Assert.Throws<IcebergCommitUnknownException>(() => catalog.FenceMergeUnacknowledged(Name, request.OperationId, first.TableUuid));
        bool consumed = false, staged = false;
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Merge(request,
            (_, directory, _) => { staged = true; return Mutation(directory, noop); },
            _ => { consumed = true; return Digest; }));
        Assert.False(consumed);
        Assert.False(staged);
        Assert.Equal(written with { Replayed = true }, await catalog.ReconcileVerifiedAsync(Name, request.OperationId));
        Assert.Equal(before, File.ReadAllBytes(Path.Combine(root, "catalog.db")));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RecoveryReservationUpgrades085GuardWithoutRelabelingHistory(bool noop)
    {
        var first = await Create();
        Execute("DROP TRIGGER qengine_iceberg_merge_publication_family_guard; ALTER TABLE qengine_iceberg_commits DROP COLUMN operation_family");
        var recovery = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        byte[] before = File.ReadAllBytes(Path.Combine(root, "catalog.db"));
        Assert.Throws<IcebergCommitUnknownException>(() => recovery.LookupMergeOperation(Name, first.OperationId, first.TableUuid));
        Assert.Equal(first with { Replayed = true }, recovery.Reconcile(Name, first.OperationId));
        Assert.Equal(before, File.ReadAllBytes(Path.Combine(root, "catalog.db")));
        var operation = Guid.NewGuid();
        Assert.Equal("reserved", recovery.ReserveMergeOperation(Name, operation, first.TableUuid).Status);
        Assert.Equal("already-reserved", recovery.ReserveMergeOperation(Name, operation, first.TableUuid).Status);
        // Old OpenWritable migrations preserve added columns and triggers. Reopening with the
        // new writer also leaves the guard installed and never upgrades old receipts to proof.
        _ = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        Assert.Throws<IcebergCommitUnknownException>(() => recovery.LookupMergeOperation(Name, first.OperationId, first.TableUuid));
        var head = await recovery.LoadTableAsync(Name);
        using (var db = Connection())
        using (var tx = db.BeginTransaction())
        using (var sql = db.CreateCommand())
        {
            sql.Transaction = tx;
            if (!noop)
            {
                sql.CommandText = "UPDATE iceberg_tables SET metadata_location='must-roll-back'";
                sql.ExecuteNonQuery();
            }
            sql.CommandText = """
                INSERT INTO qengine_iceberg_commits(catalog_name,operation_id,kind,unchanged,input_files,output_files,context_sha256,
                    inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location)
                SELECT catalog_name,$operation,kind,unchanged,input_files,output_files,context_sha256,
                    inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location
                FROM qengine_iceberg_commits WHERE operation_id=$first
                """;
            sql.Parameters.AddWithValue("$operation", operation.ToString("D"));
            sql.Parameters.AddWithValue("$first", first.OperationId.ToString("D"));
            Assert.Contains("reserved for SQL MERGE", Assert.Throws<SqliteException>(() => sql.ExecuteNonQuery()).Message);
        }
        Assert.Equal(head.MetadataLocation, (await recovery.LoadTableAsync(Name)).MetadataLocation);
        Assert.Null(recovery.Reconcile(Name, operation));
        Assert.Equal("reserved", recovery.LookupMergeOperation(Name, operation, first.TableUuid).Status);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Delayed085ReceiptInsertRollsBackPointerBeforeAndAfterMergePublication(bool noop, bool published)
    {
        var first = await Create();
        var operation = Guid.NewGuid();
        catalog.ReserveMergeOperation(Name, operation, first.TableUuid);
        IcebergWriteReceipt? committed = published
            ? await Merge(Request(first, operation), (_, directory, _) => Mutation(directory, noop)) : null;
        var head = await catalog.LoadTableAsync(Name);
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
            // Exact 0.85 column shape: it cannot supply operation_family. Also bypasses any
            // managed preflight so the durable SQLite guard is the only protection here.
            sql.CommandText = """
                INSERT INTO qengine_iceberg_commits(catalog_name,operation_id,kind,unchanged,input_files,output_files,context_sha256,
                    inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location)
                SELECT catalog_name,$operation,kind,unchanged,input_files,output_files,context_sha256,
                    inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location
                FROM qengine_iceberg_commits WHERE operation_id=$first
                """;
            sql.Parameters.AddWithValue("$operation", operation.ToString("D"));
            sql.Parameters.AddWithValue("$first", first.OperationId.ToString("D"));
            Assert.Contains("SQL MERGE", Assert.Throws<SqliteException>(() => sql.ExecuteNonQuery()).Message);
        }
        Assert.Equal(head.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Equal(committed is null ? "reserved" : "committed",
            catalog.LookupMergeOperation(Name, operation, first.TableUuid).Status);
        Assert.Equal(committed is null ? null : committed with { Replayed = true }, catalog.Reconcile(Name, operation));
    }

    [Fact]
    public async Task PublishedMergeWithoutReservationAlsoRejectsDelayed085Insert()
    {
        var first = await Create();
        var request = Request(first, Guid.NewGuid());
        await Merge(request, (_, directory, _) => Mutation(directory, true));
        using var db = Connection();
        using var tx = db.BeginTransaction();
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "UPDATE iceberg_tables SET metadata_location='must-roll-back'";
        sql.ExecuteNonQuery();
        sql.CommandText = """
            INSERT INTO qengine_iceberg_commits(catalog_name,operation_id,kind,unchanged,input_files,output_files,context_sha256,
                inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location)
            SELECT catalog_name,operation_id,kind,unchanged,input_files,output_files,context_sha256,
                inserted,updated,deleted,unchanged_rows,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location
            FROM qengine_iceberg_commits WHERE operation_id=$operation
            """;
        sql.Parameters.AddWithValue("$operation", request.OperationId.ToString("D"));
        Assert.Contains("already published", Assert.Throws<SqliteException>(() => sql.ExecuteNonQuery()).Message);
        Assert.Equal("committed", catalog.LookupMergeOperation(Name, request.OperationId, first.TableUuid).Status);
    }

    private Task<IcebergWriteReceipt> Create() => catalog.WriteAsync(new(Name, IcebergWriteMode.Create,
        Guid.NewGuid(), Schema), (_, _, _) => new([], Digest));
    private Task<IcebergWriteReceipt> Append(Guid operation, Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage) =>
        catalog.WriteAsync(new(Name, IcebergWriteMode.Append, operation, Schema), stage);
    private static IcebergWriteRequest Request(IcebergWriteReceipt first, Guid operation) => new(Name,
        IcebergWriteMode.Overwrite, operation, "sqlMerge", first.TableUuid, first.SnapshotId, true,
        ExpectedSchemaId: 0, ExpectedSpecId: 0);
    private Task<IcebergWriteReceipt> Merge(IcebergWriteRequest request,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<CancellationToken, string>? digest = null) => catalog.SqlMergeAsync(request, Clause, stage, digest ?? (_ => Digest));
    private static IcebergRewriteData Mutation(string directory, bool noop) => new(Data(directory, noop), 0, noop ? 0 : 1);
    private static IcebergStagedData Data(string directory, bool noop)
    {
        if (noop) return new([], Digest);
        string path = Path.Combine(directory, "part.parquet");
        File.WriteAllText(path, "data");
        return new([new IcebergDataFile
        {
            FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET", RecordCount = 1, FileSizeInBytes = 4,
            Partition = new Dictionary<int, object?>(), Content = IcebergFileContent.Data
        }], Digest);
    }
    private SqliteConnection Connection()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        return db;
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
