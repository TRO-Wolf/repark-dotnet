using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed class EpochRecoveryTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Table = ["db", "sink"];
    private static readonly string Digest = new('0', 64);
    private readonly string root = Directory.CreateTempSubdirectory("qengine-epoch-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public EpochRecoveryTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    private async Task<IcebergWriteRequest> Request()
    {
        var head = await catalog.WriteAsync(new(Table, IcebergWriteMode.CreateEmpty, Guid.NewGuid(), Schema),
            (_, _, _) => new([], Digest));
        return new(Table, IcebergWriteMode.Append, Guid.NewGuid(), Schema, head.TableUuid, head.SnapshotId, true,
            new IcebergEpoch(Guid.NewGuid(), Guid.NewGuid(), "main", 1, 2, "v1", null, Digest, Digest))
        { EpochAttemptId = Guid.NewGuid() };
    }

    private static bool Rejected(IcebergLocalCatalog catalog, IcebergWriteRequest request) =>
        catalog.WasEpochStageRejected(request.Identifier, request.OperationId, request.EpochAttemptId!.Value,
            request.ExpectedTableUuid!, request.Epoch!.ContextSha256);

    private void Execute(string statement)
    {
        using var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        sql.CommandText = statement;
        sql.ExecuteNonQuery();
    }

    private Task Reject(IcebergWriteRequest request) =>
        catalog.WriteAsync(request, (_, _, _) => throw new InvalidDataException("stage limit"));

    [Fact]
    public async Task DuplicateRejectionMustMatchTheOriginalContext()
    {
        var first = await Request();
        await Assert.ThrowsAsync<InvalidDataException>(() => Reject(first));
        await Assert.ThrowsAsync<InvalidDataException>(() => Reject(first));
        var different = first with { Epoch = first.Epoch! with { ContextSha256 = new('1', 64) } };
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reject(different));
        Assert.True(Rejected(catalog, first));
        Assert.False(Rejected(catalog, different));
    }

    [Theory]
    [InlineData("BEFORE INSERT", "SELECT RAISE(IGNORE)")]
    [InlineData("AFTER INSERT", "UPDATE qengine_iceberg_epoch_rejections SET attempt_id='other' WHERE attempt_id=NEW.attempt_id")]
    [InlineData("AFTER INSERT", "DELETE FROM qengine_iceberg_epoch_rejections WHERE attempt_id<>NEW.attempt_id")]
    [InlineData("AFTER INSERT", "DELETE FROM qengine_iceberg_commits")]
    public async Task RejectionMustProveOnlyTheRequestedAttempt(string timing, string fault)
    {
        var first = await Request();
        await Assert.ThrowsAsync<InvalidDataException>(() => Reject(first));
        var next = first with { EpochAttemptId = Guid.NewGuid() };
        Execute($"CREATE TRIGGER fault {timing} ON qengine_iceberg_epoch_rejections BEGIN {fault}; END");
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reject(next));
        var reopened = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.True(Rejected(reopened, first));
        Assert.False(Rejected(reopened, next));
        Assert.Null(reopened.Reconcile(Table, first.OperationId));
        Assert.Equal(0, (await reopened.InspectMetadataAsync(Table)).Activity!.EpochStagingAttempts);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublicationMustRetireEveryRejectionExactlyOnce(bool restore)
    {
        var first = await Request();
        var second = first with { EpochAttemptId = Guid.NewGuid() };
        await Assert.ThrowsAsync<InvalidDataException>(() => Reject(first));
        await Assert.ThrowsAsync<InvalidDataException>(() => Reject(second));
        var next = first with { EpochAttemptId = Guid.NewGuid() };
        Execute(restore ? """
            CREATE TRIGGER fault AFTER DELETE ON qengine_iceberg_epoch_rejections BEGIN
                INSERT INTO qengine_iceberg_epoch_rejections VALUES(OLD.catalog_name, OLD.operation_id, OLD.attempt_id,
                    OLD.namespace, OLD.table_name, OLD.table_uuid, OLD.context_sha256);
            END
            """ : $"""
            CREATE TRIGGER fault BEFORE DELETE ON qengine_iceberg_epoch_rejections
                WHEN OLD.attempt_id='{first.EpochAttemptId:D}' BEGIN SELECT RAISE(IGNORE); END
            """);
        Task<IcebergWriteReceipt> Submit() => catalog.WriteAsync(next, (_, _, _) => new([], Digest));
        await Assert.ThrowsAsync<IcebergConflictException>(Submit);
        var reopened = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.True(Rejected(reopened, first));
        Assert.True(Rejected(reopened, second));
        Assert.False(Rejected(reopened, next));
        Assert.Null(reopened.Reconcile(Table, first.OperationId));
        Assert.Equal(0, (await reopened.InspectMetadataAsync(Table)).Activity!.EpochStagingAttempts);
        Execute("DROP TRIGGER fault");
        var receipt = await Submit();
        Assert.True(receipt.Unchanged);
        Assert.Equal(receipt with { Replayed = true }, await Submit());
        Assert.False(Rejected(reopened, first));
        Assert.False(Rejected(reopened, second));
    }

    [Fact]
    public async Task RejectedAttemptProofSurvivesRestartButCannotBeReusedForADifferentSubmission()
    {
        var request = await Request();
        Assert.False(Rejected(catalog, request));
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.WriteAsync(request, (_, _, _) =>
        {
            var activity = catalog.InspectMetadataAsync(Table).GetAwaiter().GetResult().Activity!;
            Assert.Equal(1, activity.EpochStagingAttempts);
            Assert.Equal(0, activity.DataStagingAttempts);
            Assert.False(Rejected(catalog, request));
            throw new InvalidDataException("stage limit");
        }));
        var reopened = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Equal(0, (await reopened.InspectMetadataAsync(Table)).Activity!.EpochStagingAttempts);
        Assert.True(Rejected(reopened, request));
        Assert.False(Rejected(reopened, request with { Identifier = ["db", "other"] }));
        Assert.False(Rejected(reopened, request with { OperationId = Guid.NewGuid() }));
        Assert.False(Rejected(reopened, request with { ExpectedTableUuid = Guid.NewGuid().ToString("D") }));
        Assert.False(Rejected(reopened, request with { Epoch = request.Epoch! with { ContextSha256 = new('1', 64) } }));
        Assert.Throws<UnauthorizedAccessException>(() => Rejected(IcebergLocalCatalog.OpenForRecovery(root, ["elsewhere"]), request));
        Assert.False(Rejected(IcebergLocalCatalog.OpenForRecovery(root, ["db"], "other"), request));
        await Assert.ThrowsAsync<IcebergConflictException>(() => reopened.WriteAsync(request, (_, _, _) => new([], Digest)));
        var next = request with { EpochAttemptId = Guid.NewGuid() };
        Assert.False(Rejected(reopened, next));
        await Assert.ThrowsAsync<IcebergConflictException>(() => reopened.WriteAsync(
            next with { Epoch = request.Epoch! with { ContextSha256 = new('1', 64) } }, (_, _, _) => new([], Digest)));
        var committed = await reopened.WriteAsync(next, (_, _, _) => new([], Digest));
        Assert.True(committed.Unchanged);
        Assert.Equal(0, (await reopened.InspectMetadataAsync(Table)).Activity!.EpochStagingAttempts);
        Assert.False(Rejected(reopened, request));
        Assert.Equal(committed with { Replayed = true }, await reopened.ReconcileVerifiedAsync(Table, request.OperationId));
    }

    [Fact]
    public async Task FenceOverridesPriorStagingProofAndBlocksAnotherAttempt()
    {
        var request = await Request();
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.WriteAsync(request,
            (_, _, _) => throw new InvalidDataException("stage limit")));
        catalog.FenceUnacknowledged(Table, request.OperationId);
        Assert.False(Rejected(catalog, request));
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => catalog.WriteAsync(
            request with { EpochAttemptId = Guid.NewGuid() }, (_, _, _) => new([], Digest)));
    }

    [Fact]
    public async Task NoProofForCancellationOrMalformedStagingResult()
    {
        var request = await Request();
        await Assert.ThrowsAsync<OperationCanceledException>(() => catalog.WriteAsync(request,
            (_, _, _) => throw new OperationCanceledException()));
        Assert.False(Rejected(catalog, request));
        var next = request with { EpochAttemptId = Guid.NewGuid() };
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.WriteAsync(next, (_, _, _) => new([], "bad")));
        Assert.False(Rejected(catalog, next));
        Assert.Equal(0, (await catalog.InspectMetadataAsync(Table)).Activity!.EpochStagingAttempts);
    }

    public void Dispose() => Directory.Delete(root, true);
}
