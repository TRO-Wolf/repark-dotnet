using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed partial class WriteStagingTests
{
    [Theory]
    [InlineData(IcebergWriteMode.Create)]
    [InlineData(IcebergWriteMode.CreateEmpty)]
    [InlineData(IcebergWriteMode.Append)]
    [InlineData(IcebergWriteMode.Append, true)]
    [InlineData(IcebergWriteMode.Overwrite)]
    public async Task FailedCommitRestoresTheMarkerAndKeepsUncertainOutput(IcebergWriteMode mode, bool epoch = false)
    {
        bool create = mode is IcebergWriteMode.Create or IcebergWriteMode.CreateEmpty;
        var head = create ? null : await Seed(Name);
        var operation = Guid.NewGuid();
        var request = new IcebergWriteRequest(Name, mode, operation, Schema, head?.TableUuid, head?.SnapshotId, !create);
        if (epoch)
            request = request with
            {
                Epoch = new(Guid.NewGuid(), Guid.NewGuid(), "main", 1, 2, "v1", null, Digest, Digest),
                EpochAttemptId = Guid.NewGuid()
            };

        // Point a deferred foreign key at the actual staging row. Retirement
        // succeeds and changes only that row. COMMIT must still fail.
        string staging = create ? "qengine_iceberg_create_staging" : "qengine_iceberg_write_staging";
        string? output = null;
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => catalog.WriteAsync(request, (_, dir, _) =>
        {
            output = dir;
            Execute($"""
                CREATE TABLE fixture_child(catalog TEXT, attempt TEXT,
                    FOREIGN KEY(catalog,attempt) REFERENCES {staging}(catalog_name,attempt_id)
                    DEFERRABLE INITIALLY DEFERRED);
                INSERT INTO fixture_child SELECT catalog_name,attempt_id FROM {staging}
                    WHERE operation_id='{operation:D}';
                """);
            return mode == IcebergWriteMode.CreateEmpty ? new([], Digest) : Stage(dir);
        }));
        Assert.Equal(operation, error.OperationId);
        Assert.Equal(787, Assert.IsType<SqliteException>(error.InnerException).SqliteExtendedErrorCode);
        Assert.True(Directory.Exists(output));
        if (mode != IcebergWriteMode.CreateEmpty) Assert.Equal("data", File.ReadAllText(Path.Combine(output!, "part.parquet")));
        var reopened = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Null(reopened.Reconcile(Name, operation));
        Assert.Equal(new IcebergCreationInventory(!create, create ? 1 : 0), reopened.InspectCreation(Name));
        if (create)
        {
            var metadata = Path.Combine(Directory.GetParent(output!)!.Parent!.FullName, "metadata");
            Assert.Single(Directory.GetFiles(metadata, "*.metadata.json"));
        }
        else
        {
            var inventory = await reopened.InspectMetadataAsync(Name);
            Assert.Equal(head!.SnapshotId, inventory.SnapshotId);
            Assert.Equal(1, await Pending(epoch: epoch));
            if (epoch)
                Assert.False(reopened.WasEpochStageRejected(Name, operation, request.EpochAttemptId!.Value,
                    head.TableUuid, request.Epoch!.ContextSha256));
        }
    }
}
