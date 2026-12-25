using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed partial class WriteStagingTests
{
    [Theory]
    [InlineData(true, "DELETE FROM qengine_iceberg_commits")]
    [InlineData(false, "DELETE FROM qengine_iceberg_commits")]
    [InlineData(true, "DELETE FROM qengine_iceberg_create_staging")]
    [InlineData(true, "UPDATE qengine_iceberg_create_staging SET table_uuid='other'")]
    [InlineData(false, "DELETE FROM qengine_iceberg_write_staging")]
    [InlineData(false, "UPDATE qengine_iceberg_write_staging SET base_sha256='other'")]
    [InlineData(false, "UPDATE qengine_iceberg_write_staging SET kind='schema'")]
    public async Task AlteredRegistrationRefusesOutputBeforeTheCallback(bool create, string fault)
    {
        string[] other = ["db", "other"];
        var otherReceipt = await Seed(other);
        if (!create)
        {
            await Seed(Name);
            await catalog.WriteAsync(new(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema),
                (_, directory, _) => Stage(directory));
        }
        var table = create ? "qengine_iceberg_create_staging" : "qengine_iceberg_write_staging";
        Execute($"CREATE TRIGGER fault AFTER INSERT ON {table} BEGIN {fault}; END;");
        var mode = create ? IcebergWriteMode.Create : IcebergWriteMode.Append;
        var request = new IcebergWriteRequest(Name, mode, Guid.NewGuid(), Schema);
        var files = FilesOnDisk();
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request,
            (_, _, _) => throw new InvalidOperationException("Unregistered output.")));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(otherReceipt with { Replayed = true }, catalog.Reconcile(other, otherReceipt.OperationId));
        Assert.Equal(files, FilesOnDisk());
        Assert.Equal(new IcebergCreationInventory(!create, 0), catalog.InspectCreation(Name));
        if (!create) Assert.Equal(new IcebergCatalogActivity(0, 0, 0, 0, 0), (await catalog.InspectMetadataAsync(Name)).Activity);
    }

    [Fact]
    public async Task ChangedBaseDigestCannotBeConsumedByPublicationOrCleanup()
    {
        var original = await Seed(Name);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request, (_, directory, _) =>
        {
            Execute("UPDATE qengine_iceberg_write_staging SET base_sha256='other'");
            return Stage(directory);
        }));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(original.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
        Assert.Equal(1, await Pending());
        var success = await catalog.WriteAsync(request, (_, directory, _) => Stage(directory));
        Assert.False(success.Replayed);
        Assert.Equal(1, await Pending());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReinsertedAttemptPreventsPublicationAndRemainsVisible(bool create)
    {
        var prior = create ? null : await Seed(Name);
        var mode = create ? IcebergWriteMode.Create : IcebergWriteMode.Append;
        var request = new IcebergWriteRequest(Name, mode, Guid.NewGuid(), Schema);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request, (_, directory, _) =>
        {
            Execute(create ? """
                CREATE TRIGGER fault AFTER DELETE ON qengine_iceberg_create_staging
                BEGIN INSERT INTO qengine_iceberg_create_staging VALUES
                    (OLD.catalog_name,OLD.namespace,OLD.table_name,OLD.table_uuid,OLD.operation_id,OLD.attempt_id);
                END;
                """ : """
                CREATE TRIGGER fault AFTER DELETE ON qengine_iceberg_write_staging
                BEGIN INSERT INTO qengine_iceberg_write_staging VALUES
                    (OLD.catalog_name,OLD.namespace,OLD.table_name,OLD.table_uuid,OLD.kind,OLD.operation_id,
                     OLD.attempt_id,OLD.base_sha256);
                END;
                """);
            return Stage(directory);
        }));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        if (create)
            Assert.Equal(new IcebergCreationInventory(false, 1), catalog.InspectCreation(Name));
        else
        {
            Assert.Equal(1, await Pending());
            Assert.Equal(prior!.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
        }
    }
}
