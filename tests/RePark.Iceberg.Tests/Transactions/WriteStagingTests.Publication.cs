using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed partial class WriteStagingTests
{
    [Theory]
    [InlineData("DELETE FROM qengine_iceberg_commits WHERE operation_id=OLD.operation_id")]
    [InlineData("UPDATE iceberg_tables SET metadata_location=previous_metadata_location")]
    [InlineData("DELETE FROM qengine_iceberg_commits WHERE operation_id<>OLD.operation_id")]
    [InlineData("UPDATE iceberg_tables SET previous_metadata_location=NULL")]
    [InlineData("UPDATE iceberg_tables SET iceberg_type='VIEW'")]
    [InlineData("UPDATE qengine_iceberg_commits SET operation_family='other' WHERE operation_id=OLD.operation_id")]
    [InlineData("UPDATE qengine_iceberg_commits SET row_count=7 WHERE operation_id=OLD.operation_id")]
    [InlineData("UPDATE qengine_iceberg_commits SET snapshot_id=NULL WHERE operation_id=OLD.operation_id")]
    [InlineData("UPDATE qengine_iceberg_commits SET metadata_location='other' WHERE operation_id=OLD.operation_id")]
    [InlineData("UPDATE qengine_iceberg_commits SET context_sha256='other' WHERE operation_id=OLD.operation_id")]
    [InlineData("UPDATE qengine_iceberg_commits SET fingerprint='other' WHERE operation_id=OLD.operation_id")]
    [InlineData("UPDATE qengine_iceberg_commits SET unchanged_rows=1 WHERE operation_id=OLD.operation_id")]
    public async Task PublicationRequiresTheExactHeadAndReceiptAfterRetirement(string fault)
    {
        await Seed(Name);
        var prior = await catalog.WriteAsync(new(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema),
            (_, directory, _) => Stage(directory));
        var before = await catalog.LoadTableAsync(Name);
        var files = FilesOnDisk();
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema,
            prior.TableUuid, prior.SnapshotId, true);
        Execute($"CREATE TRIGGER fault AFTER DELETE ON qengine_iceberg_write_staging BEGIN {fault}; END;");

        Task<IcebergWriteReceipt> Submit() => catalog.WriteAsync(request, (_, directory, _) => Stage(directory));
        await Assert.ThrowsAsync<IcebergConflictException>(Submit);
        var reopened = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Null(reopened.Reconcile(Name, request.OperationId));
        Assert.Equal(prior with { Replayed = true }, reopened.Reconcile(Name, prior.OperationId));
        Assert.Equal(before.MetadataSha256, (await reopened.LoadTableAsync(Name)).MetadataSha256);
        Assert.Equal(files, FilesOnDisk());

        Execute("DROP TRIGGER fault");
        var success = await Submit();
        Assert.False(success.Replayed);
        Assert.Equal(success with { Replayed = true }, await Submit());
        Assert.Equal(3, (await reopened.LoadTableAsync(Name)).Metadata.Snapshots.Count);
    }

    [Theory]
    [InlineData(IcebergWriteMode.Create)]
    [InlineData(IcebergWriteMode.CreateEmpty)]
    public async Task CreatingATableRequiresAnUnalteredInitialPointerAndSnapshot(IcebergWriteMode mode)
    {
        await Seed(["db", "other"]);
        var request = new IcebergWriteRequest(Name, mode, Guid.NewGuid(), Schema);
        Execute("""
            CREATE TRIGGER fault AFTER DELETE ON qengine_iceberg_create_staging
            BEGIN
                UPDATE qengine_iceberg_commits SET snapshot_id=coalesce(snapshot_id, 0)+1
                WHERE operation_id=OLD.operation_id;
            END;
            """);
        Task<IcebergWriteReceipt> Submit() => catalog.WriteAsync(request, (_, directory, _) =>
            mode == IcebergWriteMode.CreateEmpty ? new([], Digest) : Stage(directory));
        await Assert.ThrowsAsync<IcebergConflictException>(Submit);
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(new IcebergCreationInventory(false, 0), catalog.InspectCreation(Name));
        Execute("DROP TRIGGER fault");
        var created = await Submit();
        Assert.Equal(mode == IcebergWriteMode.CreateEmpty, created.SnapshotId is null);
        Assert.Equal(created with { Replayed = true }, await Submit());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublicationCannotEraseAnUnrelatedReader(bool unchanged)
    {
        var seed = await Seed(Name);
        var table = await catalog.LoadTableAsync(Name);
        var reader = new IcebergReaderRegistration(Guid.NewGuid(), seed.SnapshotId!.Value, table.MetadataSha256);
        await catalog.RegisterReaderAsync(Name, reader);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema);
        Execute("""
            CREATE TRIGGER fault AFTER INSERT ON qengine_iceberg_commits
            BEGIN DELETE FROM qengine_iceberg_readers; END;
            """);
        Task<IcebergWriteReceipt> Submit() => catalog.WriteAsync(request, (_, directory, _) =>
            unchanged ? new([], Digest) : Stage(directory));
        await Assert.ThrowsAsync<IcebergConflictException>(Submit);
        var reopened = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Null(reopened.Reconcile(Name, request.OperationId));
        var before = await reopened.InspectMetadataAsync(Name);
        Assert.Equal(table.MetadataSha256, before.MetadataSha256);
        Assert.Equal(1, before.Activity!.RegisteredReaders);
        Assert.Equal(0, before.Activity.DataStagingAttempts);
        Execute("DROP TRIGGER fault");
        var committed = await Submit();
        Assert.Equal(unchanged, committed.Unchanged);
        Assert.Equal(committed with { Replayed = true }, await Submit());
        Assert.Equal(unchanged ? 0 : 1, (await reopened.InspectMetadataAsync(Name)).Pinned.ManifestLists);
        reopened.ReleaseReader(Name, reader);
    }

    [Fact]
    public async Task NoOpCannotReplaceThePreviousPointer()
    {
        await Seed(Name);
        await catalog.WriteAsync(new(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema),
            (_, directory, _) => Stage(directory));
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema);
        Execute("""
            CREATE TRIGGER fault AFTER INSERT ON qengine_iceberg_commits
            BEGIN UPDATE iceberg_tables SET previous_metadata_location=NULL; END;
            """);
        Task<IcebergWriteReceipt> Submit() => catalog.WriteAsync(request, (_, _, _) => new([], Digest));
        await Assert.ThrowsAsync<IcebergConflictException>(Submit);
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Execute("DROP TRIGGER fault");
        var success = await Submit();
        Assert.True(success.Unchanged);
        Assert.Equal(success with { Replayed = true }, await Submit());
    }

    [Fact]
    public async Task IndependentCleanupCannotEraseANoOpReceipt()
    {
        await Seed(Name);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema);
        var success = await catalog.WriteAsync(request, (_, _, _) =>
        {
            Execute("""
                CREATE TRIGGER fault AFTER DELETE ON qengine_iceberg_write_staging
                BEGIN DELETE FROM qengine_iceberg_commits WHERE operation_id=OLD.operation_id; END;
                """);
            return new([], Digest);
        });
        Assert.True(success.Unchanged);
        Assert.Equal(success with { Replayed = true }, catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(1, await Pending());
    }
}
