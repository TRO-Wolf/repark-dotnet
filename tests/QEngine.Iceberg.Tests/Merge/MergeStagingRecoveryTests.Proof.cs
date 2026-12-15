using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed partial class MergeStagingRecoveryTests
{
    [Theory]
    [InlineData("ignore")]
    [InlineData("redirect")]
    [InlineData("erase")]
    [InlineData("damage-receipt")]
    public async Task StagingRequiresAnExactRegistrationBeforeInvokingTheWriter(string fault)
    {
        var first = await Create();
        var request = Request(first);
        const string table = "qengine_iceberg_merge_staging";
        string trigger = fault switch
        {
            "ignore" => $"BEFORE INSERT ON {table} BEGIN SELECT RAISE(IGNORE); END",
            "redirect" => $"""
                BEFORE INSERT ON {table} WHEN NEW.attempt_id <> 'other'
                BEGIN
                    INSERT INTO {table} VALUES(NEW.catalog_name, NEW.namespace, NEW.table_name,
                        NEW.table_uuid, NEW.operation_id, 'other');
                    SELECT RAISE(IGNORE);
                END
                """,
            "erase" => $"AFTER INSERT ON {table} BEGIN DELETE FROM {table} WHERE rowid=NEW.rowid; END",
            "damage-receipt" => $"AFTER INSERT ON {table} BEGIN DELETE FROM qengine_iceberg_commits; END",
            _ => throw new ArgumentException(nameof(fault))
        };
        Execute($"CREATE TRIGGER staging_fault {trigger};");
        var warehouse = Inventory(catalog.Files.Warehouse);
        bool staged = false;
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Merge(request, (_, directory, _) =>
        {
            staged = true;
            return Data(directory);
        }));
        Assert.False(staged);
        Assert.Equal(request.OperationId, error.OperationId);
        Assert.Equal(warehouse, Inventory(catalog.Files.Warehouse));
        Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        Assert.NotNull(await catalog.ReconcileVerifiedAsync(Name, first.OperationId));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(0, catalog.RecoverMergeStaging(Name, request.OperationId).ExaminedAttempts);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WriterCleanupCannotUndoASettledMerge(bool noop)
    {
        var first = await Create();
        var request = Request(first);
        Execute("""
            CREATE TRIGGER staging_fault AFTER DELETE ON qengine_iceberg_merge_staging BEGIN
                DELETE FROM qengine_iceberg_commits WHERE operation_id=OLD.operation_id;
                UPDATE iceberg_tables SET metadata_location='damaged';
            END;
            """);
        var receipt = await Merge(request, (_, directory, _) =>
            noop ? new IcebergRewriteData(new([], Digest), 0, 0) : Data(directory));
        var fresh = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Equal(receipt with { Replayed = true }, await fresh.ReconcileVerifiedAsync(Name, request.OperationId));
        Assert.Equal(noop, receipt.Unchanged);
        Assert.Equal(receipt.SnapshotId, (await fresh.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
        Assert.Equal("committed", fresh.LookupMergeOperation(Name, request.OperationId, first.TableUuid).Status);
        var preview = fresh.RecoverMergeStaging(Name, request.OperationId);
        Assert.Equal((1, 0, 1), (preview.ExaminedAttempts, preview.EligibleAttempts, preview.SkippedAttempts));
        Assert.Single(Directory.GetFiles(Path.Combine(root, IcebergMergeStaging.DirectoryName),
            "owner.json", SearchOption.AllDirectories));
    }

    [Theory]
    [InlineData("ignore")]
    [InlineData("restore")]
    [InlineData("damage-fence")]
    public async Task RecoveryLeavesAnUnprovenRetirementIntactAndSkipsOnlyThatAttempt(string fault)
    {
        var first = await Create();
        var id = Guid.NewGuid();
        var paths = Enumerable.Range(1, 3).Select(i => Abandoned(first.TableUuid, id, $"row{i}"))
            .Order(StringComparer.Ordinal).ToArray();
        string payload = Path.Combine(paths[1], "payload", "partial.parquet");
        string expected = File.ReadAllText(payload);
        string attempt = Guid.ParseExact(Path.GetFileName(paths[1]), "N").ToString("D");
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(Name, id, first.TableUuid).Status);
        string action = fault switch
        {
            "ignore" => "SELECT RAISE(IGNORE);",
            "restore" => """
                INSERT INTO qengine_iceberg_merge_staging VALUES(OLD.catalog_name, OLD.namespace,
                    OLD.table_name, OLD.table_uuid, OLD.operation_id, OLD.attempt_id);
                """,
            "damage-fence" => "DELETE FROM qengine_iceberg_merge_fences WHERE operation_id=OLD.operation_id;",
            _ => throw new ArgumentException(nameof(fault))
        };
        string when = fault == "ignore" ? "BEFORE" : "AFTER";
        Execute($"""
            CREATE TRIGGER staging_fault {when} DELETE ON qengine_iceberg_merge_staging
            WHEN OLD.attempt_id='{attempt}' BEGIN {action} END;
            """);
        Assert.Equal(3, catalog.RecoverMergeStaging(Name, id).EligibleAttempts);
        var result = catalog.RecoverMergeStaging(Name, id, apply: true);
        Assert.Equal((3, 2, 1), (result.ExaminedAttempts, result.DeletedAttempts, result.SkippedAttempts));
        Assert.Equal((2, 8L), (result.DeletedFiles, result.DeletedBytes));
        Assert.False(Directory.Exists(paths[0]));
        Assert.Equal(expected, File.ReadAllText(payload));
        Assert.False(Directory.Exists(paths[2]));
        Execute("DROP TRIGGER staging_fault;");
        var fresh = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Equal("fenced", fresh.LookupMergeOperation(Name, id, first.TableUuid).Status);
        Assert.Equal(1, fresh.RecoverMergeStaging(Name, id, apply: true).DeletedAttempts);
        Assert.Equal(0, fresh.RecoverMergeStaging(Name, id).ExaminedAttempts);
        Assert.Null(fresh.Reconcile(Name, id));
    }

    [Theory]
    [InlineData(false, "stage")]
    [InlineData(true, "stage")]
    [InlineData(false, "receipt")]
    [InlineData(true, "receipt")]
    [InlineData(false, "redirect")]
    [InlineData(true, "redirect")]
    public async Task AnotherAttemptCannotAuthorizePublicationAfterRegistrationLoss(bool noop, string fault)
    {
        var first = await Create();
        var before = await catalog.LoadTableAsync(Name);
        var request = Request(first);
        var operation = request.OperationId;
        var unrelated = Abandoned(first.TableUuid, operation, "keep");
        var otherId = Guid.ParseExact(Path.GetFileName(unrelated), "N");
        string mutation = fault == "redirect"
            ? "UPDATE qengine_iceberg_merge_staging SET table_name='unrelated'"
            : "DELETE FROM qengine_iceberg_merge_staging";
        mutation += $" WHERE operation_id='{operation:D}' AND attempt_id<>'{otherId:D}';";
        if (fault != "stage")
        {
            Assert.Equal("reserved", catalog.ReserveMergeOperation(Name, operation, first.TableUuid).Status);
            Execute($"CREATE TRIGGER lose_registration AFTER INSERT ON qengine_iceberg_commits BEGIN {mutation} END;");
        }
        bool staged = false;
        await Assert.ThrowsAsync<IcebergConflictException>(() => Merge(request, (_, directory, _) =>
        {
            staged = true;
            if (fault == "stage") Execute(mutation);
            return noop ? new IcebergRewriteData(new([], Digest), 0, 0) : Data(directory);
        }));
        Assert.True(staged);
        var fresh = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.Equal(before.MetadataLocation, (await fresh.LoadTableAsync(Name)).MetadataLocation);
        Assert.Null(fresh.Reconcile(Name, operation));
        Assert.NotNull(await fresh.ReconcileVerifiedAsync(Name, first.OperationId));
        Assert.Equal("keep", File.ReadAllText(Path.Combine(unrelated, "payload", "partial.parquet")));
        Assert.Equal("fenced", fresh.FenceMergeUnacknowledged(Name, operation, first.TableUuid).Status);
        Assert.Equal(1, fresh.RecoverMergeStaging(Name, operation).EligibleAttempts);
        Assert.Empty(Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories));
    }

    private void Execute(string command)
    {
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = command;
        sql.ExecuteNonQuery();
    }
}
