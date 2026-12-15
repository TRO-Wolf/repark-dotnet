using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed partial class MergeFenceTests
{
    public static TheoryData<string, string> MarkerFaults
    {
        get
        {
            var cases = new TheoryData<string, string>();
            foreach (string marker in new[] { "uncertain", "merge_reservations", "merge_fences" })
                foreach (string fault in new[] { "ignore", "erase", "redirect", "damage-receipt" })
                    cases.Add(marker, fault);
            return cases;
        }
    }

    [Theory]
    [MemberData(nameof(MarkerFaults))]
    public async Task RecoveryMarkerRequiresExactIsolatedInsert(string marker, string fault)
    {
        var first = await Create();
        var request = Request(first);
        var id = request.OperationId;
        string uuid = first.TableUuid;
        var seed = Guid.NewGuid();
        // Install the optional tables using an unrelated, valid intent.
        Assert.Equal("reserved", catalog.ReserveMergeOperation(Name, seed, uuid).Status);
        Assert.Equal("fenced", catalog.FenceMergeUnacknowledged(Name, seed, uuid).Status);
        if (marker == "merge_fences")
            Assert.Equal("reserved", catalog.ReserveMergeOperation(Name, id, uuid).Status);

        string table = "qengine_iceberg_" + marker;
        string values = marker == "uncertain" ? "NEW.catalog_name" :
            "NEW.catalog_name,NEW.namespace,NEW.table_name,NEW.table_uuid";
        string action = fault switch
        {
            "ignore" => $"BEFORE INSERT ON {table} BEGIN SELECT RAISE(IGNORE); END",
            "erase" => $"AFTER INSERT ON {table} BEGIN DELETE FROM {table} WHERE rowid=NEW.rowid; END",
            // One change on this connection, but for the wrong identity.
            "redirect" => $"""
                BEFORE INSERT ON {table} WHEN NEW.operation_id <> 'other'
                BEGIN INSERT INTO {table} VALUES({values},'other'); SELECT RAISE(IGNORE); END
                """,
            "damage-receipt" => $"AFTER INSERT ON {table} BEGIN DELETE FROM qengine_iceberg_commits; END",
            _ => throw new ArgumentException(nameof(fault))
        };
        Execute($"CREATE TRIGGER marker_fault {action};");
        var recovery = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        var error = Assert.Throws<IcebergCommitUnknownException>(() =>
        {
            if (marker == "uncertain") recovery.FenceUnacknowledged(Name, id);
            else if (marker == "merge_reservations") recovery.ReserveMergeOperation(Name, id, uuid);
            else recovery.FenceMergeUnacknowledged(Name, id, uuid);
        });
        Assert.Equal(id, error.OperationId);
        Execute("DROP TRIGGER marker_fault");
        var fresh = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        Assert.NotNull(await fresh.ReconcileVerifiedAsync(Name, first.OperationId));
        Assert.Equal("fenced", fresh.LookupMergeOperation(Name, seed, uuid).Status);
        Assert.Equal(marker == "merge_fences" ? "reserved" : "absent", fresh.LookupMergeOperation(Name, id, uuid).Status);
        using (var db = Connection())
        using (var sql = db.CreateCommand())
        {
            sql.CommandText = $"SELECT COUNT(*) FROM {table} WHERE operation_id='other'";
            Assert.Equal(0L, sql.ExecuteScalar());
        }

        if (marker == "uncertain")
        {
            fresh.FenceUnacknowledged(Name, id);
            fresh.FenceUnacknowledged(Name, id);
            Assert.Throws<IcebergCommitUnknownException>(() => fresh.LookupMergeOperation(Name, id, uuid));
        }
        else
        {
            if (marker == "merge_reservations")
                Assert.Equal("reserved", fresh.ReserveMergeOperation(Name, id, uuid).Status);
            Assert.Equal("already-reserved", fresh.ReserveMergeOperation(Name, id, uuid).Status);
            Assert.Equal("fenced", fresh.FenceMergeUnacknowledged(Name, id, uuid).Status);
            Assert.Equal("already-fenced", fresh.FenceMergeUnacknowledged(Name, id, uuid).Status);
        }
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Merge(request, (_, dir, _) => Data(dir, true)));
        Assert.Null(catalog.Reconcile(Name, id));
        Assert.Equal(first.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
    }
}
