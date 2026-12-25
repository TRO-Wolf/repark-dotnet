using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Partitions;

public sealed class LocalPartitionEvolutionTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"event","required":false,"type":"date"}]}""";
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-partition-commit-").FullName;
    private readonly IcebergLocalCatalog _catalog;
    private readonly string[] _name = ["db", "events"];

    public LocalPartitionEvolutionTests()
    {
        _catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        _catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task PersistsSpecOnlyRevisionAndReplaysAfterLaterChanges()
    {
        var before = await Create();
        var request = Request(before, [new("add", "event_day", "event", "day")]);
        var receipt = await _catalog.EvolvePartitionAsync(request);
        Assert.Equal("partition", receipt.Kind);
        Assert.Equal(1, receipt.Rows);
        Assert.False(receipt.Unchanged);
        var day = await _catalog.LoadTableAsync(_name);
        Assert.Equal(before.Metadata.CurrentSnapshotId, day.Metadata.CurrentSnapshotId);
        Assert.Equal(before.Metadata.CurrentSchemaId, day.Metadata.CurrentSchemaId);
        Assert.Equal(before.Metadata.Snapshots.Count, day.Metadata.Snapshots.Count);
        Assert.Equal(before.MetadataLocation, day.Metadata.MetadataLog[^1].MetadataFile);
        var month = await _catalog.EvolvePartitionAsync(Request(day, [new("remove", "event_day"), new("add", "event_month", "event", "month")]));
        Assert.Equal(2, month.Rows);
        Assert.Equal(receipt with { Replayed = true }, await _catalog.EvolvePartitionAsync(request));
        Assert.Equal(receipt with { Replayed = true }, _catalog.Reconcile(_name, request.OperationId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => _catalog.EvolvePartitionAsync(request with { Changes = [new("add", "id_bucket", "id", "bucket[4]")] }));
        Assert.Equal(0, before.Metadata.DefaultSpecId);
    }

    [Fact]
    public async Task NoopProofLeavesPointerUnchangedAndInvalidChangesLeaveNoProof()
    {
        var before = await Create();
        var added = await _catalog.EvolvePartitionAsync(Request(before, [new("add", "id_bucket", "id", "bucket[4]")]));
        var bucket = await _catalog.LoadTableAsync(_name);
        var request = Request(bucket, [new("rename", "id_bucket", To: "id_bucket")]);
        var noop = await _catalog.EvolvePartitionAsync(request);
        Assert.True(noop.Unchanged);
        Assert.Equal(added.Rows, noop.Rows);
        Assert.Equal(bucket.MetadataLocation, (await _catalog.LoadTableAsync(_name)).MetadataLocation);
        var invalid = Request(bucket, [new("add", "another", "id", "day")]);
        await Assert.ThrowsAsync<NotSupportedException>(() => _catalog.EvolvePartitionAsync(invalid));
        Assert.Null(_catalog.Reconcile(_name, invalid.OperationId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => _catalog.EvolvePartitionAsync(request with { OperationId = Guid.NewGuid(), ExpectedSchemaId = 99 }));
        await Assert.ThrowsAsync<IcebergConflictException>(() => _catalog.EvolvePartitionAsync(request with { OperationId = Guid.NewGuid(), ExpectedSpecId = 99 }));
    }

    [Fact]
    public async Task ConcurrentEvolutionsHaveOneWinnerAndFailedReceiptReclaimsOnlyItsMetadata()
    {
        var before = await Create();
        var attempts = new[] { new IcebergPartitionChange("add", "event_day", "event", "day"), new("add", "id_bucket", "id", "bucket[4]") }
            .Select(change => Task.Run(async () =>
            {
                try { await _catalog.EvolvePartitionAsync(Request(before, [change])); return true; }
                catch (IcebergConflictException) { return false; }
            }));
        Assert.Single(await Task.WhenAll(attempts), winner => winner);
        var table = await _catalog.LoadTableAsync(_name);
        var files = Directory.GetFiles(_catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
        using var db = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = Path.Combine(_root, "catalog.db"), Pooling = false }.ToString());
        db.Open();
        using var trigger = db.CreateCommand();
        trigger.CommandText = "CREATE TRIGGER fail_partition BEFORE INSERT ON qengine_iceberg_commits BEGIN SELECT RAISE(ABORT,'partition receipt failure'); END";
        trigger.ExecuteNonQuery();
        var currentName = table.Metadata.PartitionSpecs.Single(spec => spec.SpecId == table.Metadata.DefaultSpecId).Fields[0].Name;
        var request = Request(table, [new("rename", currentName, To: "renamed_partition")]);
        await Assert.ThrowsAsync<SqliteException>(() => _catalog.EvolvePartitionAsync(request));
        Assert.Equal(files, Directory.GetFiles(_catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order());
        Assert.Null(_catalog.Reconcile(_name, request.OperationId));
        Assert.Equal(table.MetadataLocation, (await _catalog.LoadTableAsync(_name)).MetadataLocation);
    }

    private async Task<IcebergTable> Create()
    {
        await _catalog.WriteAsync(new(_name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, _, _) => new([], new string('0', 64)));
        return await _catalog.LoadTableAsync(_name);
    }
    private IcebergPartitionEvolutionRequest Request(IcebergTable table, IReadOnlyList<IcebergPartitionChange> changes) =>
        new(_name, Guid.NewGuid(), table.Metadata.TableUuid, table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, table.Metadata.DefaultSpecId, changes);
    public void Dispose() => Directory.Delete(_root, recursive: true);
}
