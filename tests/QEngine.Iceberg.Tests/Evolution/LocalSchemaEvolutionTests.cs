using Microsoft.Data.Sqlite;
using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests.Evolution;

public sealed class LocalSchemaEvolutionTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-schema-evolution-").FullName;
    private readonly IcebergLocalCatalog _catalog;
    private readonly string[] _identifier = ["lab", "events"];
    private readonly string _initialLocation;
    private readonly Guid _dataOperationId = Guid.NewGuid();

    public LocalSchemaEvolutionTests()
    {
        _catalog = IcebergLocalCatalog.OpenWritable(_root, ["lab"]);
        _catalog.CreateNamespace("lab");
        var directory = Path.Combine(_catalog.Files.Warehouse, "lab", "events", "metadata");
        Directory.CreateDirectory(directory);
        var metadata = IcebergSnapshotCommit.InitialMetadata(new Uri(Path.GetDirectoryName(directory)!).AbsoluteUri, SchemaEvolutionTests.Schema);
        var path = Path.Combine(directory, "v1.metadata.json");
        File.WriteAllText(path, metadata.RawJson.GetRawText());
        _initialLocation = new Uri(path).AbsoluteUri;
        _catalog.Publish(new("lab", "events", _dataOperationId, "fixture-create", null, _initialLocation, metadata.TableUuid, null, 0), default);
    }

    [Fact]
    public async Task PublishesSchemaOnlyAndReplaysAfterLaterChangesAndReopen()
    {
        var original = await _catalog.LoadTableAsync(_identifier);
        var request = Request(original, SchemaEvolutionTests.Packet());
        var receipt = await _catalog.EvolveSchemaAsync(request);
        Assert.False(receipt.Replayed);
        Assert.False(receipt.Unchanged);
        Assert.Equal(1, receipt.Rows);
        Assert.Null(receipt.SnapshotId);
        var evolved = await _catalog.LoadTableAsync(_identifier);
        Assert.NotEqual(_initialLocation, evolved.MetadataLocation);
        Assert.Equal(0, evolved.Metadata.LastSequenceNumber);
        Assert.Empty(evolved.Metadata.Snapshots);
        Assert.Empty(evolved.Metadata.SnapshotLog);
        Assert.Equal(_initialLocation, Assert.Single(evolved.Metadata.MetadataLog).MetadataFile);
        Assert.Equal(1, evolved.Metadata.CurrentSchemaId);
        await _catalog.EvolveSchemaAsync(Request(evolved, [new("add", "later", Type: "long")]));
        var reopened = IcebergLocalCatalog.OpenWritable(_root, ["lab"]);
        var proof = reopened.ReconcileSchema(_identifier, request.OperationId);
        Assert.Equal(receipt with { Replayed = true }, proof);
        Assert.Equal(proof, await reopened.EvolveSchemaAsync(request));
        Assert.Equal(2, (await reopened.LoadTableAsync(_identifier)).Metadata.CurrentSchemaId);
        Assert.Equal("schema", proof!.Kind);
        Assert.Equal(proof, reopened.Reconcile(_identifier, request.OperationId));
        Assert.Throws<IcebergConflictException>(() => reopened.ReconcileSchema(_identifier, _dataOperationId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => reopened.EvolveSchemaAsync(request with { Changes = [new("drop", "label")] }));
        await Assert.ThrowsAsync<IcebergConflictException>(() => reopened.EvolveSchemaAsync(request with { ExpectedSchemaId = 1 }));
    }

    [Fact]
    public async Task PersistsNoopProofWithoutChangingEitherCatalogLocation()
    {
        var original = await _catalog.LoadTableAsync(_identifier);
        var request = Request(original, [new("move_first", "id")]);
        var receipt = await _catalog.EvolveSchemaAsync(request);
        Assert.True(receipt.Unchanged);
        Assert.Equal(0, receipt.Rows);
        Assert.Equal(_initialLocation, (await _catalog.LoadTableAsync(_identifier)).MetadataLocation);
        using (var db = Connection())
        using (var command = db.CreateCommand())
        {
            command.CommandText = "SELECT previous_metadata_location FROM iceberg_tables WHERE table_name='events'";
            Assert.IsType<DBNull>(command.ExecuteScalar());
        }
        await _catalog.EvolveSchemaAsync(Request(original, [new("rename", "label", To: "note")]));
        var proof = _catalog.ReconcileSchema(_identifier, request.OperationId)!;
        Assert.True(proof.Unchanged);
        Assert.True(proof.Replayed);
        Assert.Equal(0, proof.Rows);
    }

    [Fact]
    public async Task RejectsBadChangesAndStaleBasesBeforeCreatingProofOrMetadata()
    {
        var original = await _catalog.LoadTableAsync(_identifier);
        var request = Request(original, [new("add", "extra", Type: "string"), new("promote", "id", Type: "string")]);
        var before = Directory.GetFiles(Path.GetDirectoryName(new Uri(_initialLocation).LocalPath)!);
        await Assert.ThrowsAsync<ArgumentException>(() => _catalog.EvolveSchemaAsync(request));
        Assert.Null(_catalog.ReconcileSchema(_identifier, request.OperationId));
        Assert.Equal(before, Directory.GetFiles(Path.GetDirectoryName(new Uri(_initialLocation).LocalPath)!));
        await Assert.ThrowsAsync<IcebergConflictException>(() => _catalog.EvolveSchemaAsync(Request(original, [new("add", "extra", Type: "string")]) with { ExpectedTableUuid = Guid.NewGuid().ToString("D") }));
        await Assert.ThrowsAsync<IcebergConflictException>(() => _catalog.EvolveSchemaAsync(Request(original, [new("add", "extra", Type: "string")]) with { ExpectedSchemaId = 99 }));
        await Assert.ThrowsAsync<OperationCanceledException>(() => _catalog.EvolveSchemaAsync(Request(original, [new("add", "extra", Type: "string")]), new(true)));
        Assert.Equal(_initialLocation, (await _catalog.LoadTableAsync(_identifier)).MetadataLocation);
    }

    [Fact]
    public async Task ReceiptFailureRollsBackHeadAndReclaimsAttemptMetadata()
    {
        var original = await _catalog.LoadTableAsync(_identifier);
        var request = Request(original, [new("rename", "label", To: "note")]);
        using var db = Connection();
        using var trigger = db.CreateCommand();
        trigger.CommandText = "CREATE TRIGGER reject_schema_receipt BEFORE INSERT ON qengine_iceberg_commits BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END";
        trigger.ExecuteNonQuery();
        await Assert.ThrowsAsync<SqliteException>(() => _catalog.EvolveSchemaAsync(request));
        Assert.Null(_catalog.ReconcileSchema(_identifier, request.OperationId));
        Assert.Equal(_initialLocation, (await _catalog.LoadTableAsync(_identifier)).MetadataLocation);
        Assert.Single(Directory.GetFiles(Path.GetDirectoryName(new Uri(_initialLocation).LocalPath)!));
    }

    [Fact]
    public async Task ConcurrentSchemaRevisionsHaveOneWinner()
    {
        var original = await _catalog.LoadTableAsync(_identifier);
        var attempts = Enumerable.Range(0, 3).Select(index => Task.Run(async () =>
        {
            try
            {
                await _catalog.EvolveSchemaAsync(Request(original, [new("add", "field" + index, Type: "string")]));
                return "committed";
            }
            catch (IcebergConflictException) { return "conflict"; }
        })).ToArray();
        var outcomes = await Task.WhenAll(attempts);
        Assert.Single(outcomes, outcome => outcome == "committed");
        Assert.Equal(2, outcomes.Count(outcome => outcome == "conflict"));
        Assert.Equal(2, (await _catalog.LoadTableAsync(_identifier)).Metadata.Schemas.Count);
    }

    private IcebergSchemaEvolutionRequest Request(IcebergTable table, IReadOnlyList<IcebergSchemaChange> changes) =>
        new(_identifier, Guid.NewGuid(), table.Metadata.TableUuid, table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, changes);
    private SqliteConnection Connection()
    {
        var db = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = Path.Combine(_root, "catalog.db"), Pooling = false }.ToString());
        db.Open();
        return db;
    }
    public void Dispose() => Directory.Delete(_root, recursive: true);
}
