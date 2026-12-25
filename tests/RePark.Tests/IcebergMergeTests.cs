using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Data.Sqlite;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergMergeTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-merge-tests-").FullName;
    private readonly IcebergLocalCatalog _catalog;
    private readonly string[] _name = ["test", "orders"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("value", StringType.Default, true), new Field("stamp", Int64Type.Default, true)], null);

    public IcebergMergeTests()
    {
        _catalog = IcebergLocalCatalog.OpenWritable(_root, ["test"]);
        _catalog.CreateNamespace("test");
    }

    [Fact]
    public async Task ScopedMergePreservesStampsReplaysAndDeletesOnlyWithinScope()
    {
        var created = await Create(Schema, [[1L, "a", 1L], [2L, "b", 1L], [3L, null, 1L], [9L, "outside", 1L]]);
        var request = Request(created, Scope("""{"op":"lt","left":{"col":"id"},"right":{"lit":5}}"""));
        object?[][] incoming = [[4L, "d", 2L], [2L, null, 2L], [1L, "a", 2L]];
        var result = await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 1), request);
        Assert.Equal((1, 1, 1, 2), (result.Inserted, result.Updated, result.Deleted, result.Unchanged));
        Assert.False(result.Write.Replayed);
        Assert.Equal("merge", result.Write.Kind);
        Assert.Equal(4, result.Write.Rows);
        Assert.Equal(new[] { (1L, "a", 1L), (2L, (string?)null, 2L), (4L, "d", 2L), (9L, "outside", 1L) }, await Rows());
        var replay = await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming.Reverse().ToArray(), 3), request);
        Assert.Equal(result with { Write = result.Write with { Replayed = true } }, replay);
        Assert.Equal(result.Write with { Replayed = true }, _catalog.Reconcile(_name, request.OperationId));
        var table = await _catalog.LoadTableAsync(_name);
        Assert.Equal(2, table.Metadata.Snapshots.Count);
        Assert.Equal(new[] { (1L, "a", 1L), (2L, "b", 1L), (3L, (string?)null, 1L), (9L, "outside", 1L) }, await Rows(created.SnapshotId));
        var noopRequest = request with { OperationId = Guid.NewGuid(), ExpectedSnapshotId = result.Write.SnapshotId!.Value };
        var noop = await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 2), noopRequest);
        Assert.True(noop.Write.Unchanged);
        Assert.Equal((0, 0, 0, 4), (noop.Inserted, noop.Updated, noop.Deleted, noop.Unchanged));
        Assert.Equal(2, (await _catalog.LoadTableAsync(_name)).Metadata.Snapshots.Count);
        Assert.True((await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 2), noopRequest)).Write.Replayed);
        var empty = await IcebergMerge.MergeAsync(_catalog, Input(Schema, [], 2), noopRequest with { OperationId = Guid.NewGuid() });
        Assert.Equal(3, empty.Deleted);
        Assert.Equal(new (long, string?, long)[] { (9L, "outside", 1L) }, await Rows());
    }

    [Fact]
    public async Task UpsertWithoutDeletionScopeKeepsMissingRowsAndNoopProofSurvivesLaterChanges()
    {
        var created = await Create(Schema, [[1L, "a", 1L], [2L, "b", 1L]]);
        var request = Request(created);
        var noop = await IcebergMerge.MergeAsync(_catalog, Input(Schema, [[1L, "a", 100L]], 1), request);
        Assert.True(noop.Write.Unchanged);
        Assert.Equal(2, noop.Unchanged);
        var changed = await IcebergMerge.MergeAsync(_catalog, Input(Schema, [[3L, "c", 2L]], 1), request with { OperationId = Guid.NewGuid() });
        Assert.Equal(1, changed.Inserted);
        var replay = await IcebergMerge.MergeAsync(_catalog, Input(Schema, [[1L, "a", 100L]], 1), request);
        Assert.True(replay.Write.Replayed);
        Assert.True(replay.Write.Unchanged);
        Assert.Equal(created.SnapshotId, replay.Write.SnapshotId);
        Assert.Equal(new (long, string?, long)[] { (1L, "a", 1L), (2L, "b", 1L), (3L, "c", 2L) }, await Rows());
        await Assert.ThrowsAsync<IcebergConflictException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, [[1L, "changed", 100L]], 1), request));
    }

    [Fact]
    public async Task RejectsDuplicateNullNanAndOutOfScopeSourceKeysAtomically()
    {
        var created = await Create(Schema, [[1L, "before", 1L]]);
        var scope = Scope("""{"op":"lt","left":{"col":"id"},"right":{"lit":5}}""");
        foreach (var rows in new object?[][][] { [[1L, "a", 2L], [1L, "b", 2L]], [[null, "n", 2L]], [[8L, "outside", 2L]] })
        {
            var request = Request(created, scope);
            await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, rows, 1), request));
            Assert.Null(_catalog.Reconcile(_name, request.OperationId));
        }
        var nanSchema = new Schema([new Field("id", DoubleType.Default, true), new Field("value", StringType.Default, true), new Field("stamp", Int64Type.Default, true)], null);
        await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog, Input(nanSchema, [[double.NaN, "n", 2L]], 1), Request(created)));
        Assert.Single((await _catalog.LoadTableAsync(_name)).Metadata.Snapshots);
        Assert.Equal(new (long, string?, long)[] { (1L, "before", 1L) }, await Rows());
    }

    [Fact]
    public async Task RejectsTargetDuplicateKeysAndMatchesOutsideScope()
    {
        var created = await Create(Schema, [[1L, "outside", 1L], [1L, "duplicate", 1L]]);
        await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, [[1L, "inside", 2L]], 1), Request(created)));
        var replaced = await _catalog.WriteAsync(new(_name, IcebergWriteMode.Overwrite, Guid.NewGuid(), IcebergDataWriter.SchemaJson(Schema),
            ExpectedSnapshotId: created.SnapshotId), (schema, directory, token) => Stage(Input(Schema, [[1L, "outside", 1L]], 1), schema, directory, token));
        var scope = Scope("""{"op":"eq","left":{"col":"value"},"right":{"lit":"inside"}}""");
        var request = Request(replaced, scope);
        await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, [[1L, "inside", 2L]], 1), request));
        Assert.Null(_catalog.Reconcile(_name, request.OperationId));
        Assert.Equal(new (long, string?, long)[] { (1L, "outside", 1L) }, await Rows());
    }

    [Fact]
    public async Task PreservesMicrosecondTimestampStampsAndTreatsNanValuesAsEqual()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("value", DoubleType.Default, true),
            new Field("stamp", new TimestampType(TimeUnit.Microsecond, "UTC"), true)], null);
        const long original = 1_700_000_000_123_456;
        var created = await Create(schema, [[1L, double.NaN, original]]);
        var request = Request(created);
        var noop = await IcebergMerge.MergeAsync(_catalog, Input(schema, [[1L, double.NaN, original + 1]], 1), request);
        Assert.True(noop.Write.Unchanged);
        var changed = await IcebergMerge.MergeAsync(_catalog, Input(schema, [[2L, 2.5, original + 100], [1L, double.NaN, original + 1]], 1), request with { OperationId = Guid.NewGuid() });
        Assert.Equal((1, 0, 0, 1), (changed.Inserted, changed.Updated, changed.Deleted, changed.Unchanged));
        var table = await _catalog.LoadTableAsync(_name);
        var observed = new Dictionary<long, long>();
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch)
                for (var row = 0; row < batch.Length; row++) observed.Add(((Int64Array)batch.Column(0)).GetValue(row)!.Value, ((TimestampArray)batch.Column(2)).GetValue(row)!.Value);
        Assert.Equal(original, observed[1]);
        Assert.Equal(original + 100, observed[2]);
    }

    [Fact]
    public async Task ValidatesSchemaKeysScopesAndResourceBoundsWithoutPublishing()
    {
        var created = await Create(Schema, [[1L, "a", 1L], [2L, "b", 1L]]);
        var source = Input(Schema, [[1L, "new", 2L]], 1);
        var request = Request(created);
        foreach (var bad in new[] { request with { Keys = [] }, request with { Keys = ["id", "id"] }, request with { StampColumns = ["id"] }, request with { Keys = ["missing"] } })
            await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog, source, bad));
        await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog, source, request with { DeleteMissingIn = Scope("""{"col":"id"}""") }));
        await Assert.ThrowsAsync<IcebergConflictException>(() => IcebergMerge.MergeAsync(_catalog, source, request with { ExpectedTableUuid = Guid.NewGuid().ToString("D") }));
        foreach (var options in new[] { new IcebergMergeOptions { MaxStageBytes = 1 }, new IcebergMergeOptions { MaxDecodedBytes = 1 },
            new IcebergMergeOptions { MaxInputBytes = 1 }, new IcebergMergeOptions { MaxRows = 1 } })
            await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMerge.MergeAsync(_catalog, source, request with { OperationId = Guid.NewGuid(), Options = options }));
        var wrong = new Schema([new Field("id", Int32Type.Default, true), new Field("value", StringType.Default, true), new Field("stamp", Int64Type.Default, true)], null);
        await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog, Input(wrong, [[1, "x", 2L]], 1), request));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => IcebergMerge.MergeAsync(_catalog, source, request, new(true)));
        Assert.Single((await _catalog.LoadTableAsync(_name)).Metadata.Snapshots);
        Assert.Null(_catalog.Reconcile(_name, request.OperationId));
    }

    [Fact]
    public async Task ConcurrentIdenticalMergesPublishOnceAndReceiptFailureRollsBack()
    {
        var created = await Create(Schema, [[1L, "a", 1L]]);
        var request = Request(created);
        var attempts = Enumerable.Range(0, 2).Select(_ => Task.Run(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, [[1L, "changed", 2L]], 1), request))).ToArray();
        var outcomes = await Task.WhenAll(attempts);
        Assert.Single(outcomes, result => !result.Write.Replayed);
        Assert.Single(outcomes, result => result.Write.Replayed);
        Assert.Equal(2, (await _catalog.LoadTableAsync(_name)).Metadata.Snapshots.Count);
        var current = outcomes[0].Write;
        var before = Directory.GetFiles(_catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
        using var db = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = Path.Combine(_root, "catalog.db"), Pooling = false }.ToString());
        db.Open();
        using var trigger = db.CreateCommand();
        trigger.CommandText = "CREATE TRIGGER reject_merge BEFORE INSERT ON qengine_iceberg_commits BEGIN SELECT RAISE(ABORT,'merge receipt failure'); END";
        trigger.ExecuteNonQuery();
        var failed = Request(current);
        await Assert.ThrowsAsync<SqliteException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, [[1L, "newer", 3L]], 1), failed));
        Assert.Null(_catalog.Reconcile(_name, failed.OperationId));
        Assert.Equal(before, Directory.GetFiles(_catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order());
        Assert.Equal(new (long, string?, long)[] { (1L, "changed", 2L) }, await Rows());
    }

    private Task<IcebergWriteReceipt> Create(Schema schema, object?[][] rows) => _catalog.WriteAsync(
        new(_name, IcebergWriteMode.Create, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema)),
        (target, directory, token) => Stage(Input(schema, rows, 2), target, directory, token));
    private static IcebergStagedData Stage(Relation input, IcebergSchema schema, string directory, CancellationToken token)
    {
        var data = IcebergDataWriter.WriteWithDigest(input, schema, directory, token);
        return new(data.Files, data.InputSha256);
    }
    private IcebergMergeRequest Request(IcebergWriteReceipt receipt, JsonElement? scope = null) =>
        new(_name, Guid.NewGuid(), receipt.TableUuid, receipt.SnapshotId!.Value, ["id"], ["stamp"], scope, new() { BatchRows = 2 });
    private static JsonElement Scope(string json) { using var document = JsonDocument.Parse(json); return document.RootElement.Clone(); }
    private static Relation Input(Schema schema, object?[][] rows, int batchRows)
    {
        return new(schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var offset = 0; offset < rows.Length; offset += batchRows)
            {
                token.ThrowIfCancellationRequested();
                var count = Math.Min(batchRows, rows.Length - offset);
                yield return new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                    ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Skip(offset).Take(count).Select(row => row[column]))), count);
            }
        }
    }
    private async Task<(long, string?, long)[]> Rows(long? snapshot = null)
    {
        var table = await _catalog.LoadTableAsync(_name);
        var rows = new List<(long, string?, long)>();
        foreach (var batch in QueryEngine.BindIceberg(table, snapshotId: snapshot).Read(default))
            using (batch)
                for (var row = 0; row < batch.Length; row++) rows.Add((((Int64Array)batch.Column(0)).GetValue(row)!.Value,
                    ((StringArray)batch.Column(1)).GetString(row), ((Int64Array)batch.Column(2)).GetValue(row)!.Value));
        return rows.OrderBy(row => row.Item1).ToArray();
    }
    public void Dispose() => Directory.Delete(_root, recursive: true);
}
