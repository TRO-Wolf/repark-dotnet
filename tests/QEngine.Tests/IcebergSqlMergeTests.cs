using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergSqlMergeTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-sql-merge-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private static readonly string[] Name = ["db", "target"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("amount", Int64Type.Default, true)], null);
    private const string Actions = """
        t.id = s.id
        WHEN MATCHED AND s.amount IS NULL THEN DELETE
        WHEN MATCHED AND s.amount > 0 THEN UPDATE SET amount = t.amount + s.amount
        WHEN NOT MATCHED AND s.amount IS NOT NULL THEN INSERT (id, amount) VALUES (s.id, s.amount)
        """;

    public IcebergSqlMergeTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task CountsActionsOnceAndReplaysOrderedSourceAfterAnotherPublication()
    {
        var first = await Write([[1L, 10L], [2L, 20L], [2L, 30L], [null, 40L], [3L, 50L]]);
        var request = Request(first);
        var before = await catalog.LoadTableAsync(Name);
        object?[][] changes = [[1L, null], [2L, 2L], [3L, -5L], [null, 3L], [7L, 1L], [7L, 2L], [8L, null]];
        int scans = 0;
        Relation Source() => new(Schema, token =>
        {
            scans++;
            return Input(changes).Read(token);
        });
        var result = await Merge(request, Source());
        Assert.Equal(1, scans);
        Assert.Equal((6L, 3L, 2L, 1L), (result.Rows, result.Inserted, result.Updated, result.Deleted));
        Assert.Equal(new long?[] { 1, 2, 3, 22, 32, 40, 50 }, await Amounts());
        Assert.Equal(new long?[] { 10, 20, 30, 40, 50 }, await Amounts(before));
        var winner = await Write([[9L, 90L]], append: true);
        var files = Files();
        Assert.Equal(result with { Replayed = true }, await Merge(request, Source()));
        Assert.Equal(2, scans);
        Assert.Equal(result with { Replayed = true }, await catalog.ReconcileVerifiedAsync(Name, request.OperationId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Merge(request, Input(changes.Reverse().ToArray())));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Merge(request, Input(changes), Actions.Replace("> 0", "> 1")));
        Assert.Equal(winner.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
        Assert.Equal(files, Files());
    }

    [Fact]
    public async Task InsertOnlyProbesWithoutReplacingAnyExistingFile()
    {
        var first = await Write([[1L, 10L], [null, 20L]]);
        var original = Assert.Single(await Paths());
        var result = await Merge(Request(first), Input([[1L, 9L], [1L, 8L], [2L, 3L], [2L, 4L], [null, 5L]]),
            "s.id = t.id WHEN NOT MATCHED THEN INSERT *");
        Assert.Equal(3, result.Inserted);
        Assert.Contains(original, await Paths());
        Assert.Equal(new long?[] { 3, 4, 5, 10, 20 }, await Amounts());
    }

    [Fact]
    public async Task LateDuplicateMatchCannotPublishEarlierChanges()
    {
        var first = await Write([[1L, 10L], [2L, 20L], [3L, 30L], [4L, 40L]]);
        var files = Files();
        var request = Request(first);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Merge(request, Input([[1L, 1L], [4L, 4L], [4L, 5L]])));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(files, Files());
        Assert.Equal(new long?[] { 10, 20, 30, 40 }, await Amounts());
    }

    [Fact]
    public async Task NoOpStaleGuardsBudgetsAndCancellationLeaveInventoryUnchanged()
    {
        var first = await Write([[1L, 10L], [2L, 20L]]);
        var noop = Request(first);
        var result = await Merge(noop, Input([[1L, -1L], [10L, null]]));
        Assert.True(result.Unchanged);
        Assert.Equal(first.SnapshotId, result.SnapshotId);
        var request = Request(first);
        var files = Files();
        var source = Input([[1L, 1L], [3L, 3L]]);
        var unreadable = new Relation(Schema, _ => throw new InvalidOperationException("Source must stay closed"));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Merge(request with { ExpectedSchemaId = 99 }, unreadable));
        await Assert.ThrowsAsync<ArgumentException>(() => Merge(request with { RequireExpectedSnapshot = false }, unreadable));
        await Assert.ThrowsAsync<StateLimitException>(() => Merge(request, source, options: new(MaxStateRows: 1)));
        await Assert.ThrowsAsync<StateLimitException>(() => Merge(request, source, options: new(MaxMemoryBytes: 1024)));
        await Assert.ThrowsAsync<InvalidDataException>(() => Merge(request, source, bytes: 1));
        using var stop = new CancellationTokenSource();
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Merge(request, source, token: stop.Token));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(files, Files());
    }

    [Fact]
    public async Task LargeSourceRangeRetainsDisjointFilesAndStreamsMoreTargetRowsThanStateLimit()
    {
        await Write(Enumerable.Range(0, 300).Select(i => new object?[] { (long)i, (long)i }).ToArray());
        var head = await Write([[10_000L, 90L]], append: true);
        var original = await Paths();
        var changes = Input(Enumerable.Range(0, 100).Select(i => new object?[] { (long)i, 1L }).ToArray());
        var result = await Merge(Request(head), changes, options: new(BatchSize: 7, MaxStateRows: 100));
        Assert.Equal(100, result.Updated);
        Assert.Single(original.Intersect(await Paths()));
        var expected = Enumerable.Range(0, 300).Select(i => (long?)(i < 100 ? i + 1 : i)).Append(90L).Order();
        Assert.Equal(expected, await Amounts());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CompositeReplayPreservesGuardsAndSkipsCrossPairFiles(bool spill)
    {
        var scratch = Directory.CreateDirectory(Path.Combine(root, "spill")).FullName;
        var options = new EngineOptions(MaxStateRows: spill ? 1 : 10, SpillDirectory: spill ? scratch : null);
        await Write([[1L, 20L]]);
        var disjoint = Assert.Single(await Paths());
        var head = await Write([[1L, 10L], [2L, 20L]], append: true);
        const string clause = "t.id=s.id AND s.amount=t.amount WHEN MATCHED THEN UPDATE SET amount=t.amount+1 " +
            "WHEN NOT MATCHED THEN INSERT *";
        var request = Request(head);
        object?[][] rows = [[1L, 10L], [2L, 20L], [null, 10L], [1L, null], [2L, 10L], [2L, 10L]];
        var result = await Merge(request, Input(rows), clause, options);
        Assert.Equal((2L, 4L, 0L), (result.Updated, result.Inserted, result.Deleted));
        Assert.Contains(disjoint, await Paths());
        Assert.Equal(new long?[] { null, 10, 10, 10, 11, 20, 21 }, await Amounts());
        await Write([[9L, 9L]], append: true);
        var inventory = Files();
        Assert.Equal(result with { Replayed = true }, await Merge(request, Input(rows), clause, options));
        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            Merge(request, Input(rows), clause.Replace(" AND s.amount=t.amount", ""), options));
        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            Merge(request, Input(rows.Reverse().ToArray()), clause, options));
        Assert.Equal(inventory, Files());
        Assert.Empty(Directory.EnumerateFileSystemEntries(scratch));
    }

    [Fact]
    public async Task CancelledSourceAndFailedStageReleaseSpilledState()
    {
        var scratch = Directory.CreateDirectory(Path.Combine(root, "spill")).FullName;
        var options = new EngineOptions(MaxStateRows: 1, SpillDirectory: scratch);
        var request = Request(await Write([[1L, 1L]]));
        var inventory = Files();
        using var cancellation = new CancellationTokenSource();
        var source = Input([[1L, 9L], [3L, 10L], [4L, 3L]]);
        IEnumerable<RecordBatch> Interrupt(CancellationToken token)
        {
            foreach (var batch in source.Read(token)) yield return batch;
            cancellation.Cancel();
            token.ThrowIfCancellationRequested();
        }
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Merge(request, new Relation(Schema, Interrupt), options: options, token: cancellation.Token));
        await Assert.ThrowsAsync<InvalidDataException>(() => Merge(request, source, options: options, bytes: 1));
        Assert.Empty(Directory.EnumerateFileSystemEntries(scratch));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(inventory, Files());
    }

    private static IcebergWriteRequest Request(IcebergWriteReceipt head) => new(Name, IcebergWriteMode.Overwrite,
        Guid.NewGuid(), "sqlMerge", head.TableUuid, head.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);

    private Task<IcebergWriteReceipt> Merge(IcebergWriteRequest request, Relation source, string clause = Actions,
        EngineOptions? options = null, long bytes = 16L << 20, CancellationToken token = default) =>
        IcebergRowMutation.SqlMergeAsync(catalog, request, source,
            JsonSerializer.SerializeToElement(SqlPlanner.ParseMergeClause(clause, "t", "s")), options ?? new(BatchSize: 2), bytes, token: token);

    private Task<IcebergWriteReceipt> Write(object?[][] rows, bool append = false) =>
        catalog.WriteAsync(new(Name, append ? IcebergWriteMode.Append : IcebergWriteMode.Create,
            Guid.NewGuid(), IcebergDataWriter.SchemaJson(Schema)), (schema, spec, directory, token) =>
        {
            var output = IcebergDataWriter.WriteWithDigest(Input(rows), schema, spec, directory, token);
            return new(output.Files, output.InputSha256);
        });

    private static Relation Input(object?[][] rows) => new(Schema, token => rows.Chunk(13).Select(chunk =>
    {
        token.ThrowIfCancellationRequested();
        return BatchViews.Build(Schema, chunk.Length, c => ArrowValues.Build(Int64Type.Default, chunk.Select(r => r[c])));
    }));

    private async Task<long?[]> Amounts(IcebergTable? table = null)
    {
        var values = new List<long?>();
        foreach (var batch in QueryEngine.BindIceberg(table ?? await catalog.LoadTableAsync(Name)).Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++) values.Add(((Int64Array)batch.Column(1)).GetValue(row));
        return values.Order().ToArray();
    }

    private async Task<string[]> Paths()
    {
        var paths = new List<string>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(await catalog.LoadTableAsync(Name)))
            paths.Add(task.Data.DataFile.FilePath);
        return paths.ToArray();
    }

    private string[] Files() => Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
    public void Dispose() => Directory.Delete(root, recursive: true);
}
