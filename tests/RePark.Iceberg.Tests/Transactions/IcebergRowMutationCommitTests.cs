using System.Text.Json;
using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed class IcebergRowMutationCommitTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "events"];
    private static readonly string Digest = new('a', 64);
    private static readonly JsonElement Predicate = JsonSerializer.SerializeToElement(new { literal = true });
    private readonly string root = Directory.CreateTempSubdirectory("qengine-mutation-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public IcebergRowMutationCommitTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task SqlMergeCannotPublishOrRecordNoOpAfterInterveningAppend(int changes)
    {
        var first = await Write(IcebergWriteMode.Create);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema,
            first.TableUuid, first.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
        IcebergWriteReceipt? winner = null;
        string? attempt = null;
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.SqlMergeAsync(request, Predicate,
            (_, directory, _) =>
            {
                attempt = directory;
                var activity = catalog.InspectMetadataAsync(Name).GetAwaiter().GetResult().Activity!;
                Assert.Equal(1, activity.MergeStagingAttempts);
                Assert.Equal(0, activity.DataStagingAttempts);
                var staged = Stage(directory, 3 + changes);
                winner = Write(IcebergWriteMode.Append).GetAwaiter().GetResult();
                return new(staged, changes, changes) { UpdatedRows = changes };
            }, _ => Digest));
        Assert.NotNull(attempt);
        Assert.False(Directory.Exists(attempt));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(winner!.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
    }

    [Theory]
    [InlineData(2, 1, 1, 0)]
    [InlineData(3, 1, 0, 2)]
    [InlineData(3, 1, 0, -1)]
    [InlineData(3, 2, 2, 2)]
    [InlineData(4, 2, 0, 1)]
    public async Task SqlMergeRejectsUnreconciledActionCounts(int staged, int matched, int inserted, int updated)
    {
        var first = await Write(IcebergWriteMode.Create);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema,
            first.TableUuid, first.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
        var before = await catalog.LoadTableAsync(Name);
        string? attempt = null;
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.SqlMergeAsync(request, Predicate,
            (_, directory, _) =>
            {
                attempt = directory;
                return new(Stage(directory, staged), matched, inserted) { UpdatedRows = updated };
            }, _ => Digest));
        Assert.NotNull(attempt);
        Assert.False(Directory.Exists(attempt));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(before.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task UpdateReplaysOnlyOriginalAssignmentsAndPredicateAfterAppend(int matched)
    {
        var initial = await Write(IcebergWriteMode.Create);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema,
            initial.TableUuid, initial.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
        int stages = 0;
        Task<IcebergWriteReceipt> Run(JsonElement predicate, int value) =>
            catalog.UpdateAsync(request, predicate, JsonSerializer.SerializeToElement(new[] { new { name = "id", expr = new { lit = value } } }),
                (_, directory, _) =>
                {
                    stages++;
                    Assert.Equal(1, catalog.InspectMetadataAsync(Name).GetAwaiter().GetResult().Activity!.DataStagingAttempts);
                    return new(Stage(directory, 3) with { InputSha256 = IcebergLocalCatalog.UpdateDigest }, matched, 0);
                });
        var result = await Run(Predicate, 7);
        Assert.Equal(matched, result.Rows);
        Assert.Equal(matched == 0, result.Unchanged);
        Assert.Equal(result.Unchanged, initial.SnapshotId == result.SnapshotId);
        var winner = await Write(IcebergWriteMode.Append);
        Assert.Equal(result with { Replayed = true }, await Run(Predicate, 7));
        Assert.Equal(result with { Replayed = true }, await catalog.ReconcileVerifiedAsync(Name, request.OperationId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(Predicate, 8));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(JsonSerializer.SerializeToElement(new { literal = false }), 7));
        Assert.Equal(1, stages);
        Assert.Equal(winner.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
    }

    [Theory]
    [InlineData(3, 4, 0, false)]
    [InlineData(3, 1, 1, false)]
    [InlineData(2, 1, 0, false)]
    [InlineData(3, 1, 0, true)]
    public async Task InvalidUpdateCannotPublishOrLeakFiles(int rows, int matched, int incoming, bool badDigest)
    {
        var initial = await Write(IcebergWriteMode.Create);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema);
        var assignments = JsonSerializer.SerializeToElement(new[] { new { name = "id", expr = new { lit = 7 } } });
        string[] Files() => Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
        var before = Files();
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.UpdateAsync(request, Predicate, assignments,
            (_, directory, _) => new(Stage(directory, rows) with
                { InputSha256 = badDigest ? Digest : IcebergLocalCatalog.UpdateDigest }, matched, incoming)));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(initial.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
        Assert.Equal(before, Files());
    }

    [Theory]
    [InlineData(true, 2, 0)]
    [InlineData(false, 2, 1)]
    [InlineData(true, 0, 0)]
    [InlineData(false, 0, 0)]
    public async Task ReplaysOnlyExactIntentAfterAnotherCommit(bool delete, long matched, long incoming)
    {
        var initial = await Write(IcebergWriteMode.Create);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema,
            initial.TableUuid, initial.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
        int stages = 0;
        Task<IcebergWriteReceipt> Run(JsonElement predicate, bool isDelete, string digest) =>
            catalog.RewriteAsync(request, predicate, isDelete, (table, directory, _) =>
            {
                Assert.Equal(initial.SnapshotId, table.Metadata.CurrentSnapshotId);
                stages++;
                return new(Stage(directory, 3 - matched + incoming), matched, incoming);
            }, (_, _, _) => digest);
        var result = await Run(Predicate, delete, Digest);
        Assert.Equal(delete ? matched : incoming, result.Rows);
        Assert.Equal(matched == 0, result.Unchanged);
        Assert.Equal(result.Unchanged, result.SnapshotId == initial.SnapshotId);
        var winner = await Write(IcebergWriteMode.Append);
        Assert.Equal(result with { Replayed = true }, await Run(Predicate, delete, Digest));
        Assert.Equal(result with { Replayed = true }, await catalog.ReconcileVerifiedAsync(Name, request.OperationId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(JsonSerializer.SerializeToElement(new { literal = false }), delete, Digest));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(Predicate, !delete, Digest));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(Predicate, delete, new string('b', 64)));
        Assert.Equal(1, stages);
        Assert.Equal(winner.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(0, true)]
    [InlineData(1, false)]
    [InlineData(1, true)]
    public async Task ConcurrentAppendDefeatsBothChangedAndUnchangedPublication(int matched, bool update)
    {
        await Write(IcebergWriteMode.Create);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema);
        IcebergWriteReceipt? winner = null;
        string? attempt = null;
        IcebergRewriteData StageAndRace(IcebergTable table, string directory, CancellationToken token)
        {
            attempt = directory;
            var staged = update ? Stage(directory, 3) with { InputSha256 = IcebergLocalCatalog.UpdateDigest } :
                Stage(directory, 3 - matched);
            winner = Write(IcebergWriteMode.Append).GetAwaiter().GetResult();
            return new(staged, matched, 0);
        }
        var assignments = JsonSerializer.SerializeToElement(new[] { new { name = "id", expr = new { lit = 7 } } });
        await Assert.ThrowsAsync<IcebergConflictException>(() => update
            ? catalog.UpdateAsync(request, Predicate, assignments, StageAndRace)
            : catalog.RewriteAsync(request, Predicate, true, StageAndRace, (_, _, _) => Digest));
        Assert.NotNull(attempt);
        Assert.False(Directory.Exists(attempt));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(winner!.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
    }

    [Fact]
    public async Task RejectsStaleGuardsBeforeStagingAndIncompleteSurvivorsBeforePublication()
    {
        var initial = await Write(IcebergWriteMode.Create);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema);
        foreach (var stale in new[] { request with { ExpectedTableUuid = Guid.NewGuid().ToString() },
            request with { RequireExpectedSnapshot = true }, request with { ExpectedSchemaId = 1 }, request with { ExpectedSpecId = 1 } })
            await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.RewriteAsync(stale, Predicate, true,
                (_, _, _) => throw new InvalidOperationException("Unexpected staging."), (_, _, _) => Digest));
        // Source has three records, but the callback accounts for only one match and one survivor.
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.RewriteAsync(request, Predicate, true,
            (_, directory, _) => new(Stage(directory, 1), 1, 0), (_, _, _) => Digest));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(initial.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
    }

    [Fact]
    public async Task SelectiveMutationReusesWholeManifestsAndKeepsEntryLineageInChangedOnes()
    {
        await catalog.WriteAsync(new(Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema), (_, directory, _) =>
        {
            var left = Stage(directory, 3);
            var right = Stage(directory, 5, "keep.parquet");
            return new([.. left.Files, .. right.Files], Digest);
        });
        await Write(IcebergWriteMode.Append);
        var pinned = await catalog.LoadTableAsync(Name);
        var original = await Inventory(pinned);
        var changed = Assert.Single(original, item => item.Manifest.AddedFilesCount == 2 &&
            item.Entry.DataFile.RecordCount == 3);
        var keep = Assert.Single(original, item => item.Entry.DataFile.RecordCount == 5);
        var whole = Assert.Single(original, item => item.Manifest.AddedFilesCount == 1);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema);
        var receipt = await catalog.RewriteAsync(request, Predicate, true, (_, directory, _) =>
            new(Stage(directory, 2), 1, 0) { ReplacedFilePaths = [changed.Entry.DataFile.FilePath] }, (_, _, _) => Digest);

        Assert.Equal(1, receipt.Rows);
        var table = await catalog.LoadTableAsync(Name);
        var snapshot = table.Metadata.SelectSnapshot()!;
        Assert.Equal(pinned.Metadata.CurrentSnapshotId, snapshot.ParentSnapshotId);
        Assert.Equal("10", snapshot.Summary["total-records"]);
        Assert.Equal("3", snapshot.Summary["total-data-files"]);
        Assert.Equal("3", snapshot.Summary["total-files-size"]);
        Assert.Equal("3", snapshot.Summary["deleted-records"]);
        Assert.Equal("2", snapshot.Summary["added-records"]);
        Assert.Equal("1", snapshot.Summary["deleted-data-files"]);
        var after = await Inventory(table);
        Assert.Equal(3, after.Count);
        Assert.DoesNotContain(after, item => item.Entry.DataFile.FilePath == changed.Entry.DataFile.FilePath);
        Assert.Contains(after, item => item.Manifest.ManifestPath == whole.Manifest.ManifestPath);
        var existing = Assert.Single(after, item => item.Entry.DataFile.FilePath == keep.Entry.DataFile.FilePath);
        Assert.NotEqual(keep.Manifest.ManifestPath, existing.Manifest.ManifestPath);
        Assert.Equal(IcebergEntryStatus.Existing, existing.Entry.Status);
        Assert.Equal(keep.Entry.SequenceNumber, existing.Entry.SequenceNumber);
        Assert.Equal(keep.Entry.FileSequenceNumber, existing.Entry.FileSequenceNumber);
        Assert.Equal(keep.Entry.SnapshotId, existing.Entry.SnapshotId);
        Assert.Equal(3, (await Inventory(pinned)).Count);

        // Empty selection means append-only replacement, even after historical deletions.
        var add = request with { OperationId = Guid.NewGuid() };
        await catalog.RewriteAsync(add, Predicate, false, (_, directory, _) =>
            new(Stage(directory, 4), 0, 4) { ReplacedFilePaths = [] }, (_, _, _) => Digest);
        var latest = await catalog.LoadTableAsync(Name);
        var all = await Inventory(latest);
        Assert.Equal(4, all.Count);
        Assert.All(after, prior => Assert.Contains(all, row => row.Manifest.ManifestPath == prior.Manifest.ManifestPath));
        Assert.Equal("14", latest.Metadata.SelectSnapshot()!.Summary["total-records"]);
        Assert.Equal("0", latest.Metadata.SelectSnapshot()!.Summary["deleted-data-files"]);
    }

    [Theory]
    [InlineData("duplicate")]
    [InlineData("not-live")]
    [InlineData("wrong-count")]
    [InlineData("wrong-spelling")]
    [InlineData("empty")]
    public async Task InvalidFileSelectionCannotPublishOrLeakFiles(string invalid)
    {
        await Write(IcebergWriteMode.Create);
        await Write(IcebergWriteMode.Append);
        var pinned = await catalog.LoadTableAsync(Name);
        var entries = await Inventory(pinned);
        var selected = entries[0].Entry.DataFile.FilePath;
        string[] paths = invalid switch
        {
            "duplicate" => [selected, selected],
            "not-live" => [selected, selected + ".absent"],
            "wrong-count" => [selected, entries[1].Entry.DataFile.FilePath],
            "wrong-spelling" => [new Uri(selected).LocalPath],
            _ => []
        };
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), Schema);
        string[] Files() => Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
        var before = Files();
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.RewriteAsync(request, Predicate, true, (_, directory, _) =>
            new(Stage(directory, 2), 1, 0) { ReplacedFilePaths = paths }, (_, _, _) => Digest));
        Assert.Equal(pinned.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        Assert.Equal(before, Files());
    }

    private static async Task<List<(IcebergManifest Manifest, IcebergManifestEntry Entry)>> Inventory(IcebergTable table)
    {
        var reader = new IcebergManifestReader();
        var result = new List<(IcebergManifest, IcebergManifestEntry)>();
        await using var list = await table.Files.OpenReadAsync(table.Metadata.SelectSnapshot()!.ManifestList);
        await foreach (var manifest in reader.ReadManifestListAsync(list))
        {
            await using var input = await table.Files.OpenReadAsync(manifest.ManifestPath);
            await foreach (var entry in reader.ReadLiveEntriesAsync(input, manifest)) result.Add((manifest, entry));
        }
        return result;
    }

    private Task<IcebergWriteReceipt> Write(IcebergWriteMode mode) =>
        catalog.WriteAsync(new(Name, mode, Guid.NewGuid(), Schema), (_, directory, _) => Stage(directory, 3));

    private static IcebergStagedData Stage(string directory, long rows, string name = "data.parquet")
    {
        string path = Path.Combine(directory, name);
        File.WriteAllBytes(path, [1]);
        return new([new IcebergDataFile { Content = IcebergFileContent.Data, FilePath = new Uri(path).AbsoluteUri,
            FileFormat = "PARQUET", RecordCount = rows, FileSizeInBytes = 1, Partition = new Dictionary<int, object?>() }], Digest);
    }

    public void Dispose() => Directory.Delete(root, recursive: true);
}
