using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace RePark.Iceberg.Tests.Catalogs.Rest;

[Collection("Remote S3 settings")]
public sealed class IcebergRestSqlMergeTests
{
    private static JsonElement Intent(int value = 1) => JsonSerializer.SerializeToElement(new
        { clause = new { boundActions = value }, pins = Array.Empty<object>() });

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ChangedAndNoOpPublishOnceAndReplayOriginalProofAfterLostAcknowledgement(bool noOp, bool lostAck)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var before = await fixture.EntriesAsync(head.SnapshotId!.Value);
        var request = Request(fixture, head);
        fixture.LoseAcknowledgement = lostAck;
        int stages = 0, digests = 0;
        IcebergRewriteData Stage(IcebergTable _, string directory, CancellationToken token)
        {
            stages++;
            return new(Data(directory, noOp ? 3 : 4), noOp ? 0 : 1, noOp ? 0 : 1) { UpdatedRows = noOp ? 0 : 1 };
        }
        Task<IcebergWriteReceipt> Run(IcebergWriteRequest write, JsonElement clause, string digest) => writer.SqlMergeAsync(
            write, clause, Stage, _ => { digests++; return digest; }, new(), rebindTargetSnapshot: true);
        IcebergWriteReceipt? first = null;
        if (lostAck)
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Run(request, Intent(), RestPublicationFixture.InputDigest));
        else first = await Run(request, Intent(), RestPublicationFixture.InputDigest);
        long published = fixture.CurrentSnapshot;
        Assert.NotEqual(head.SnapshotId, published);
        Assert.Equal(2, fixture.Posts);
        var post = fixture.LastCommit!;
        Assert.Equal(2, post["updates"]!.AsArray().Count);
        Assert.Equal(new[] { "assert-table-uuid", "assert-ref-snapshot-id", "assert-current-schema-id",
            "assert-default-spec-id", "assert-default-sort-order-id" },
            post["requirements"]!.AsArray().Select(value => value!["type"]!.GetValue<string>()));
        var summary = post["updates"]![0]!["snapshot"]!["summary"]!;
        Assert.Equal(noOp ? "append" : "overwrite", summary["operation"]!.GetValue<string>());
        Assert.Equal(noOp ? "0" : "4", summary["added-records"]!.GetValue<string>());
        Assert.Equal(noOp ? "0" : "3", summary["deleted-records"]!.GetValue<string>());
        if (noOp)
        {
            var after = await fixture.EntriesAsync(published);
            Assert.Equal(before.Select(Identity), after.Select(Identity));
        }
        fixture.Successor(published == long.MaxValue ? published - 1 : published + 1);
        int uploads = fixture.Uploads;
        var rebound = request with { ExpectedSnapshotId = fixture.CurrentSnapshot };
        var replay = await Run(rebound, Intent(), RestPublicationFixture.InputDigest);
        Assert.Equal(published, replay.SnapshotId);
        Assert.True(replay.Replayed);
        Assert.Equal(noOp, replay.Unchanged);
        Assert.Equal(noOp ? 0 : 2, replay.Rows);
        Assert.Equal(noOp ? 0 : 1, replay.Inserted);
        Assert.Equal(noOp ? 0 : 1, replay.Updated);
        if (first is not null) Assert.Equal(first with { Replayed = true }, replay);
        Assert.Equal(replay, await writer.ReconcileAsync(request.OperationId, default));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(rebound, Intent(2), RestPublicationFixture.InputDigest));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(rebound, Intent(), new string('b', 64)));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(request, Intent(), RestPublicationFixture.InputDigest));
        Assert.Equal(1, stages);
        Assert.Equal(3, digests);
        Assert.Equal(2, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Empty(Directory.EnumerateFileSystemEntries(fixture.Attempts));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CompetingWriterRejectsChangedAndNoOpAndNeverResubmits(bool noOp)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var request = Request(fixture, head);
        fixture.BeforeCommit = () => fixture.Successor(head.SnapshotId!.Value == long.MaxValue ? 1 : head.SnapshotId.Value + 1);
        Task<IcebergWriteReceipt> Run() => writer.SqlMergeAsync(request, Intent(), (_, directory, _) =>
            new(Data(directory, noOp ? 3 : 4), noOp ? 0 : 1, noOp ? 0 : 1) { UpdatedRows = noOp ? 0 : 1 },
            _ => throw new InvalidOperationException("Rejected attempts cannot consume input."), new());
        await Assert.ThrowsAsync<IcebergConflictException>(Run);
        int uploads = fixture.Uploads;
        await Assert.ThrowsAsync<IcebergConflictException>(Run);
        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.ReconcileAsync(request.OperationId, default));
        Assert.Equal(2, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
    }

    [Theory]
    [InlineData("schema")]
    [InlineData("spec")]
    [InlineData("mode")]
    [InlineData("uuid")]
    [InlineData("snapshot")]
    public async Task StrictReplayRejectsChangedContextWithoutRepublishing(string change)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var request = Request(fixture, head);
        var first = await writer.SqlMergeAsync(request, Intent(), (_, directory, _) => new(Data(directory, 3), 0, 0),
            _ => RestPublicationFixture.InputDigest, new());
        var changed = change switch
        {
            "schema" => request with { ExpectedSchemaId = 1 }, "spec" => request with { ExpectedSpecId = 1 },
            "mode" => request with { Mode = IcebergWriteMode.Append },
            "uuid" => request with { ExpectedTableUuid = Guid.NewGuid().ToString("D") },
            _ => request with { ExpectedSnapshotId = first.SnapshotId }
        };
        var error = await Record.ExceptionAsync(() => writer.SqlMergeAsync(changed, Intent(), NoStage,
            _ => RestPublicationFixture.InputDigest, new()));
        if (change == "mode") Assert.IsType<ArgumentException>(error);
        else Assert.IsType<IcebergConflictException>(error);
        Assert.Equal(2, fixture.Posts);
    }

    [Fact]
    public async Task EmptyNoSnapshotTargetPublishesAndReplaysAndRejectsNonPositiveIds()
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var invalidZero = fixture.Request() with
        {
            Mode = IcebergWriteMode.Overwrite, ExpectedSnapshotId = 0, ExpectedSchemaId = 0, ExpectedSpecId = 0
        };
        await Assert.ThrowsAsync<ArgumentException>(() => writer.SqlMergeAsync(invalidZero, Intent(), NoStage, NoDigest, new()));

        // Valid MERGE into an empty table (no current snapshot) inserts rows and replays idempotently.
        var emptyInsert = fixture.Request() with
        {
            Mode = IcebergWriteMode.Overwrite, ExpectedSnapshotId = null, ExpectedSchemaId = 0, ExpectedSpecId = 0
        };
        var inserted = await writer.SqlMergeAsync(emptyInsert, Intent(), (_, directory, _) =>
            new(Data(directory, 2), 0, 2) { ReplacedFilePaths = [] }, NoDigest, new());
        Assert.False(inserted.Unchanged);
        Assert.Equal(2, inserted.Inserted);
        Assert.Equal(1, fixture.Posts);
        var replayed = await writer.SqlMergeAsync(emptyInsert, Intent(), NoStage,
            _ => RestPublicationFixture.InputDigest, new());
        Assert.Equal(inserted.SnapshotId, replayed.SnapshotId);
        Assert.Equal(1, fixture.Posts);

        // Once a snapshot exists, expecting null snapshot or wrong schema fails with conflict before staging.
        var staleEmpty = fixture.Request() with
        {
            Mode = IcebergWriteMode.Overwrite, ExpectedSnapshotId = null, ExpectedSchemaId = 0, ExpectedSpecId = 0
        };
        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.SqlMergeAsync(staleEmpty, Intent(), NoStage, NoDigest, new()));
        var wrongSchema = Request(fixture, inserted) with { ExpectedSchemaId = 9 };
        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.SqlMergeAsync(wrongSchema, Intent(), NoStage, NoDigest, new()));
        Assert.Equal(1, fixture.Posts);
    }

    [Fact]
    public async Task PartitionSpecHistoryAndBucketTransformTargetPublishesMerge()
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        fixture.Mutate(metadata =>
        {
            metadata["partition-specs"]!.AsArray().Add(JsonNode.Parse("""
                {"spec-id":1,"fields":[{"name":"id_bucket","transform":"bucket[8]","source-id":1,"field-id":1000}]}
                """));
            metadata["default-spec-id"] = 1;
            metadata["last-partition-id"] = 1000;
        });
        var existingPath = Assert.Single(await fixture.EntriesAsync(head.SnapshotId!.Value)).DataFile.FilePath;
        var req = fixture.Request() with
        {
            Mode = IcebergWriteMode.Overwrite, ExpectedSnapshotId = head.SnapshotId, ExpectedSchemaId = 0, ExpectedSpecId = 1
        };
        var receipt = await writer.SqlMergeAsync(req, Intent(), (_, directory, _) =>
        {
            var raw = Data(directory, 4);
            var partitioned = new IcebergStagedData(
                [raw.Files[0] with { Partition = new Dictionary<int, object?> { [1000] = 3 } }],
                raw.InputSha256);
            return new(partitioned, 1, 1) { UpdatedRows = 1, ReplacedFilePaths = [existingPath] };
        }, NoDigest, new());
        Assert.Equal(1, receipt.Inserted);
        Assert.Equal(1, receipt.Updated);
        var entries = await fixture.EntriesAsync(receipt.SnapshotId!.Value);
        Assert.Single(entries);
        Assert.Equal(3, entries[0].DataFile.Partition[1000]);
    }

    [Fact]
    public async Task SchemaChangeAfterPublicationFailsClosedBeforeDigest()
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var request = Request(fixture, head);
        await writer.SqlMergeAsync(request, Intent(), (_, directory, _) => new(Data(directory, 3), 0, 0), NoDigest, new(), true);
        fixture.Mutate(metadata =>
        {
            var schema = metadata["schemas"]![0]!.DeepClone();
            schema["schema-id"] = 1;
            metadata["schemas"]!.AsArray().Add(schema);
            metadata["current-schema-id"] = 1;
        });
        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.SqlMergeAsync(
            request with { ExpectedSnapshotId = fixture.CurrentSnapshot }, Intent(), NoStage, NoDigest, new(), true));
        Assert.Equal(2, fixture.Posts);
    }

    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 1)]
    [InlineData(false, 256)]
    [InlineData(true, 256)]
    public async Task DirectNativeCallerStageLimitCoversOutputAndPublicationArtifacts(bool noOp, long maxBytes)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var request = Request(fixture, head);
        int uploads = fixture.Uploads;
        await Assert.ThrowsAsync<InvalidDataException>(() => writer.SqlMergeAsync(request, Intent(), (_, directory, _) =>
            new(Data(directory, noOp ? 3 : 4), noOp ? 0 : 1, noOp ? 0 : 1) { UpdatedRows = noOp ? 0 : 1 }, NoDigest,
            new() { MaxStageBytes = maxBytes }));
        Assert.Null(await writer.ReconcileAsync(request.OperationId, default));
        Assert.Equal(head.SnapshotId, fixture.CurrentSnapshot);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Empty(Directory.EnumerateFileSystemEntries(fixture.Attempts));
    }

    [Fact]
    public async Task UnsupportedTargetProfilesFailBeforeSourceOrMutation()
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        fixture.Mutate(metadata => metadata["properties"]!["write.data.path"] = "s3://other-bucket/data");
        int uploads = fixture.Uploads;
        await Assert.ThrowsAsync<NotSupportedException>(() => writer.SqlMergeAsync(Request(fixture, head), Intent(), NoStage, NoDigest, new()));
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
    }

    [Theory]
    [InlineData(2, 0, 0, 0)]
    [InlineData(3, 2, 0, 0)]
    [InlineData(4, 1, 1, 0)]
    [InlineData(4, 1, 1, 2)]
    public async Task InconsistentCountsCannotUploadOrPublish(int output, int matched, int inserted, int updated)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var request = Request(fixture, head);
        int uploads = fixture.Uploads;
        await Assert.ThrowsAsync<InvalidDataException>(() => writer.SqlMergeAsync(request, Intent(), (_, directory, _) =>
            new(Data(directory, output), matched, inserted) { UpdatedRows = updated }, NoDigest, new()));
        Assert.Null(await writer.ReconcileAsync(request.OperationId, default));
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
    }

    [Theory]
    [InlineData("aliases")]
    [InlineData("foreign")]
    public async Task InvalidPinnedInventoryFailsBeforeOpeningSource(string change)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var file = Assert.Single(await fixture.EntriesAsync(head.SnapshotId!.Value)).DataFile;
        if (change == "aliases")
            await fixture.ReplaceSeedInventoryAsync(IcebergManifestContent.Data, file, file);
        else if (change == "foreign")
            await fixture.ReplaceSeedInventoryAsync(IcebergManifestContent.Data,
                file with { FilePath = file.FilePath.Replace("/orders/", "/other/", StringComparison.Ordinal) });
        else
            await fixture.ReplaceSeedInventoryAsync(IcebergManifestContent.Deletes,
                file with { Content = IcebergFileContent.PositionDeletes });
        int uploads = fixture.Uploads;
        var error = await Record.ExceptionAsync(() => writer.SqlMergeAsync(Request(fixture, head),
            Intent(), NoStage, NoDigest, new()));
        if (change == "aliases") Assert.IsType<InvalidDataException>(error);
        else Assert.IsType<NotSupportedException>(error);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Empty(Directory.EnumerateFileSystemEntries(fixture.Attempts));
    }

    [Theory]
    [InlineData("update", 2, 1, 0, 1, 6)]
    [InlineData("delete", 0, 2, 0, 0, 4)]
    [InlineData("mixed", 3, 2, 2, 1, 7)]
    [InlineData("insert", 1, 0, 1, 0, 7)]
    [InlineData("noop", 2, 0, 0, 0, 6)]
    public async Task SelectedFilesRetainSurvivorsAndHistoricalIdentities(string operation, int output,
        int matched, int incoming, int updated, int total)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var initial = await Seed(fixture, writer);
        var head = await writer.WriteAsync(fixture.Request() with { ExpectedSnapshotId = initial.SnapshotId },
            (_, directory, _) => new([.. Data(directory, 1).Files, .. Data(directory, 2).Files],
                RestPublicationFixture.InputDigest), default);
        var before = await fixture.EntriesAsync(head.SnapshotId!.Value);
        var candidate = before.Single(entry => entry.DataFile.RecordCount == 2);
        var request = Request(fixture, head);
        var result = await writer.SqlMergeAsync(request, Intent(), (_, directory, _) =>
            new(output == 0 ? new([], RestPublicationFixture.InputDigest) : Data(directory, output), matched, incoming)
            {
                UpdatedRows = updated,
                ReplacedFilePaths = operation == "insert" ? [] : [candidate.DataFile.FilePath]
            }, NoDigest, new());
        var after = await fixture.EntriesAsync(result.SnapshotId!.Value);
        Assert.Equal(operation == "noop", result.Unchanged);
        Assert.Equal(matched + incoming, result.Rows);
        Assert.Equal(matched - updated, result.Deleted);
        Assert.Equal(total, after.Sum(entry => entry.DataFile.RecordCount));
        var retained = before.Where(entry => matched == 0 || entry != candidate).Select(Identity).ToHashSet();
        Assert.True(retained.SetEquals(after.Where(entry => entry.SnapshotId != result.SnapshotId).Select(Identity)));
        Assert.Equal(before.Select(Identity), (await fixture.EntriesAsync(head.SnapshotId.Value)).Select(Identity));
        var summary = fixture.LastCommit!["updates"]![0]!["snapshot"]!["summary"]!;
        Assert.Equal(total.ToString(), summary["total-records"]!.GetValue<string>());
        Assert.Equal(after.Length.ToString(), summary["total-data-files"]!.GetValue<string>());
        Assert.Equal(matched == 0 ? "0" : "2", summary["deleted-records"]!.GetValue<string>());
        Assert.Equal(after.Sum(e => e.DataFile.FileSizeInBytes).ToString(), summary["total-files-size"]!.GetValue<string>());
        Assert.Equal(0, fixture.Deletes);
    }

    [Theory]
    [InlineData("duplicate")]
    [InlineData("unknown")]
    [InlineData("unknown-noop")]
    [InlineData("incomplete")]
    [InlineData("empty")]
    [InlineData("retained-limit")]
    [InlineData("partition")]
    public async Task RejectsInvalidSelectionOrOutputBeforeFirstUpload(string change)
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var head = await Seed(fixture, writer);
        var path = Assert.Single(await fixture.EntriesAsync(head.SnapshotId!.Value)).DataFile.FilePath;
        var request = Request(fixture, head);
        int uploads = fixture.Uploads;
        IcebergRewriteData Stage(IcebergTable _, string directory, CancellationToken token)
        {
            if (change == "retained-limit") return new(Data(directory, 1), 0, 1) { ReplacedFilePaths = [] };
            var data = Data(directory, change == "incomplete" ? 2 : 3);
            if (change == "partition")
                data = new([data.Files[0] with { Partition = new Dictionary<int, object?> { [1000] = 1L } }], data.InputSha256);
            return new(data, change == "unknown-noop" ? 0 : 1, 0)
            {
                UpdatedRows = change == "unknown-noop" ? 0 : 1,
                ReplacedFilePaths = change switch
                {
                    "duplicate" => [path, path],
                    "unknown" or "unknown-noop" => [path + ".not-live"],
                    "empty" => [],
                    _ => [path]
                }
            };
        }
        await Assert.ThrowsAsync<InvalidDataException>(() => writer.SqlMergeAsync(request, Intent(), Stage, NoDigest,
            new() { MaxRows = 3 }));
        Assert.Null(await writer.ReconcileAsync(request.OperationId, default));
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Empty(Directory.EnumerateFileSystemEntries(fixture.Attempts));
    }

    private static (string, long, long, long) Identity(IcebergManifestEntry entry) =>
        (entry.DataFile.FilePath, entry.SnapshotId, entry.SequenceNumber, entry.FileSequenceNumber);
    private static IcebergWriteRequest Request(RestPublicationFixture fixture, IcebergWriteReceipt head) => fixture.Request() with
        { Mode = IcebergWriteMode.Overwrite, ExpectedSnapshotId = head.SnapshotId, ExpectedSchemaId = 0, ExpectedSpecId = 0 };
    private static Task<IcebergWriteReceipt> Seed(RestPublicationFixture fixture, IcebergRestWriter writer) =>
        writer.WriteAsync(fixture.Request(), (_, directory, _) => Data(directory, 3), default);
    private static IcebergStagedData Data(string directory, int rows)
    {
        string path = Path.Combine(directory, Guid.NewGuid().ToString("N") + ".parquet");
        File.WriteAllBytes(path, "synthetic protocol fixture"u8.ToArray());
        return new([new() { FilePath = new Uri(path).AbsoluteUri, Content = IcebergFileContent.Data, FileFormat = "PARQUET",
            Partition = new Dictionary<int, object?>(), RecordCount = rows, FileSizeInBytes = new FileInfo(path).Length }],
            RestPublicationFixture.InputDigest);
    }
    private static IcebergRewriteData NoStage(IcebergTable _, string directory, CancellationToken token) =>
        throw new InvalidOperationException("The source must stay closed.");
    private static string NoDigest(CancellationToken _) => throw new InvalidOperationException("The source must stay closed.");
}
