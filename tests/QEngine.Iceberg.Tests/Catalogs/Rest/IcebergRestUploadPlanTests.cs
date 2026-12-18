using System.Security.Cryptography;
using System.Text.Json;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Rest;

[Collection("Remote S3 settings")]
public sealed class IcebergRestUploadPlanTests
{
    [Fact]
    public async Task FailedManifestUploadRetainsInventoryOnReopenAndRetryUsesAnotherAttempt()
    {
        await using var fixture = new RestPublicationFixture { RejectNextManifestUpload = true };
        var request = fixture.Request();
        int checkedUploads = 0;
        fixture.BeforeUpload = (location, bytes) =>
        {
            // Reopen the on-disk database at every PUT boundary, including the very first one.
            var entry = Assert.Single(new IcebergRestJournal().ReadUploadPlans(request.OperationId), entry => !entry.Abandoned);
            Assert.False(entry.Claimed);
            Assert.Equal(request.OperationId, entry.Plan.OperationId);
            Assert.Equal(request.ExpectedTableUuid, entry.Plan.TableUuid);
            Assert.Equal(64, entry.Plan.Target.Length);
            Assert.Equal(64, entry.Plan.Fingerprint.Length);
            Assert.StartsWith("s3://fixture-bucket/warehouse/lab/orders", entry.Plan.TableLocation, StringComparison.Ordinal);
            Assert.Equal(3, entry.Plan.Objects.Count);
            var item = Assert.Single(entry.Plan.Objects, item => item.Location == location);
            Assert.Equal(bytes.LongLength, item.Length);
            Assert.Equal(Convert.ToHexStringLower(SHA256.HashData(bytes)), item.Sha256);
            checkedUploads++;
        };
        using (var writer = await fixture.OpenAsync())
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => writer.WriteAsync(request, StageData, default));
        Assert.Equal(2, checkedUploads);
        Assert.Equal(0, fixture.Posts);
        Assert.Equal(0, fixture.SnapshotCount);
        Assert.Empty(Directory.EnumerateFileSystemEntries(fixture.Attempts));
        var failed = Assert.Single(new IcebergRestJournal().ReadUploadPlans(request.OperationId));
        Assert.True(failed.Abandoned);
        Assert.False(failed.Claimed);
        Assert.Null(new IcebergRestJournal().Read(request.OperationId));
        string immutablePlan = JsonSerializer.Serialize(failed.Plan);
        var orphan = Assert.Single(fixture.UploadedObjects);
        Assert.EndsWith(".parquet", orphan.Key, StringComparison.Ordinal);
        Assert.Contains(failed.Plan.AttemptId.ToString("N"), orphan.Key, StringComparison.Ordinal);
        Assert.Contains(failed.Plan.Objects, item => item.Location == orphan.Key &&
            item.Length == orphan.Value.LongLength && item.Sha256 == Convert.ToHexStringLower(SHA256.HashData(orphan.Value)));

        Guid? claimedAttempt = null;
        fixture.BeforeCommit = () =>
        {
            var journal = new IcebergRestJournal();
            var entries = journal.ReadUploadPlans(request.OperationId);
            Assert.Equal(2, entries.Count);
            var claimed = Assert.Single(entries, entry => entry.Claimed);
            Assert.False(claimed.Abandoned);
            Assert.NotEqual(failed.Plan.AttemptId, claimed.Plan.AttemptId);
            Assert.Equal(claimed.Plan.AttemptId, journal.Read(request.OperationId)!.UploadAttempt);
            claimedAttempt = claimed.Plan.AttemptId;
        };
        using (var reopened = await fixture.OpenAsync())
        {
            var receipt = await reopened.WriteAsync(request, StageData, default);
            Assert.False(receipt.Replayed);
            Assert.Equal(1, fixture.SnapshotCount);
        }
        Assert.NotNull(claimedAttempt);
        Assert.Equal(5, checkedUploads);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(0, fixture.Deletes);
        var retained = Assert.Single(new IcebergRestJournal().ReadUploadPlans(request.OperationId));
        Assert.True(retained.Abandoned);
        Assert.False(retained.Claimed);
        Assert.Equal(immutablePlan, JsonSerializer.Serialize(retained.Plan));
        Assert.Equal(orphan.Value, fixture.UploadedObjects[orphan.Key]);
        Assert.Equal(4, fixture.UploadedObjects.Count);
        Assert.Equal(claimedAttempt, new IcebergRestJournal().Read(request.OperationId)!.UploadAttempt);
    }

    [Fact]
    public async Task UncertainCatalogReplyRetainsClaimedInventoryWithoutAbandoningOrResubmitting()
    {
        await using var fixture = new RestPublicationFixture { LoseAcknowledgement = true };
        var request = fixture.Request();
        using (var writer = await fixture.OpenAsync())
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, StageData, default));
        var claimed = Assert.Single(new IcebergRestJournal().ReadUploadPlans(request.OperationId));
        Assert.True(claimed.Claimed);
        Assert.False(claimed.Abandoned);
        Assert.Equal(3, claimed.Plan.Objects.Count);
        Assert.Equal(1, fixture.Posts);
        int uploads = fixture.Uploads;
        using (var reopened = await fixture.OpenAsync())
        {
            var replay = await reopened.WriteAsync(request, (_, _, _) => throw new InvalidOperationException(), default,
                fixture.Digest);
            Assert.True(replay.Replayed);
        }
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(0, fixture.Deletes);
    }

    [Fact]
    public async Task SuccessfulPublicationDropsItsPlanAfterClaimAndFreshRemoteProof()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.BeforeCommit = () => Assert.True(Assert.Single(new IcebergRestJournal().ReadUploadPlans(request.OperationId)).Claimed);
        using var writer = await fixture.OpenAsync();
        await writer.WriteAsync(request, StageData, default);
        Assert.Empty(new IcebergRestJournal().ReadUploadPlans(request.OperationId));
        Assert.NotNull(new IcebergRestJournal().Read(request.OperationId)!.UploadAttempt);
        Assert.Equal(3, fixture.UploadedObjects.Count);
        Assert.Equal(0, fixture.Deletes);
    }

    [Theory]
    [InlineData("upload_plan", "DELETE FROM upload_plan", 0)]
    [InlineData("upload_plan", "UPDATE upload_plan SET abandoned=1", 0)]
    [InlineData("upload_plan", "UPDATE upload_plan SET plan='corrupt'", 0)]
    [InlineData("publication", "DELETE FROM publication", 3)]
    [InlineData("publication", "UPDATE publication SET rejected=1", 3)]
    [InlineData("publication", "UPDATE publication SET intent='corrupt'", 3)]
    [InlineData("publication", "DELETE FROM upload_plan", 3)]
    public async Task JournalMustRetainTheExactPlanAndClaimBeforeRemoteMutation(string table, string fault, int uploads)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        using var writer = await fixture.OpenAsync();
        fixture.ExecuteJournalSql($"CREATE TRIGGER fault AFTER INSERT ON {table} BEGIN {fault}; END");
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, StageData, default));
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Equal(0, fixture.Posts);
        Assert.Equal(0, fixture.SnapshotCount);
        var journal = new IcebergRestJournal(readOnly: true);
        Assert.Null(journal.Read(request.OperationId));
        var plans = journal.ReadUploadPlans(request.OperationId);
        if (uploads == 0) Assert.Empty(plans);
        else
        {
            var pending = Assert.Single(plans);
            Assert.True(pending.Abandoned);
            Assert.False(pending.Claimed);
        }

        fixture.ExecuteJournalSql("DROP TRIGGER fault");
        using var reopened = await fixture.OpenAsync();
        Assert.False((await reopened.WriteAsync(request, StageData, default)).Replayed);
        Assert.True((await reopened.WriteAsync(request, StageData, default)).Replayed);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(1, fixture.SnapshotCount);
        Assert.Equal(0, fixture.Deletes);
    }

    [Fact]
    public async Task FailedInventoryRetirementPreservesTheClaimAfterSuccessfulCommit()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        using var writer = await fixture.OpenAsync();
        fixture.ExecuteJournalSql("CREATE TRIGGER fault AFTER DELETE ON upload_plan BEGIN DELETE FROM publication; END");
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, StageData, default));
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(1, fixture.SnapshotCount);
        var journal = new IcebergRestJournal(readOnly: true);
        var plan = Assert.Single(journal.ReadUploadPlans(request.OperationId));
        Assert.True(plan.Claimed);
        Assert.Equal(plan.Plan.AttemptId, journal.Read(request.OperationId)!.UploadAttempt);

        fixture.ExecuteJournalSql("DROP TRIGGER fault");
        using var reopened = await fixture.OpenAsync();
        Assert.True((await reopened.WriteAsync(request, StageData, default)).Replayed);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(3, fixture.Uploads);
        Assert.Equal(0, fixture.Deletes);
    }

    [Theory]
    [InlineData("BEFORE", "SELECT RAISE(IGNORE)")]
    [InlineData("AFTER", "DELETE FROM upload_plan")]
    public async Task FailedAbandonmentKeepsTheOriginalUnclaimedPlan(string timing, string fault)
    {
        await using var fixture = new RestPublicationFixture { RejectNextManifestUpload = true };
        var request = fixture.Request();
        using var writer = await fixture.OpenAsync();
        fixture.ExecuteJournalSql($"CREATE TRIGGER fault {timing} UPDATE ON upload_plan BEGIN {fault}; END");
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, StageData, default));
        Assert.Equal(request.OperationId, error.OperationId);
        Assert.Equal(0, fixture.Posts);
        var journal = new IcebergRestJournal(readOnly: true);
        var pending = Assert.Single(journal.ReadUploadPlans(request.OperationId));
        Assert.False(pending.Claimed);
        Assert.False(pending.Abandoned);
        Assert.Null(journal.Read(request.OperationId));
        Assert.Single(fixture.UploadedObjects);
        Assert.Equal(0, fixture.Deletes);
    }

    [Theory]
    [InlineData("BEFORE", "SELECT RAISE(IGNORE)")]
    [InlineData("AFTER", "DELETE FROM publication")]
    public async Task FailedRejectionCannotEraseAnEarlierClaim(string timing, string fault)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        var expected = fixture.SeedLegacyIntent(request);
        fixture.ExecuteJournalSql($"CREATE TRIGGER fault {timing} UPDATE ON publication BEGIN {fault}; END");
        var journal = new IcebergRestJournal();
        var error = Assert.Throws<IcebergCommitUnknownException>(() => journal.Reject(request.OperationId));
        Assert.Equal(request.OperationId, error.OperationId);
        Assert.Equal(expected, new IcebergRestJournal(readOnly: true).Read(request.OperationId)!.Receipt);
        fixture.ExecuteJournalSql("DROP TRIGGER fault");
        journal.Reject(request.OperationId);
        Assert.Throws<IcebergConflictException>(() => journal.Read(request.OperationId));
    }

    [Fact]
    public async Task ActiveJournalHandleCannotRecreateMissingEvidence()
    {
        await using var fixture = new RestPublicationFixture();
        var journal = new IcebergRestJournal();
        File.Move(fixture.JournalPath, fixture.JournalPath + ".saved");
        var error = Assert.Throws<Microsoft.Data.Sqlite.SqliteException>(() => journal.Read(Guid.NewGuid()));
        Assert.False(File.Exists(fixture.JournalPath));
        Assert.Equal(14, error.SqliteErrorCode);
    }

    [Theory]
    [InlineData("claim", 3, 0)]
    [InlineData("abandon", 2, 0)]
    [InlineData("complete", 3, 1)]
    public async Task RechecksummedReplacementCannotAuthorizeAJournalTransition(string transition, int uploads, int posts)
    {
        await using var fixture = new RestPublicationFixture { RejectNextManifestUpload = transition == "abandon" };
        var request = fixture.Request();
        using var writer = await fixture.OpenAsync();
        var journal = new IcebergRestJournal(readOnly: true);
        IcebergRestJournal.UploadPlan? original = null;
        void ReplacePlan()
        {
            original = Assert.Single(journal.ReadUploadPlans(request.OperationId)).Plan;
            // Keep the operation, attempt, manifest list, locations and request fingerprint intact.
            var objects = original.Objects.Select(item => item.Location.EndsWith(".parquet", StringComparison.Ordinal)
                ? item with { Sha256 = new string('a', 64) } : item).ToArray();
            ReplaceEvidence(fixture, "upload_plan", "plan", JsonSerializer.Serialize(original with { Objects = objects }));
        }
        if (transition == "complete") fixture.BeforeCommit = ReplacePlan;
        else fixture.BeforeUpload = (_, _) => { if (original is null) ReplacePlan(); };

        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, StageData, default));
        Assert.Equal(request.OperationId, error.OperationId);
        Assert.NotNull(original);
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Equal(posts, fixture.Posts);
        Assert.Equal(posts, fixture.SnapshotCount);
        Assert.Equal(0, fixture.Deletes);
        if (posts == 0)
        {
            Assert.Null(journal.Read(request.OperationId));
            var pending = Assert.Single(journal.ReadUploadPlans(request.OperationId));
            Assert.False(pending.Abandoned);
            Assert.False(pending.Claimed);
            Assert.Contains(pending.Plan.Objects, item => item.Sha256 == new string('a', 64));
        }
        else
        {
            Assert.Throws<IcebergCommitUnknownException>(() => journal.ReadUploadPlans(request.OperationId));
            ReplaceEvidence(fixture, "upload_plan", "plan", JsonSerializer.Serialize(original));
            Assert.True(Assert.Single(journal.ReadUploadPlans(request.OperationId)).Claimed);
            using var reopened = await fixture.OpenAsync();
            Assert.True((await reopened.WriteAsync(request, StageData, default)).Replayed);
            Assert.Equal(posts, fixture.Posts);
            Assert.Equal(uploads, fixture.Uploads);
        }
    }

    [Fact]
    public async Task LosingThePlanDuringUploadCannotAuthorizeAPost()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        using var writer = await fixture.OpenAsync();
        fixture.BeforeUpload = (_, _) => fixture.ExecuteJournalSql("DELETE FROM upload_plan");
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, StageData, default));
        Assert.Equal(request.OperationId, error.OperationId);
        Assert.Null(new IcebergRestJournal(readOnly: true).Read(request.OperationId));
        Assert.Equal(3, fixture.Uploads);
        Assert.Equal(0, fixture.Posts);
        Assert.Equal(0, fixture.SnapshotCount);
        Assert.Equal(0, fixture.Deletes);
    }

    [Fact]
    public async Task PreDigestClaimedPlanStillOpensAfterLostAcknowledgement()
    {
        await using var fixture = new RestPublicationFixture { LoseAcknowledgement = true };
        var request = fixture.Request();
        using var writer = await fixture.OpenAsync();
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, StageData, default));
        var journal = new IcebergRestJournal(readOnly: true);
        var intent = Assert.IsType<IcebergRestJournal.Intent>(journal.Read(request.OperationId));
        ReplaceEvidence(fixture, "publication", "intent", JsonSerializer.Serialize(new
        {
            intent.Target, intent.Fingerprint, intent.ManifestList, intent.Receipt, intent.SqlMerge, intent.UploadAttempt
        }));
        Assert.True(Assert.Single(journal.ReadUploadPlans(request.OperationId)).Claimed);
        using var reopened = await fixture.OpenAsync();
        Assert.True((await reopened.WriteAsync(request, StageData, default)).Replayed);
        Assert.Equal(3, fixture.Uploads);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(0, fixture.Deletes);
    }

    [Theory]
    [InlineData("'invalid'")]
    [InlineData("0.5")]
    [InlineData("2")]
    [InlineData("x'00'")]
    public async Task InvalidJournalFlagsCannotProvePublicationOrAbandonment(string value)
    {
        await using var fixture = new RestPublicationFixture { RejectNextManifestUpload = true };
        var request = fixture.Request();
        using var writer = await fixture.OpenAsync();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => writer.WriteAsync(request, StageData, default));
        int loads = fixture.Loads;
        fixture.ExecuteJournalSql($"UPDATE upload_plan SET abandoned={value}");
        var failure = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
            IcebergRestWriter.InspectUploadsAsync(fixture.Settings, ["lab", "orders"], ["lab"],
                request.OperationId, request.ExpectedTableUuid!));
        Assert.Equal(request.OperationId, failure.OperationId);
        Assert.Equal(loads, fixture.Loads);

        var committed = fixture.Request();
        fixture.SeedLegacyIntent(committed);
        fixture.ExecuteJournalSql($"UPDATE publication SET rejected={value}");
        await AssertUnusableClaimAsync(fixture, committed);
    }

    [Theory]
    [InlineData("{}")]
    [InlineData("null")]
    [InlineData("{")]
    public async Task UndecodableJournalIntentIsUnknownEvenWithAValidChecksum(string json)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        ReplaceEvidence(fixture, "publication", "intent", json);
        await AssertUnusableClaimAsync(fixture, request);
    }

    private static async Task AssertUnusableClaimAsync(RestPublicationFixture fixture, IcebergWriteRequest request)
    {
        int loads = fixture.Loads;
        int uploads = fixture.Uploads;
        byte[] before = File.ReadAllBytes(fixture.JournalPath);
        var read = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
            IcebergRestWriter.ReconcileAsync(fixture.Settings, ["lab", "orders"], ["lab"], request.OperationId));
        var inspect = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
            IcebergRestWriter.InspectUploadsAsync(fixture.Settings, ["lab", "orders"], ["lab"],
                request.OperationId, request.ExpectedTableUuid!));
        Assert.Equal(request.OperationId, read.OperationId);
        Assert.Equal(request.OperationId, inspect.OperationId);
        Assert.Equal(before, File.ReadAllBytes(fixture.JournalPath));
        Assert.Equal(loads, fixture.Loads);
        Assert.Equal(uploads, fixture.Uploads);
        Assert.Equal(0, fixture.Posts);
        Assert.Equal(0, fixture.Deletes);
    }

    private static void ReplaceEvidence(RestPublicationFixture fixture, string table, string column, string json)
    {
        using var db = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={fixture.JournalPath};Pooling=False");
        db.Open();
        using var cmd = db.CreateCommand();
        cmd.CommandText = $"UPDATE {table} SET {column}=$value";
        string checksum = Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(json)));
        cmd.Parameters.AddWithValue("$value", checksum + ":" + json);
        Assert.Equal(1, cmd.ExecuteNonQuery());
    }

    private static IcebergStagedData StageData(IcebergSchema schema, string directory, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        string path = Path.Combine(directory, "synthetic.parquet");
        File.WriteAllBytes(path, "PAR1"u8.ToArray());
        return new([new() { FilePath = new Uri(path).AbsoluteUri, Content = IcebergFileContent.Data, FileFormat = "PARQUET",
            RecordCount = 1, FileSizeInBytes = 4, Partition = new Dictionary<int, object?>() }], RestPublicationFixture.InputDigest);
    }
}
