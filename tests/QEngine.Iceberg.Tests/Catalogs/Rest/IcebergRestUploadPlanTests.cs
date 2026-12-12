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
            await Assert.ThrowsAsync<IOException>(() => writer.WriteAsync(request, StageData, default));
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

    private static IcebergStagedData StageData(IcebergSchema schema, string directory, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        string path = Path.Combine(directory, "synthetic.parquet");
        File.WriteAllBytes(path, "PAR1"u8.ToArray());
        return new([new() { FilePath = new Uri(path).AbsoluteUri, Content = IcebergFileContent.Data, FileFormat = "PARQUET",
            RecordCount = 1, FileSizeInBytes = 4, Partition = new Dictionary<int, object?>() }], RestPublicationFixture.InputDigest);
    }
}
