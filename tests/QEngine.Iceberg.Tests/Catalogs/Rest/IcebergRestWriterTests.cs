using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Rest;

[Collection("Remote S3 settings")]
public sealed class IcebergRestWriterTests
{
    [Fact]
    public async Task ReadOnlyReconciliationRequiresTheGrantAndFreshCatalogProof()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        var operation = request.OperationId;
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            IcebergRestWriter.ReconcileAsync(fixture.Settings, ["lab", "orders"], ["other"], operation));
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            IcebergRestWriter.ReconcileAsync(fixture.Settings, ["lab", "other"], ["lab"], operation));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            IcebergRestWriter.ReconcileAsync(fixture.Settings, ["lab", "orders"], ["lab"], Guid.Empty));
        Assert.False(File.Exists(fixture.JournalPath));
        fixture.SeedLegacyIntent(request);
        fixture.DamageProof("manifest");
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
            IcebergRestWriter.ReconcileAsync(fixture.Settings, ["lab", "orders"], ["lab"], operation));
        Assert.Equal(operation, error.OperationId);
        Assert.Equal(1, fixture.Loads);
        Assert.Equal(0, fixture.Posts);
        Assert.Equal(0, fixture.Uploads);
    }

    [Fact]
    public async Task ReadOnlyReconciliationDistinguishesUnusableEvidenceFromAnAbsentOperation()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        Task<IcebergWriteReceipt?> ReadAsync(Guid operation) =>
            IcebergRestWriter.ReconcileAsync(fixture.Settings, ["lab", "orders"], ["lab"], operation);

        var missing = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => ReadAsync(request.OperationId));
        Assert.Equal(request.OperationId, missing.OperationId);
        Assert.False(File.Exists(fixture.JournalPath));
        Assert.Equal(0, fixture.Loads);
        var legacy = fixture.SeedLegacyIntent(request);
        fixture.ExecuteJournalSql("ALTER TABLE upload_plan RENAME TO saved_plans");
        byte[] original = File.ReadAllBytes(fixture.JournalPath);
        Assert.Null(await ReadAsync(Guid.NewGuid()));
        Assert.Equal(legacy with { Replayed = true }, await ReadAsync(request.OperationId));
        Assert.Equal(original, File.ReadAllBytes(fixture.JournalPath));
        Assert.Equal(1, fixture.Loads);
        Assert.Equal(0, fixture.Posts);
        Assert.Equal(0, fixture.Uploads);
    }

    [Fact]
    public async Task NewOperationsStageOnceAndCompletedRetriesOnlyHashBeforeFreshProof()
    {
        await using var fixture = new RestPublicationFixture();
        using var writer = await fixture.OpenAsync();
        var request = fixture.Request();
        int staged = 0, digested = 0;
        IcebergStagedData Stage(IcebergSchema schema, string directory, CancellationToken token)
        {
            staged++;
            Assert.True(Directory.Exists(directory));
            return new([], RestPublicationFixture.InputDigest);
        }
        string Digest(IcebergSchema schema, CancellationToken token)
        {
            digested++;
            Assert.Empty(Directory.EnumerateFileSystemEntries(fixture.Attempts));
            return RestPublicationFixture.InputDigest;
        }
        var receipt = await writer.WriteAsync(request, Stage, default, Digest);
        Assert.False(receipt.Replayed);
        Assert.Equal(1, staged);
        Assert.Equal(0, digested);
        Assert.Equal(1, fixture.Posts);
        Assert.True(fixture.Uploads > 0);
        int uploads = fixture.Uploads, loads = fixture.Loads;
        var replay = await writer.WriteAsync(request, Stage, default, Digest);
        Assert.Equal(receipt with { Replayed = true }, replay);
        Assert.Equal(1, staged);
        Assert.Equal(1, digested);
        Assert.Equal(loads + 2, fixture.Loads);
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LegacyIntentReplaysAfterSuccessorsWithoutRequiringExpiredOlderHistory(bool expectedIds)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request() with
        {
            ExpectedSchemaId = expectedIds ? 0 : null, ExpectedSpecId = expectedIds ? 0 : null
        };
        var receipt = fixture.SeedLegacyIntent(request);
        fixture.Successor(101);
        fixture.Successor(102);
        // History older than the operation is unnecessary; its proof and every newer edge remain.
        fixture.Mutate(metadata => metadata["snapshots"]![0]!["parent-snapshot-id"] = 99);
        using var writer = await fixture.OpenAsync();
        var replay = await writer.WriteAsync(request, NoStage, default, fixture.Digest);
        Assert.Equal(receipt with { Replayed = true }, replay);
        AssertNoPublication(fixture);
    }

    [Fact]
    public async Task ExistingOverloadRetainsStagingAndLegacyFingerprintCompatibility()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        var receipt = fixture.SeedLegacyIntent(request);
        using var writer = await fixture.OpenAsync();
        int stages = 0;
        var replay = await writer.WriteAsync(request, (_, _, _) =>
        {
            stages++;
            return new([], RestPublicationFixture.InputDigest);
        }, default);
        Assert.Equal(receipt with { Replayed = true }, replay);
        Assert.Equal(1, stages);
        AssertNoPublication(fixture);
    }

    [Fact]
    public async Task LostAcknowledgementReconcilesAfterSuccessorWithoutStagingOrUploadingAgain()
    {
        await using var fixture = new RestPublicationFixture { LoseAcknowledgement = true };
        var request = fixture.Request();
        using (var writer = await fixture.OpenAsync())
            await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request,
                (_, _, _) => new([], RestPublicationFixture.InputDigest), default));
        int uploads = fixture.Uploads;
        long snapshot = fixture.CurrentSnapshot;
        fixture.Successor(snapshot + 1);
        // Reopening also proves that no in-memory successful receipt selects the fast path.
        using (var reopened = await fixture.OpenAsync())
        {
            var receipt = await reopened.WriteAsync(request, NoStage, default, fixture.Digest);
            Assert.True(receipt.Replayed);
            Assert.Equal(snapshot, receipt.SnapshotId);
        }
        Assert.Equal(1, fixture.Posts);
        Assert.Equal(uploads, fixture.Uploads);
    }

    [Theory]
    [InlineData("input")]
    [InlineData("mode")]
    [InlineData("snapshot")]
    [InlineData("explicit-base")]
    [InlineData("schema-json")]
    [InlineData("schema-id")]
    [InlineData("spec-id")]
    public async Task ChangedInputOrRequestConflictsWithoutStaging(string change)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        request = change switch
        {
            "mode" => request with { Mode = IcebergWriteMode.Overwrite },
            "snapshot" => request with { ExpectedSnapshotId = 100 },
            "explicit-base" => request with { RequireExpectedSnapshot = false },
            "schema-json" => request with { InputSchemaJson = request.InputSchemaJson + " " },
            "schema-id" => request with { ExpectedSchemaId = 0 },
            "spec-id" => request with { ExpectedSpecId = 0 },
            _ => request
        };
        using var writer = await fixture.OpenAsync();
        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.WriteAsync(request, NoStage, default,
            (schema, token) => change == "input" ? new string('b', 64) : fixture.Digest(schema, token)));
        AssertNoPublication(fixture);
    }

    [Theory]
    [InlineData("expired")]
    [InlineData("gap")]
    [InlineData("unrelated")]
    [InlineData("manifest")]
    [InlineData("operation")]
    [InlineData("fingerprint")]
    [InlineData("uuid")]
    [InlineData("location")]
    [InlineData("inline-mismatch")]
    [InlineData("object-identity")]
    public async Task MissingOrChangedRemoteProofRemainsUnknownAndNeverResubmits(string change)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        fixture.Successor(101);
        fixture.Successor(102);
        fixture.DamageProof(change);
        using var writer = await fixture.OpenAsync();
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
            writer.WriteAsync(request, NoStage, default, fixture.Digest));
        Assert.Equal(request.OperationId, error.OperationId);
        if (change is "uuid" or "location") Assert.IsType<IcebergConflictException>(error.InnerException);
        else Assert.IsType<InvalidDataException>(error.InnerException);
        if (change is "expired" or "gap" or "unrelated")
            Assert.Equal("No matching retained REST publication proof.", error.InnerException!.Message);
        AssertNoPublication(fixture);
    }

    [Fact]
    public async Task IntentWithoutAnyRemotePublicationRemainsUnknownWithoutStaging()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        fixture.Mutate(metadata =>
        {
            metadata["snapshots"]!.AsArray().Clear();
            metadata["snapshot-log"]!.AsArray().Clear();
            metadata["refs"]!.AsObject().Clear();
            metadata.Remove("current-snapshot-id");
        });
        using var writer = await fixture.OpenAsync();
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
            writer.WriteAsync(request, NoStage, default, fixture.Digest));
        Assert.IsType<InvalidDataException>(error.InnerException);
        AssertNoPublication(fixture);
    }

    [Fact]
    public async Task ProofIsRefreshedAfterDigestEvenWhenTheEarlierLoadProvedCompletion()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        using var writer = await fixture.OpenAsync();
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => writer.WriteAsync(request, NoStage, default,
            (schema, token) =>
            {
                string digest = fixture.Digest(schema, token);
                fixture.Successor(101);
                fixture.DamageProof("expired");
                return digest;
            }));
        Assert.Equal(2, fixture.Loads);
        AssertNoPublication(fixture);
    }

    [Theory]
    [InlineData("metadata", true)]
    [InlineData("successor", true)]
    [InlineData("expired", false)]
    [InlineData("gap", false)]
    [InlineData("rollback", false)]
    public async Task InterleavedValidMetadataChangesRequireRetainedCurrentAncestry(string change, bool replayed)
    {
        await using var fixture = new RestPublicationFixture();
        fixture.Successor(99);
        var request = fixture.Request() with { ExpectedSnapshotId = 99, ExpectedSchemaId = 0, ExpectedSpecId = 0 };
        var receipt = fixture.SeedLegacyIntent(request);
        fixture.Successor(101);
        fixture.Successor(102);
        using var writer = await fixture.OpenAsync();
        int digested = 0;
        string Digest(IcebergSchema schema, CancellationToken token)
        {
            digested++;
            Assert.Equal(0, schema.SchemaId);
            string digest = fixture.Digest(schema, token);
            switch (change)
            {
                case "metadata": fixture.Mutate(metadata =>
                {
                    var revised = metadata["schemas"]![0]!.DeepClone();
                    revised["schema-id"] = 1;
                    metadata["schemas"]!.AsArray().Add(revised);
                    metadata["current-schema-id"] = 1;
                    var spec = metadata["partition-specs"]![0]!.DeepClone();
                    spec["spec-id"] = 1;
                    metadata["partition-specs"]!.AsArray().Add(spec);
                    metadata["default-spec-id"] = 1;
                    metadata["properties"]!["fixture.revision"] = "interleaved";
                }); break;
                case "successor": fixture.Successor(103); break;
                case "expired": fixture.Expire(100); break;
                case "gap": fixture.Expire(101); break;
                case "rollback": fixture.Rollback(99); break;
            }
            return digest;
        }
        if (replayed)
            Assert.Equal(receipt with { Replayed = true }, await writer.WriteAsync(request, NoStage, default, Digest));
        else
        {
            var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() =>
                writer.WriteAsync(request, NoStage, default, Digest));
            Assert.Equal(request.OperationId, error.OperationId);
            Assert.IsType<InvalidDataException>(error.InnerException);
            Assert.Equal("No matching retained REST publication proof.", error.InnerException.Message);
        }
        Assert.Equal(1, digested);
        Assert.Equal(2, fixture.Loads);
        AssertNoPublication(fixture);
    }

    [Fact]
    public async Task DigestUsesTheFreshTargetSchemaAndChangedLogicalHashConflicts()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        fixture.Mutate(metadata =>
        {
            var schema = metadata["schemas"]![0]!.DeepClone();
            schema["schema-id"] = 1;
            metadata["schemas"]!.AsArray().Add(schema);
            metadata["current-schema-id"] = 1;
        });
        using var writer = await fixture.OpenAsync();
        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.WriteAsync(request, NoStage, default,
            (schema, _) =>
            {
                Assert.Equal(1, schema.SchemaId);
                return new string('c', 64);
            }));
        AssertNoPublication(fixture);
    }

    [Theory]
    [InlineData("rejected")]
    [InlineData("target")]
    [InlineData("checksum")]
    public async Task InvalidJournalStateFailsBeforeConsumingInput(string change)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request, otherTarget: change == "target");
        if (change == "rejected") new IcebergRestJournal().Reject(request.OperationId);
        if (change == "checksum") fixture.CorruptJournal();
        using var writer = await fixture.OpenAsync();
        var error = await Record.ExceptionAsync(() => writer.WriteAsync(request, NoStage, default,
            (_, _) => throw new InvalidOperationException("Input must not be consumed.")));
        if (change == "checksum") Assert.IsType<IcebergCommitUnknownException>(error);
        else Assert.IsType<IcebergConflictException>(error);
        Assert.Equal(0, fixture.Loads);
        AssertNoPublication(fixture);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not-a-digest")]
    public async Task InvalidDigestCannotBeUsedForReplay(string digest)
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        using var writer = await fixture.OpenAsync();
        await Assert.ThrowsAsync<InvalidDataException>(() => writer.WriteAsync(request, NoStage, default, (_, _) => digest));
        AssertNoPublication(fixture);
    }

    [Fact]
    public async Task CancellationAfterDigestDoesNotStageOrReturnAReceipt()
    {
        await using var fixture = new RestPublicationFixture();
        var request = fixture.Request();
        fixture.SeedLegacyIntent(request);
        using var writer = await fixture.OpenAsync();
        using var cancellation = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.WriteAsync(request, NoStage, cancellation.Token,
            (schema, token) =>
            {
                string digest = fixture.Digest(schema, token);
                cancellation.Cancel();
                return digest;
            }));
        AssertNoPublication(fixture);
    }

    private static IcebergStagedData NoStage(IcebergSchema schema, string directory, CancellationToken token) =>
        throw new InvalidOperationException("A journaled retry must not stage files.");

    private static void AssertNoPublication(RestPublicationFixture fixture)
    {
        Assert.Equal(0, fixture.Posts);
        Assert.Equal(0, fixture.Uploads);
        Assert.Empty(Directory.EnumerateFileSystemEntries(fixture.Attempts));
    }
}
