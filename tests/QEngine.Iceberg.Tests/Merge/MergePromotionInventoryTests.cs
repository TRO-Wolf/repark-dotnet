using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed class MergePromotionInventoryTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "orders"];
    private static readonly string Digest = new('0', 64);
    private readonly string root = Directory.CreateTempSubdirectory("qengine-promotion-inventory-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public MergePromotionInventoryTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task RegisteredPromotionObservesLiveWriterThenFenceWithoutChangingAnyBytes()
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, file, _) = await Promote(initial.TableUuid);
        using (staging)
        {
            var before = Bytes();
            var report = await Inspect(staging);
            Assert.Equal(before, Bytes());
            Assert.True(report.CatalogStateStable);
            Assert.True(report.TableIdentityMatches);
            Assert.Equal("no_receipt", report.ReceiptState);
            var attempt = Assert.Single(report.Attempts);
            Assert.Equal("observed", attempt.PromotionState);
            Assert.True(attempt.ActiveWriter);
            var observed = Assert.Single(attempt.Files);
            Assert.Equal(file.FilePath, observed.FilePath);
            Assert.Equal((true, 4L, "not_observed"), (observed.Exists, observed.ActualBytes, observed.ReferenceState));
            Assert.Empty(observed.RetainedSnapshotIds);
            catalog.FenceUnacknowledged(Name, staging.Proof.OperationId);
        }
        var fenced = await Inspect(staging);
        Assert.Equal("fenced_without_receipt", fenced.ReceiptState);
        Assert.False(Assert.Single(fenced.Attempts).ActiveWriter);
        var inventoryBeforeRecovery = Bytes();
        Assert.Equal(1, catalog.RecoverMergeStaging(Name, staging.Proof.OperationId, true).SkippedAttempts);
        Assert.Equal(inventoryBeforeRecovery, Bytes());
        Assert.True(File.Exists(catalog.Files.Resolve(file.FilePath)));
    }

    [Fact]
    public async Task MetadataInventoryRespectsPublicationBoundaryAndLeavesActiveWriterIntact()
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, file, prior) = await Promote(initial.TableUuid);
        using (staging)
        {
            var reader = new IcebergLocalCatalog(root);
            var baseline = await IcebergMetadataInspection.InspectAsync(prior);
            var commit = new IcebergSnapshotCommit(catalog.Files, prior, prior.Metadata,
                Path.Combine(catalog.Files.Resolve(prior.Metadata.Location), "metadata"), []);
            var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Append,
                staging.Proof.OperationId, [file], default);
            Assert.NotNull(snapshot);
            Assert.True(File.Exists(catalog.Files.Resolve(location)));
            var staged = Bytes();
            var unpublished = await reader.LoadTableAsync(Name);
            Assert.Equal(baseline, await IcebergMetadataInspection.InspectAsync(unpublished));
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                IcebergMetadataInspection.InspectAsync(unpublished, [snapshot.Value]));
            Assert.True(Assert.Single((await Inspect(staging)).Attempts).ActiveWriter);
            Assert.Equal(staged, Bytes());

            // Discard the reply. Readers follow the pointer even while the writer has no acknowledgement.
            catalog.Publish(new("db", "orders", staging.Proof.OperationId, Digest, prior.MetadataLocation,
                location, initial.TableUuid, snapshot, 1), default);
            var published = await IcebergMetadataInspection.InspectAsync(await reader.LoadTableAsync(Name));
            Assert.Equal(snapshot, published.SnapshotId);
            Assert.Equal(baseline.SnapshotCount + 1, published.SnapshotCount);
            Assert.Equal(baseline.PreviousMetadataBytes + baseline.CurrentMetadataBytes, published.PreviousMetadataBytes);
            Assert.Equal(baseline, await IcebergMetadataInspection.InspectAsync(unpublished));
            Assert.Equal(snapshot, catalog.Reconcile(Name, staging.Proof.OperationId)!.SnapshotId);
        }
    }

    [Fact]
    public async Task CurrentHistoricalAndNamedReferenceEvidenceComesFromRetainedManifests()
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, file, prior) = await Promote(initial.TableUuid);
        using (staging)
        {
            var commit = new IcebergSnapshotCommit(catalog.Files, prior, prior.Metadata,
                Path.Combine(catalog.Files.Resolve(prior.Metadata.Location), "metadata"), []);
            var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Append,
                staging.Proof.OperationId, [file], default);
            catalog.Publish(new("db", "orders", staging.Proof.OperationId, Digest, prior.MetadataLocation,
                location, initial.TableUuid, snapshot, 1), default);
            var current = Assert.Single(Assert.Single((await Inspect(staging)).Attempts).Files);
            Assert.True(current.ReferencedByCurrent);
            Assert.Contains(snapshot!.Value, current.RetainedSnapshotIds);
            Assert.Equal("referenced", current.ReferenceState);

            await Write(IcebergWriteMode.Overwrite);
            await MutateMetadata(node =>
            {
                node["refs"]!["audit-tag"] = new JsonObject { ["type"] = "tag", ["snapshot-id"] = snapshot.Value };
                node["refs"]!["audit-branch"] = new JsonObject { ["type"] = "branch", ["snapshot-id"] = snapshot.Value };
            });
            var report = await Inspect(staging);
            Assert.Equal("committed", report.ReceiptState);
            var historical = Assert.Single(Assert.Single(report.Attempts).Files);
            Assert.False(historical.ReferencedByCurrent);
            Assert.Contains(snapshot.Value, historical.RetainedSnapshotIds);
            Assert.Equal(new[] { "audit-branch", "audit-tag" }, historical.NamedReferences);
            Assert.Equal("referenced", historical.ReferenceState);
        }
    }

    [Fact]
    public async Task RecreatedNameDoesNotRetargetOldUuidOrTreatOldFilesAsUnreferenced()
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, file, _) = await Promote(initial.TableUuid);
        using (staging)
        {
            Execute("DELETE FROM iceberg_tables WHERE table_namespace='db' AND table_name='orders'");
            var replacement = await Write(IcebergWriteMode.Create);
            var report = await Inspect(staging);
            Assert.Equal(initial.TableUuid, report.TableUuid);
            Assert.Equal(replacement.TableUuid, report.CurrentTableUuid);
            Assert.False(report.TableIdentityMatches);
            Assert.Contains("current_table_uuid_differs", report.Issues);
            Assert.Equal("unknown", Assert.Single(Assert.Single(report.Attempts).Files).ReferenceState);
            Assert.True(File.Exists(catalog.Files.Resolve(file.FilePath)));
            Assert.Empty((await catalog.InspectMergePromotionAsync(Name, staging.Proof.OperationId, replacement.TableUuid)).Attempts);
        }
    }

    [Fact]
    public async Task MissingManifestKeepsReferenceAbsenceUnknownAndDoesNotRemovePromotedFiles()
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, file, prior) = await Promote(initial.TableUuid);
        using (staging)
        {
            File.Delete(catalog.Files.Resolve(prior.Metadata.SelectSnapshot()!.ManifestList));
            var report = await Inspect(staging);
            Assert.Contains("snapshot_reference_scan_incomplete", report.Issues);
            Assert.Equal("unknown", Assert.Single(Assert.Single(report.Attempts).Files).ReferenceState);
            Assert.True(File.Exists(catalog.Files.Resolve(file.FilePath)));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PositionDeleteTargetsAreObservedOrExplicitlyUnknownWithoutReadingTheirContents(bool explicitTarget)
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, promoted, prior) = await Promote(initial.TableUuid);
        using (staging)
        {
            var snapshot = prior.Metadata.SelectSnapshot()!;
            var writer = new IcebergManifestWriter();
            string directory = Path.GetDirectoryName(catalog.Files.Resolve(prior.MetadataLocation))!;
            string manifestPath = new Uri(Path.Combine(directory, "position-delete.avro")).AbsoluteUri;
            var delete = promoted with
            {
                FilePath = new Uri(Path.Combine(directory, "deliberately-unreadable-delete.parquet")).AbsoluteUri,
                Content = IcebergFileContent.PositionDeletes,
                ReferencedDataFile = explicitTarget ? promoted.FilePath : null
            };
            IcebergManifest manifest;
            await using (var output = File.Create(catalog.Files.Resolve(manifestPath)))
                manifest = await writer.WriteManifestAsync(output, manifestPath, prior.Metadata.CurrentSchema,
                    prior.Metadata.PartitionSpecs[0], IcebergManifestContent.Deletes, snapshot.SnapshotId,
                    snapshot.SequenceNumber, [new(IcebergEntryStatus.Added, snapshot.SnapshotId, null, null, delete)]);
            string listPath = new Uri(Path.Combine(directory, "position-delete-list.avro")).AbsoluteUri;
            await using (var output = File.Create(catalog.Files.Resolve(listPath)))
                await writer.WriteManifestListAsync(output, snapshot.SnapshotId, snapshot.ParentSnapshotId,
                    snapshot.SequenceNumber, [manifest]);
            await MutateMetadata(node => node["snapshots"]![0]!["manifest-list"] = listPath);
            var report = await Inspect(staging);
            var file = Assert.Single(Assert.Single(report.Attempts).Files);
            Assert.Equal(explicitTarget ? "referenced" : "unknown", file.ReferenceState);
            Assert.Equal(explicitTarget, file.ReferencedByCurrent);
            Assert.Equal(!explicitTarget, report.Issues.Contains("position_delete_targets_not_inspected"));
        }
    }

    [Fact]
    public async Task RepeatedManifestListEntriesConsumeTheSharedVisitBudgetAndKeepAbsenceUnknown()
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, _, prior) = await Promote(initial.TableUuid);
        using (staging)
        {
            var snapshot = prior.Metadata.SelectSnapshot()!;
            IcebergManifest? manifest = null;
            await using (var input = await catalog.Files.OpenReadAsync(snapshot.ManifestList))
                await foreach (var item in new IcebergManifestReader().ReadManifestListAsync(input)) manifest = item;
            string listPath = new Uri(Path.Combine(Path.GetDirectoryName(catalog.Files.Resolve(prior.MetadataLocation))!, "repeated-list.avro")).AbsoluteUri;
            await using (var output = File.Create(catalog.Files.Resolve(listPath)))
                await new IcebergManifestWriter().WriteManifestListAsync(output, snapshot.SnapshotId, snapshot.ParentSnapshotId,
                    snapshot.SequenceNumber, Enumerable.Repeat(manifest!, 10_001));
            await MutateMetadata(node => node["snapshots"]![0]!["manifest-list"] = listPath);
            var report = await Inspect(staging);
            Assert.Contains("manifest_list_visit_limit", report.Issues);
            Assert.Equal("unknown", Assert.Single(Assert.Single(report.Attempts).Files).ReferenceState);
            using var cancelled = new CancellationTokenSource();
            cancelled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => catalog.InspectMergePromotionAsync(Name,
                staging.Proof.OperationId, staging.Proof.TableUuid, cancelled.Token));
        }
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("malformed")]
    [InlineData("outside")]
    [InlineData("wrong-base")]
    [InlineData("link")]
    public async Task MissingOrInvalidProofNeverExpandsInventoryScope(string damage)
    {
        var initial = await Write(IcebergWriteMode.Create);
        var (staging, file, _) = await Promote(initial.TableUuid);
        using (staging)
        {
            string proof = Path.Combine(staging.DirectoryPath, "promotion.json");
            switch (damage)
            {
                case "missing": File.Delete(proof); break;
                case "malformed": File.WriteAllText(proof, "{"); break;
                case "link": File.Delete(proof); File.CreateSymbolicLink(proof, Path.Combine(root, "catalog.db")); break;
                default:
                    var node = JsonNode.Parse(await File.ReadAllTextAsync(proof))!;
                    if (damage == "outside") node["TargetDirectory"] = new Uri(root).AbsoluteUri;
                    else node["BaseMetadataLocation"] = new Uri(Path.Combine(catalog.Files.Warehouse, "missing.json")).AbsoluteUri;
                    await File.WriteAllTextAsync(proof, node.ToJsonString());
                    break;
            }
            var before = Bytes();
            var attempt = Assert.Single((await Inspect(staging)).Attempts);
            Assert.Empty(attempt.Files);
            Assert.NotEmpty(attempt.Issues);
            Assert.Equal(before, Bytes());
            Assert.True(File.Exists(catalog.Files.Resolve(file.FilePath)));
        }
    }

    [Fact]
    public async Task NormalCleanupAndLegacyCatalogHaveExplicitMissingProofWithoutSchemaMutation()
    {
        var first = await Write(IcebergWriteMode.Create);
        var operation = Guid.NewGuid();
        await catalog.SqlMergeAsync(new(Name, IcebergWriteMode.Overwrite, operation, "sqlMerge", first.TableUuid,
            first.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0), JsonSerializer.SerializeToElement(new { synthetic = true }),
            (_, directory, _) => new(new([Data(directory) with { RecordCount = 2 }], Digest), 0, 1), _ => Digest);
        var report = await catalog.InspectMergePromotionAsync(Name, operation, first.TableUuid);
        Assert.Equal("committed", report.ReceiptState);
        Assert.Empty(report.Attempts);
        Assert.Contains("attempt_proof_absent_or_cleaned", report.Issues);
        Execute("DROP TABLE qengine_iceberg_merge_staging");
        var before = Bytes();
        var legacy = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
        var missing = await legacy.InspectMergePromotionAsync(Name, operation, first.TableUuid);
        Assert.False(missing.RegistrationAvailable);
        Assert.Equal("committed", missing.ReceiptState);
        Assert.Equal(before, Bytes());
    }

    [Fact]
    public async Task NamespaceCatalogUuidAndOperationAreRequiredScope()
    {
        var first = await Write(IcebergWriteMode.Create);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => new IcebergLocalCatalog(root)
            .InspectMergePromotionAsync(Name, Guid.NewGuid(), first.TableUuid));
        await Assert.ThrowsAsync<ArgumentException>(() => catalog.InspectMergePromotionAsync(Name, Guid.Empty, first.TableUuid));
        await Assert.ThrowsAsync<ArgumentException>(() => catalog.InspectMergePromotionAsync(Name, Guid.NewGuid(), "invalid"));
        var (staging, _, _) = await Promote(first.TableUuid);
        using (staging)
        {
            var other = IcebergLocalCatalog.OpenForRecovery(root, ["db"], "other");
            Assert.Empty((await other.InspectMergePromotionAsync(Name, staging.Proof.OperationId, first.TableUuid)).Attempts);
        }
    }

    private async Task<(IcebergMergeStaging Staging, IcebergDataFile File, IcebergTable Prior)> Promote(string uuid)
    {
        var prior = await catalog.LoadTableAsync(Name);
        var staging = catalog.StartMergeStaging("db", "orders", uuid, Guid.NewGuid());
        var file = Data(staging.Payload);
        string target = Path.Combine(catalog.Files.Resolve(prior.Metadata.Location), "data", Guid.NewGuid().ToString("N"));
        return (staging, Assert.Single(staging.Promote([file], target, catalog.Files, prior.MetadataLocation)), prior);
    }

    private Task<IcebergMergePromotionInventory> Inspect(IcebergMergeStaging staging) =>
        IcebergLocalCatalog.OpenForRecovery(root, ["db"]).InspectMergePromotionAsync(Name,
            staging.Proof.OperationId, staging.Proof.TableUuid);

    private Task<IcebergWriteReceipt> Write(IcebergWriteMode mode) => catalog.WriteAsync(new(Name, mode, Guid.NewGuid(), Schema),
        (_, directory, _) => new([Data(directory)], Digest));

    private static IcebergDataFile Data(string directory)
    {
        string path = Path.Combine(directory, "part.parquet");
        File.WriteAllText(path, "data");
        return new() { FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET", RecordCount = 1,
            FileSizeInBytes = 4, Partition = new Dictionary<int, object?>(), Content = IcebergFileContent.Data };
    }

    private async Task MutateMetadata(Action<JsonObject> mutate)
    {
        var table = await catalog.LoadTableAsync(Name);
        var node = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!.AsObject();
        mutate(node);
        string path = Path.Combine(Path.GetDirectoryName(catalog.Files.Resolve(table.MetadataLocation))!, Guid.NewGuid() + ".metadata.json");
        await File.WriteAllTextAsync(path, node.ToJsonString());
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = "UPDATE iceberg_tables SET metadata_location=$location WHERE table_namespace='db' AND table_name='orders'";
        sql.Parameters.AddWithValue("$location", new Uri(path).AbsoluteUri);
        sql.ExecuteNonQuery();
    }

    private string[] Bytes() => Directory.GetFiles(root, "*", SearchOption.AllDirectories).Order()
        .Where(path => (File.GetAttributes(path) & FileAttributes.ReparsePoint) == 0)
        .Select(path => path + ":" + (Path.GetFileName(path) == "lease" ? new FileInfo(path).Length.ToString()
            : Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path))))).ToArray();

    private void Execute(string command)
    {
        using var db = Connection(); using var sql = db.CreateCommand();
        sql.CommandText = command; sql.ExecuteNonQuery();
    }
    private SqliteConnection Connection()
    {
        var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open(); return db;
    }
    public void Dispose() => Directory.Delete(root, recursive: true);
}
