using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

/// <summary>
/// Crash-safe journaled conditional writer for AWS Glue Iceberg tables using VersionId CAS.
/// Stages data, manifests, and metadata to S3 under an upload-plan digest before calling UpdateTable.
/// </summary>
public sealed class IcebergGlueWriter : IDisposable
{
    private readonly IcebergGlueCatalog catalog;
    private readonly IcebergS3FileIO storage;
    private readonly IcebergRestJournal journal;
    private readonly string[] identifier;
    private readonly string tableUuid;
    private readonly string location;
    private readonly string target;
    private readonly long stageLimit;
    private readonly bool ownsCatalog;

    private IcebergGlueWriter(IcebergGlueCatalog catalog, IcebergS3FileIO storage, IcebergRestJournal journal,
        string[] identifier, string tableUuid, string location, long stageLimit, bool ownsCatalog)
    {
        this.catalog = catalog;
        this.storage = storage;
        this.journal = journal;
        this.identifier = identifier;
        this.tableUuid = tableUuid;
        this.location = location.TrimEnd('/');
        this.stageLimit = stageLimit;
        this.ownsCatalog = ownsCatalog;
        target = Digest(new { catalog.Region, catalog.CatalogId, identifier, tableUuid, this.location });
    }

    public static IcebergGlueWriter Open(IcebergGlueCatalog catalog, IcebergS3FileIO storage,
        IReadOnlyList<string> identifier, string tableUuid, string location, long stageLimit = 64L << 20,
        bool readOnly = false)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(storage);
        ArgumentNullException.ThrowIfNull(identifier);
        if (identifier.Count != 2) throw new ArgumentException("Glue requires [database, table].", nameof(identifier));
        if (!Guid.TryParseExact(tableUuid, "D", out _)) throw new ArgumentException("Invalid table UUID.", nameof(tableUuid));
        if (string.IsNullOrEmpty(location) || !location.StartsWith("s3://", StringComparison.Ordinal))
            throw new ArgumentException("Glue writer requires an s3:// table location.", nameof(location));
        if (stageLimit <= 0) throw new ArgumentOutOfRangeException(nameof(stageLimit));
        return new(catalog, storage, new IcebergRestJournal(readOnly: readOnly), identifier.ToArray(), tableUuid, location, stageLimit, ownsCatalog: false);
    }

    public async Task<IcebergWriteReceipt?> ReconcileAsync(Guid operation, CancellationToken token = default)
    {
        if (operation == Guid.Empty) throw new ArgumentException("Expected a nonempty operation UUID.", nameof(operation));
        var intent = ReadIntent(operation);
        if (intent is null) return null;
        return await ReconcileIntentAsync(operation, intent, token).ConfigureAwait(false);
    }

    public async Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        token.ThrowIfCancellationRequested();
        if (request.OperationId == Guid.Empty || !request.Identifier.SequenceEqual(identifier) || request.ExpectedTableUuid != tableUuid)
            throw new IcebergConflictException("Glue write requires matching identifier, table UUID, and operation ID.");
        if (request.Mode is not (IcebergWriteMode.Append or IcebergWriteMode.Overwrite) ||
            request.Epoch is not null || request.InitialPartition is not null)
            throw new NotSupportedException("Glue writer supports conditional Append and Overwrite.");

        var existing = ReadIntent(request.OperationId);
        IcebergGlueTableRecord priorRecord;
        try { priorRecord = await catalog.LoadTableRecordAsync(identifier, token).ConfigureAwait(false); }
        catch (Exception error) when (existing is not null)
        {
            throw new IcebergCommitUnknownException(request.OperationId, error);
        }
        var prior = priorRecord.Table;
        if (prior.Metadata.TableUuid != tableUuid || prior.Metadata.Location.TrimEnd('/') != location)
        {
            if (existing is not null)
                throw new IcebergCommitUnknownException(request.OperationId, new InvalidDataException("Glue table identity or location changed."));
            throw new IcebergConflictException("Glue table identity or location changed.");
        }
        ValidateTable(prior);
        if (existing is null && string.IsNullOrEmpty(priorRecord.VersionId))
            throw new IcebergConflictException("Glue conditional commit requires a pinned VersionId.");

        using var scratch = new Workspace();
        var staged = stage(prior.Metadata.CurrentSchema, scratch.Data, token);
        if (staged.InputSha256 is not { Length: 64 } || !staged.InputSha256.All(char.IsAsciiHexDigit))
            throw new InvalidDataException("Glue writer requires a 64-hex SHA-256 input fingerprint.");
        string fingerprint = Digest(new
        {
            target, request.Mode, request.RequireExpectedSnapshot,
            request.ExpectedSnapshotId, request.ExpectedSchemaId, request.ExpectedSpecId,
            request.InputSchemaJson, staged.InputSha256
        });

        if (existing is not null)
        {
            if (existing.Fingerprint != fingerprint) throw new IcebergConflictException("Glue operation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, token).ConfigureAwait(false);
        }

        if ((request.ExpectedSchemaId is { } schemaId && schemaId != prior.Metadata.CurrentSchemaId) ||
            (request.ExpectedSpecId is { } specId && specId != prior.Metadata.DefaultSpecId))
            throw new IcebergConflictException("Glue table schema or partition spec changed.");
        if ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) &&
            prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("Glue table base snapshot changed.");

        Guid attempt = Guid.NewGuid();
        string dataRoot = location + "/data/" + attempt.ToString("N") + "/";
        string metaRoot = location + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var added = new List<IcebergDataFile>();
        foreach (var file in staged.Files)
        {
            string localPath = local.Resolve(file.FilePath);
            if (Path.GetDirectoryName(localPath) != scratch.Data || file.Content != IcebergFileContent.Data ||
                file.Partition.Count != 0 || file.FileFormat != "PARQUET" || file.RecordCount <= 0 ||
                file.FileSizeInBytes <= 0 || new FileInfo(localPath).Length != file.FileSizeInBytes)
                throw new InvalidDataException("Invalid staged file for Glue publication.");
            string remote = dataRoot + Path.GetFileName(localPath);
            uploads.Add(remote, localPath);
            added.Add(file with { FilePath = remote });
        }

        var artifacts = new List<string>();
        var commit = new IcebergSnapshotCommit(local, prior, prior.Metadata, scratch.Root, artifacts,
            remoteMetadataRoot: metaRoot, fingerprint: fingerprint);
        var (metaLocalUri, snapshotId) = await commit.StageAsync(request.Mode, request.OperationId, added, token).ConfigureAwait(false);
        string metaLocalPath = local.Resolve(metaLocalUri);
        string remoteMetaLocation = metaRoot + "/" + Path.GetFileName(metaLocalPath);
        foreach (var artifact in artifacts)
            uploads.Add(metaRoot + "/" + Path.GetFileName(artifact), artifact);

        if (uploads.Values.Sum(p => new FileInfo(p).Length) > stageLimit)
            throw new InvalidDataException("Glue publication exceeds its staging quota.");

        byte[] metaBytes = await File.ReadAllBytesAsync(metaLocalPath, token).ConfigureAwait(false);
        var updatedMetadata = IcebergTableMetadata.Parse(metaBytes);
        var snapshot = updatedMetadata.Snapshots.Single(s => s.SnapshotId == snapshotId);

        var receipt = new IcebergWriteReceipt(tableUuid, snapshotId, request.OperationId, added.Sum(f => f.RecordCount), false);
        var inventory = new List<IcebergRestJournal.PlannedObject>();
        foreach (var (dest, src) in uploads)
        {
            await using var fs = File.OpenRead(src);
            string sha = Convert.ToHexStringLower(await SHA256.HashDataAsync(fs, token).ConfigureAwait(false));
            inventory.Add(new(dest, fs.Length, sha));
        }

        string planDigest = journal.RecordUploadPlan(new(request.OperationId, attempt, target, tableUuid, location, fingerprint, inventory));
        var intent = new IcebergRestJournal.Intent(target, fingerprint, snapshot.ManifestList, receipt, null, attempt, planDigest);
        try
        {
            foreach (var (dest, src) in uploads)
                await storage.PutNewAsync(dest, src, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            journal.Claim(intent);
        }
        catch { journal.AbandonUploadPlan(intent); throw; }

        try
        {
            _ = await catalog.CommitMetadataAsync(identifier, priorRecord, updatedMetadata, remoteMetaLocation,
                writerStorage: null, cancellationToken: token).ConfigureAwait(false);
            _ = await ReconcileIntentAsync(request.OperationId, intent, token).ConfigureAwait(false);
            journal.CompleteUploadPlan(intent);
            return receipt;
        }
        catch (IcebergConflictException) { journal.Reject(request.OperationId); throw; }
        catch (IcebergCommitUnknownException) { throw; }
        catch (Exception error) { throw new IcebergCommitUnknownException(request.OperationId, error); }
    }

    private async Task<IcebergWriteReceipt> ReconcileIntentAsync(Guid operation, IcebergRestJournal.Intent intent, CancellationToken token)
    {
        try
        {
            var record = await catalog.LoadTableRecordAsync(identifier, token).ConfigureAwait(false);
            var table = record.Table;
            if (table.Metadata.TableUuid != tableUuid)
                throw new InvalidDataException("Glue table UUID changed.");
            var snapshot = table.Metadata.Snapshots.SingleOrDefault(s => s.SnapshotId == intent.Receipt.SnapshotId);
            bool proven = snapshot is not null && snapshot.ManifestList == intent.ManifestList &&
                new IcebergInspection(table.Metadata).InspectSnapshot(snapshot.SnapshotId).Snapshot?.IsCurrentAncestor == true &&
                snapshot.Summary.TryGetValue("qengine.commit-id", out string? id) && id == operation.ToString("D") &&
                snapshot.Summary.TryGetValue("qengine.input-sha256", out string? digest) && digest == intent.Fingerprint;
            if (!proven) throw new InvalidDataException("No matching retained Glue publication proof.");
            return intent.Receipt with { Replayed = true };
        }
        catch (Exception error) { throw new IcebergCommitUnknownException(operation, error); }
    }

    private IcebergRestJournal.Intent? ReadIntent(Guid operation)
    {
        IcebergRestJournal.Intent? intent;
        try { intent = journal.Read(operation); }
        catch (Exception error) when (error is Microsoft.Data.Sqlite.SqliteException or InvalidDataException or InvalidCastException or JsonException)
        {
            throw new IcebergCommitUnknownException(operation, error);
        }
        if (intent is not null && (intent.Target != target || intent.Receipt.OperationId != operation || intent.Receipt.TableUuid != tableUuid))
            throw new IcebergConflictException("Operation belongs to another Glue target.");
        return intent;
    }

    private static void ValidateTable(IcebergTable table)
    {
        var metadata = table.Metadata;
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        if (metadata.FormatVersion is not (2 or 3) || metadata.DefaultSortOrderId != 0 || spec.Fields.Count != 0 ||
            metadata.Properties.Keys.Any(k => k.StartsWith("encryption.", StringComparison.Ordinal) ||
                k is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Glue writes require an unpartitioned, unsorted v2/v3 table with standard storage.");
    }

    private static string Digest<T>(T value) =>
        Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(value)));

    public void Dispose()
    {
        if (ownsCatalog) catalog.Dispose();
    }

    private sealed class Workspace : IDisposable
    {
        private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("iceberg-glue-pub-");
        public string Root => root.FullName;
        public string Data => root.CreateSubdirectory("data").FullName;
        public void Dispose()
        {
            try { root.Delete(recursive: true); }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException) { }
        }
    }
}
