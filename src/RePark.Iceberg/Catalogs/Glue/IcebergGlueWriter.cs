using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

/// <summary>
/// Crash-safe journaled conditional writer for AWS Glue Iceberg tables using VersionId CAS.
/// Stages data, delete/DV files, manifests, and metadata to S3 under an upload-plan digest before calling UpdateTable.
/// </summary>
public sealed partial class IcebergGlueWriter : IIcebergDeleteCatalog, IIcebergMergeCatalog, IDisposable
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
    private readonly IcebergRemoteReadContext? ownedContext;
    private readonly IReadOnlyDictionary<string, string>? initialProperties;

    private IcebergGlueWriter(IcebergGlueCatalog catalog, IcebergS3FileIO storage, IcebergRestJournal journal,
        string[] identifier, string tableUuid, string location, long stageLimit, bool ownsCatalog,
        IcebergRemoteReadContext? ownedContext = null, IReadOnlyDictionary<string, string>? initialProperties = null)
    {
        this.catalog = catalog;
        this.storage = storage;
        this.journal = journal;
        this.identifier = identifier;
        this.tableUuid = tableUuid;
        this.location = location.TrimEnd('/');
        this.stageLimit = stageLimit;
        this.ownsCatalog = ownsCatalog;
        this.ownedContext = ownedContext;
        this.initialProperties = initialProperties;
        target = TargetDigest(catalog.Region, catalog.CatalogId, identifier, tableUuid, this.location);
    }

    private static string TargetDigest(string region, string catalogId, string[] identifier, string tableUuid, string location) =>
        Digest(new { Region = region, CatalogId = catalogId, identifier, tableUuid, location });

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

    public static async Task<IcebergGlueWriter> OpenFromContextAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, bool readOnly = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);
        if (settings.GlueCatalogId is null || settings.GlueUseRest || settings.Storage is not IcebergRemoteS3Storage s3 ||
            s3.LogicalPrefix is not null || s3.StoragePrefix is not null)
            throw new UnauthorizedAccessException("Glue RPC publication requires native Glue settings and direct S3 storage.");
        if (!readOnly)
            IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grantedNamespaces);
        else if (identifier is null || identifier.Count != 2 ||
            !IcebergRemoteReadFactory.IsNamespaceAuthorized(identifier[0], grantedNamespaces))
            throw new UnauthorizedAccessException("Glue publication requires an authorized namespace grant.");
        var journal = new IcebergRestJournal(readOnly: readOnly);
        var context = IcebergRemoteReadFactory.Open(settings);
        try
        {
            var glue = context.OpenGlueCatalog();
            try
            {
                var record = await glue.LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
                string loc = record.Table.Metadata.Location.TrimEnd('/');
                IcebergRemoteReadFactory.RequireAllowedS3Location(loc, s3);
                return new(glue, context.WriteStorage, journal, identifier.ToArray(),
                    record.Table.Metadata.TableUuid, loc, s3.MaxScratchBytes, ownsCatalog: true, ownedContext: context,
                    initialProperties: record.Table.Metadata.Properties);
            }
            catch { glue.Dispose(); throw; }
        }
        catch { context.Dispose(); throw; }
    }

    public static async Task<IcebergWriteReceipt?> ReconcileAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, Guid operation,
        CancellationToken cancellationToken = default)
    {
        if (operation == Guid.Empty) throw new ArgumentException("Expected a nonempty operation UUID.", nameof(operation));
        using var observer = await OpenFromContextAsync(settings, identifier, grantedNamespaces, readOnly: true, cancellationToken)
            .ConfigureAwait(false);
        return await observer.ReconcileAsync(operation, cancellationToken).ConfigureAwait(false);
    }

    public static async Task<IcebergRestUploadInventory> InspectUploadsAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, Guid operation,
        string expectedTableUuid, CancellationToken cancellationToken = default)
    {
        if (operation == Guid.Empty) throw new ArgumentException("Expected a nonempty operation UUID.", nameof(operation));
        using var observer = await OpenFromContextAsync(settings, identifier, grantedNamespaces, readOnly: true, cancellationToken)
            .ConfigureAwait(false);
        if (!observer.identifier.SequenceEqual(identifier) || observer.tableUuid != expectedTableUuid)
            throw new IcebergConflictException("Glue upload inspection target does not match the authorized table.");
        IcebergRestJournal.Observation observation;
        try { observation = observer.journal.Observe(operation); }
        catch (Exception error) when (error is Microsoft.Data.Sqlite.SqliteException or InvalidDataException or InvalidCastException or JsonException)
        {
            throw new IcebergCommitUnknownException(operation, error);
        }
        var intent = observation.Publication;
        if (intent is not null && (intent.Target != observer.target || intent.Receipt.TableUuid != expectedTableUuid ||
            intent.Receipt.OperationId != operation || intent.Receipt.SnapshotId is not > 0))
            throw new IcebergConflictException("Publication belongs to a different operation or table.");
        foreach (var entry in observation.Plans)
        {
            var plan = entry.Plan;
            if (plan.Target != observer.target || plan.TableUuid != expectedTableUuid || plan.TableLocation != observer.location)
                throw new IcebergConflictException("Inventory belongs to a different Glue target.");
        }
        var record = await observer.catalog.LoadTableRecordAsync(observer.identifier, cancellationToken).ConfigureAwait(false);
        bool verified = intent is not null && !observation.Rejected && HasGlueProof(record.Table, operation, intent);
        string publication = intent is null ? "absent" : observation.Rejected ? "rejected" :
            verified ? "verified" : "unresolved";
        long budget = observer.stageLimit;
        int remainingVersions = 32_768;
        var attempts = new List<IcebergRestUploadAttempt>();
        foreach (var entry in observation.Plans)
        {
            var objects = new List<IcebergRestObjectInventory>();
            foreach (var item in entry.Plan.Objects)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var versions = new List<IcebergRestObjectVersion>();
                var listing = await observer.storage.ListVersionsAsync(item.Location, cancellationToken).ConfigureAwait(false);
                foreach (var version in listing)
                {
                    if (--remainingVersions < 0)
                        throw new InvalidDataException("Glue inventory exceeds the per-operation version limit.");
                    var identity = version.Object;
                    string? sha = null;
                    string state;
                    if (identity is null) state = "delete-marker";
                    else if (version.VersionId == "null") state = "unversioned";
                    else if (identity.Length != item.Length) state = "size-mismatch";
                    else if (identity.Length > budget) state = "over-budget";
                    else
                    {
                        budget -= identity.Length;
                        sha = await observer.storage.HashVersionAsync(identity, cancellationToken).ConfigureAwait(false);
                        state = sha == item.Sha256 ? "matched" : "digest-mismatch";
                    }
                    versions.Add(new(version.VersionId, version.IsLatest, state, identity?.Length, sha));
                }
                objects.Add(new(item.Location, item.Length, item.Sha256, versions));
            }
            attempts.Add(new(entry.Plan.AttemptId, entry.Claimed ? "claimed" : entry.Abandoned ? "abandoned" : "unclaimed", objects));
        }
        return new(operation, expectedTableUuid, observer.location, publication,
            verified ? intent!.Receipt.SnapshotId : null, attempts);
    }

    private static bool HasGlueProof(IcebergTable table, Guid operation, IcebergRestJournal.Intent intent)
    {
        var snapshot = table.Metadata.Snapshots.SingleOrDefault(s => s.SnapshotId == intent.Receipt.SnapshotId);
        bool reachable = snapshot is not null && (
            (table.Metadata.CurrentSnapshotId is long mainHead &&
                IcebergRefOperations.IsAncestor(table.Metadata, snapshot.SnapshotId, mainHead)) ||
            table.Metadata.References.Values.Any(r => r.Type == "branch" &&
                IcebergRefOperations.IsAncestor(table.Metadata, snapshot.SnapshotId, r.SnapshotId)));
        return reachable && snapshot!.ManifestList == intent.ManifestList &&
            (snapshot.Summary.TryGetValue("repark.commit-id", out string? id) || snapshot.Summary.TryGetValue("qengine.commit-id", out id)) && id == operation.ToString("D") &&
            (snapshot.Summary.TryGetValue("repark.input-sha256", out string? digest) || snapshot.Summary.TryGetValue("qengine.input-sha256", out digest)) && digest == intent.Fingerprint;
    }

    public void ValidateMergeRequest(IcebergMergeRequest request)
    {
        _ = IcebergLocalCatalog.NormalizeMerge(request);
        if (request.OperationId == Guid.Empty || !request.Identifier.SequenceEqual(identifier) || request.ExpectedTableUuid != tableUuid)
            throw new IcebergConflictException("Glue merge requires matching identifier, table UUID, and operation ID.");
    }

    public async Task<IcebergWriteReceipt> MergeAsync(IcebergMergeRequest request, string inputSha256,
        Func<IcebergTable, string, CancellationToken, IcebergMergeStagedData> stage, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stage);
        request = IcebergLocalCatalog.NormalizeMerge(request);
        if (request.OperationId == Guid.Empty || !request.Identifier.SequenceEqual(identifier) || request.ExpectedTableUuid != tableUuid)
            throw new IcebergConflictException("Glue merge requires matching identifier, table UUID, and operation ID.");
        var fingerprint = IcebergLocalCatalog.MergeFingerprint(request, inputSha256);
        var existing = ReadIntent(request.OperationId);
        if (existing is not null)
        {
            if (existing.Fingerprint != fingerprint)
                throw new IcebergConflictException("Glue merge operation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, cancellationToken).ConfigureAwait(false);
        }

        var priorRecord = await catalog.LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
        var prior = priorRecord.Table;
        if (prior.Metadata.TableUuid != tableUuid || prior.Metadata.Location.TrimEnd('/') != location)
            throw new IcebergConflictException("Glue table identity or location changed.");
        ValidateTable(prior);
        if (prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId).Fields.Count != 0)
            throw new NotSupportedException("Glue keyed merge currently requires an unpartitioned table.");
        if (string.IsNullOrEmpty(priorRecord.VersionId))
            throw new IcebergConflictException("Glue conditional commit requires a pinned VersionId.");
        if (prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("Glue merge base snapshot changed.");
        var (count, hasDeletes) = await IcebergLocalCatalog.ValidateMergeTableWithDeletesAsync(prior, request.Options!, cancellationToken).ConfigureAwait(false);

        using var scratch = CreateWorkspace();
        var staged = stage(prior, scratch.Data, cancellationToken);
        var counts = staged.Counts;
        long scannedTarget = checked(counts.Updated + counts.Unchanged + counts.Deleted);
        if ((hasDeletes ? scannedTarget > count : scannedTarget != count) ||
            staged.Files.Sum(f => f.RecordCount) != counts.OutputRows || counts.OutputRows > request.Options!.MaxRows)
            throw new InvalidDataException("Glue merge output is inconsistent with the target.");
        if (counts.Inserted == 0 && counts.Updated == 0 && counts.Deleted == 0)
            return new IcebergWriteReceipt(tableUuid, prior.Metadata.CurrentSnapshotId, request.OperationId,
                counts.OutputRows, false, Unchanged: true, Kind: "merge",
                Inserted: 0, Updated: 0, Deleted: 0, UnchangedRows: counts.Unchanged);

        Guid attempt = Guid.NewGuid();
        string dataRoot = location + "/data/" + attempt.ToString("N") + "/";
        string metaRoot = location + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var added = new List<IcebergDataFile>();
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);
        foreach (var file in staged.Files)
        {
            string localPath = ValidateStagedDataPath(file, local, scratch, activeSpec);
            string remote = dataRoot + Path.GetFileName(localPath);
            uploads.Add(remote, localPath);
            added.Add(file with { FilePath = remote });
        }

        var artifacts = new List<string>();
        var commit = new IcebergSnapshotCommit(local, prior, prior.Metadata, scratch.Root, artifacts,
            remoteMetadataRoot: metaRoot, fingerprint: fingerprint);
        var (metaLocalUri, committedSnapshot) = await commit.StageAsync(IcebergWriteMode.Overwrite, request.OperationId, added, cancellationToken).ConfigureAwait(false);
        string metaLocalPath = local.Resolve(metaLocalUri);
        string remoteMetaLocation = metaRoot + "/" + Path.GetFileName(metaLocalPath);
        foreach (var artifact in artifacts)
            uploads.Add(metaRoot + "/" + Path.GetFileName(artifact), artifact);
        if (uploads.Values.Sum(p => new FileInfo(p).Length) > stageLimit)
            throw new InvalidDataException("Glue merge exceeds the staging quota.");

        byte[] metaBytes = await File.ReadAllBytesAsync(metaLocalPath, cancellationToken).ConfigureAwait(false);
        var updatedMetadata = IcebergTableMetadata.Parse(metaBytes);
        var snapshot = updatedMetadata.Snapshots.Single(s => s.SnapshotId == committedSnapshot);
        var receipt = new IcebergWriteReceipt(tableUuid, committedSnapshot, request.OperationId, counts.OutputRows, false,
            Kind: "merge", Inserted: counts.Inserted, Updated: counts.Updated, Deleted: counts.Deleted, UnchangedRows: counts.Unchanged);
        return await PublishToGlueAsync(priorRecord, updatedMetadata, remoteMetaLocation, snapshot.ManifestList,
            request.OperationId, attempt, fingerprint, uploads, receipt, cancellationToken).ConfigureAwait(false);
    }

    public async Task<IcebergWriteReceipt?> ReconcileAsync(Guid operation, CancellationToken token = default)
    {
        if (operation == Guid.Empty) throw new ArgumentException("Expected a nonempty operation UUID.", nameof(operation));
        var intent = ReadIntent(operation);
        if (intent is not null)
            return await ReconcileIntentAsync(operation, intent, token).ConfigureAwait(false);
        IcebergWriteReceipt? metaReceipt;
        try { metaReceipt = journal.TryReadMetadataOpByOperation(operation); }
        catch (Exception error) when (error is Microsoft.Data.Sqlite.SqliteException or InvalidDataException or InvalidCastException or JsonException)
        {
            throw new IcebergCommitUnknownException(operation, error);
        }
        if (metaReceipt is not null)
        {
            if (metaReceipt.OperationId != operation || metaReceipt.TableUuid != tableUuid)
                throw new IcebergConflictException("Metadata operation belongs to another Glue target.");
            return metaReceipt;
        }
        return null;
    }

    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage, CancellationToken token = default) =>
        WriteAsync(request, (schema, _, dir, ct) => stage(schema, dir, ct), token);

    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> stage,
        CancellationToken token = default,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string>? computeInputDigest = null) =>
        WriteCoreAsync(request, stage, computeInputDigest, token);

    public Task<IcebergWriteReceipt> WriteWithMetadataAsync(IcebergWriteRequest request,
        Func<IcebergTableMetadata, string, CancellationToken, IcebergStagedData> stage,
        CancellationToken token = default,
        Func<IcebergTableMetadata, CancellationToken, string>? computeInputDigest = null) =>
        WriteCoreAsync(request, null, null, token, stageMetadata: stage, digestMetadata: computeInputDigest);

    private async Task<IcebergWriteReceipt> WriteCoreAsync(IcebergWriteRequest request,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData>? stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string>? computeInputDigest,
        CancellationToken token,
        Func<IcebergTableMetadata, string, CancellationToken, IcebergStagedData>? stageMetadata = null,
        Func<IcebergTableMetadata, CancellationToken, string>? digestMetadata = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (stageMetadata is null) ArgumentNullException.ThrowIfNull(stage);
        token.ThrowIfCancellationRequested();
        if (request.OperationId == Guid.Empty || !request.Identifier.SequenceEqual(identifier) || request.ExpectedTableUuid != tableUuid)
            throw new IcebergConflictException("Glue write requires matching identifier, table UUID, and operation ID.");
        if (request.Mode is not (IcebergWriteMode.Append or IcebergWriteMode.Overwrite or IcebergWriteMode.OverwritePartitions) ||
            request.Epoch is not null || request.InitialPartition is not null)
            throw new NotSupportedException("Glue writer supports conditional Append, Overwrite, and OverwritePartitions.");

        string branch = string.IsNullOrEmpty(request.Branch) ? "main" : request.Branch;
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
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);
        if (request.Mode == IcebergWriteMode.OverwritePartitions && activeSpec.Fields.Count == 0)
            throw new NotSupportedException("Dynamic partition overwrite requires a partitioned Iceberg table.");
        if (existing is null && string.IsNullOrEmpty(priorRecord.VersionId))
            throw new IcebergConflictException("Glue conditional commit requires a pinned VersionId.");

        if (existing is not null && (computeInputDigest is not null || digestMetadata is not null))
        {
            string retrySha = digestMetadata is not null
                ? digestMetadata(prior.Metadata, token)
                : computeInputDigest!(prior.Metadata.CurrentSchema, activeSpec, token);
            string retryFp = ComputeFingerprint(retrySha);
            if (existing.Fingerprint != retryFp) throw new IcebergConflictException("Glue operation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, token).ConfigureAwait(false);
        }

        using var scratch = CreateWorkspace();
        var staged = stageMetadata is not null
            ? stageMetadata(prior.Metadata, scratch.Data, token)
            : stage!(prior.Metadata.CurrentSchema, activeSpec, scratch.Data, token);
        string fingerprint = ComputeFingerprint(staged.InputSha256);

        if (existing is not null)
        {
            if (existing.Fingerprint != fingerprint) throw new IcebergConflictException("Glue operation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, token).ConfigureAwait(false);
        }

        if ((request.ExpectedSchemaId is { } schemaId && schemaId != prior.Metadata.CurrentSchemaId) ||
            (request.ExpectedSpecId is { } specId && specId != prior.Metadata.DefaultSpecId))
            throw new IcebergConflictException("Glue table schema or partition spec changed.");
        long? branchBase = branch == "main"
            ? prior.Metadata.CurrentSnapshotId
            : prior.Metadata.References.TryGetValue(branch, out var brRef)
                ? (brRef.Type == "branch" ? brRef.SnapshotId
                    : throw new IcebergConflictException($"Iceberg reference '{branch}' is a tag, not a branch."))
                : null;
        if ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) &&
            branchBase != request.ExpectedSnapshotId)
            throw new IcebergConflictException("Glue table base snapshot changed.");
        if (request.Mode == IcebergWriteMode.OverwritePartitions && staged.Files.Count == 0)
            return new IcebergWriteReceipt(tableUuid, branchBase, request.OperationId, 0, false, Unchanged: true);

        Guid attempt = Guid.NewGuid();
        string dataRoot = location + "/data/" + attempt.ToString("N") + "/";
        string metaRoot = location + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var dataUploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var added = new List<IcebergDataFile>();
        foreach (var file in staged.Files)
        {
            string localPath = local.Resolve(file.FilePath);
            if (Path.GetDirectoryName(localPath) != scratch.Data || file.Content != IcebergFileContent.Data ||
                file.Partition.Count != activeSpec.Fields.Count ||
                activeSpec.Fields.Any(f => !file.Partition.ContainsKey(f.FieldId)) ||
                file.FileFormat != "PARQUET" || file.RecordCount <= 0 ||
                file.FileSizeInBytes <= 0 || new FileInfo(localPath).Length != file.FileSizeInBytes)
                throw new InvalidDataException("Invalid staged file for Glue publication.");
            string remote = dataRoot + Path.GetFileName(localPath);
            dataUploads.Add(remote, localPath);
            added.Add(file with { FilePath = remote });
        }

        bool allowRetry = request.Mode == IcebergWriteMode.Append &&
            !request.RequireExpectedSnapshot && !request.ExpectedSnapshotId.HasValue;
        var (maxRetries, minWait, maxWait) = allowRetry
            ? IcebergRestWriter.ReadCommitRetryPolicy(prior.Metadata)
            : (0, TimeSpan.Zero, TimeSpan.Zero);

        var dataInventory = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(dataUploads.Count);
        foreach (var (dest, src) in dataUploads)
        {
            await using var fs = File.OpenRead(src);
            byte[] sha = await SHA256.HashDataAsync(fs, token).ConfigureAwait(false);
            dataInventory.Add((new(dest, fs.Length, Convert.ToHexStringLower(sha)), src, sha));
        }

        int initialSchemaId = prior.Metadata.CurrentSchemaId;
        int initialSpecId = prior.Metadata.DefaultSpecId;
        IcebergRestJournal.Intent? currentIntent = null;
        List<string> lastMetaDestinations = [];

        for (int commitAttempt = 0; ; commitAttempt++)
        {
            IcebergTableMetadata updatedMetadata;
            string remoteMetaLocation;
            IcebergWriteReceipt receipt;
            IcebergRestJournal.Intent intent;
            IcebergRestJournal.Intent? plannedRebaseIntent = null;
            List<string>? metaDestinations = null;
            try
            {
                Guid attemptId = commitAttempt == 0 ? attempt : Guid.NewGuid();
                string metaStageDir = commitAttempt == 0 ? scratch.Root : Directory.CreateDirectory(Path.Combine(scratch.Root, "rebase-" + commitAttempt)).FullName;
                var metaLocal = commitAttempt == 0 ? local : new IcebergLocalFileIO(metaStageDir);
                var artifacts = new List<string>();
                var commit = new IcebergSnapshotCommit(metaLocal, prior, prior.Metadata, metaStageDir, artifacts,
                    remoteMetadataRoot: metaRoot, fingerprint: fingerprint, targetBranch: branch);
                var (metaLocalUri, snapshotId) = await commit.StageAsync(request.Mode, request.OperationId, added, token).ConfigureAwait(false);
                string metaLocalPath = metaLocal.Resolve(metaLocalUri);
                remoteMetaLocation = metaRoot + "/" + Path.GetFileName(metaLocalPath);
                var metaUploads = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var artifact in artifacts)
                    metaUploads.Add(metaRoot + "/" + Path.GetFileName(artifact), artifact);

                if (dataUploads.Values.Concat(metaUploads.Values).Sum(p => new FileInfo(p).Length) > stageLimit)
                    throw new InvalidDataException("Glue publication exceeds its staging quota.");

                byte[] metaBytes = await File.ReadAllBytesAsync(metaLocalPath, token).ConfigureAwait(false);
                updatedMetadata = IcebergTableMetadata.Parse(metaBytes);
                var snapshot = updatedMetadata.Snapshots.Single(s => s.SnapshotId == snapshotId);
                receipt = new IcebergWriteReceipt(tableUuid, snapshotId, request.OperationId, added.Sum(f => f.RecordCount), false);

                var metaInventory = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(metaUploads.Count);
                foreach (var (dest, src) in metaUploads)
                {
                    await using var fs = File.OpenRead(src);
                    byte[] sha = await SHA256.HashDataAsync(fs, token).ConfigureAwait(false);
                    metaInventory.Add((new(dest, fs.Length, Convert.ToHexStringLower(sha)), src, sha));
                }
                var fullInventory = dataInventory.Select(x => x.Item).Concat(metaInventory.Select(x => x.Item)).ToList();
                var uploadPlan = new IcebergRestJournal.UploadPlan(request.OperationId, attemptId, target, tableUuid, location, fingerprint, fullInventory);

                if (commitAttempt == 0)
                {
                    string planDigest = journal.RecordUploadPlan(uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, snapshot.ManifestList, receipt, null, attemptId, planDigest);
                    try
                    {
                        var toUpload = dataInventory.Concat(metaInventory).Select(x => (x.Item.Location, x.SourcePath, x.Sha256)).ToArray();
                        await storage.UploadPlannedAsync(toUpload, token).ConfigureAwait(false);
                        token.ThrowIfCancellationRequested();
                        journal.Claim(intent);
                    }
                    catch { journal.AbandonUploadPlan(intent); throw; }
                }
                else
                {
                    string planDigest = journal.RecordRebaseUploadPlan(currentIntent!, uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, snapshot.ManifestList, receipt, null, attemptId, planDigest);
                    plannedRebaseIntent = intent;
                    metaDestinations = metaUploads.Keys.ToList();
                    var toUpload = metaInventory.Select(x => (x.Item.Location, x.SourcePath, x.Sha256)).ToArray();
                    await storage.UploadPlannedAsync(toUpload, token).ConfigureAwait(false);
                    token.ThrowIfCancellationRequested();
                    journal.RebaseAttempt(currentIntent!, intent);
                    plannedRebaseIntent = null;
                }
                metaDestinations ??= metaUploads.Keys.ToList();
            }
            catch when (commitAttempt >= 1)
            {
                if (plannedRebaseIntent is not null)
                    try { journal.AbandonUploadPlan(plannedRebaseIntent); } catch { }
                try { journal.Reject(request.OperationId); } catch { }
                var toClean = metaDestinations is not null
                    ? dataUploads.Keys.Concat(metaDestinations)
                    : dataUploads.Keys;
                await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, toClean).ConfigureAwait(false);
                throw;
            }
            currentIntent = intent;
            lastMetaDestinations = metaDestinations;

            try
            {
                _ = await catalog.CommitMetadataAsync(identifier, priorRecord, updatedMetadata, remoteMetaLocation,
                    writerStorage: null, cancellationToken: token).ConfigureAwait(false);
                _ = await ReconcileIntentAsync(request.OperationId, intent, token).ConfigureAwait(false);
                journal.CompleteUploadPlan(intent);
                return receipt;
            }
            catch (IcebergConflictException) when (allowRetry && commitAttempt < maxRetries)
            {
                await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, lastMetaDestinations).ConfigureAwait(false);
                bool retryReady;
                try
                {
                    var delay = IcebergHttpHelper.ComputeRetryDelay(commitAttempt, minWait, maxWait);
                    if (delay > TimeSpan.Zero) await Task.Delay(delay, token).ConfigureAwait(false);
                    priorRecord = await catalog.LoadTableRecordAsync(identifier, token).ConfigureAwait(false);
                    prior = priorRecord.Table;
                    ValidateTable(prior);
                    retryReady = prior.Metadata.TableUuid == tableUuid &&
                        prior.Metadata.Location.TrimEnd('/') == location &&
                        !string.IsNullOrEmpty(priorRecord.VersionId) &&
                        prior.Metadata.CurrentSchemaId == initialSchemaId &&
                        prior.Metadata.DefaultSpecId == initialSpecId;
                }
                catch
                {
                    try { journal.Reject(request.OperationId); } catch { }
                    await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, dataUploads.Keys).ConfigureAwait(false);
                    throw;
                }
                if (!retryReady)
                {
                    journal.Reject(request.OperationId);
                    await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, dataUploads.Keys).ConfigureAwait(false);
                    throw;
                }
            }
            catch (IcebergConflictException)
            {
                journal.Reject(request.OperationId);
                await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, dataUploads.Keys.Concat(lastMetaDestinations)).ConfigureAwait(false);
                throw;
            }
            catch (IcebergCommitUnknownException) { throw; }
            catch (Exception error) { throw new IcebergCommitUnknownException(request.OperationId, error); }
        }

        string ComputeFingerprint(string sha)
        {
            if (sha is not { Length: 64 } || !sha.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Glue writer requires a 64-hex SHA-256 input fingerprint.");
            string fp = Digest(new
            {
                target, request.Mode, request.RequireExpectedSnapshot,
                request.ExpectedSnapshotId, request.ExpectedSchemaId, request.ExpectedSpecId,
                request.InputSchemaJson, InputSha256 = sha
            });
            return branch == "main" ? fp : Digest(new { fp, branch });
        }
    }

    public async Task<IcebergWriteReceipt> CommitDeletesAsync(IcebergDeleteCommitRequest request,
        Func<IcebergTable, string, long, CancellationToken, Task<IcebergStagedDeletes>> stage,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        cancellationToken.ThrowIfCancellationRequested();
        if (request.OperationId == Guid.Empty || !request.Identifier.SequenceEqual(identifier) || request.ExpectedTableUuid != tableUuid)
            throw new IcebergConflictException("Glue delete requires matching identifier, table UUID, and operation ID.");
        if (request.IntentFingerprint is not null && string.IsNullOrWhiteSpace(request.IntentFingerprint))
            throw new ArgumentException("Delete commit intent fingerprint cannot be empty or whitespace.");

        string branch = string.IsNullOrEmpty(request.Branch) ? "main" : request.Branch;
        string? earlyFingerprint = request.IntentFingerprint is null
            ? null
            : Digest(new
            {
                target,
                mode = "glue-delete-v1",
                request.ExpectedTableUuid,
                request.ExpectedSnapshotId,
                request.IntentFingerprint
            });
        if (earlyFingerprint is not null && branch != "main")
            earlyFingerprint = Digest(new { earlyFingerprint, branch });
        var existing = ReadIntent(request.OperationId);
        if (existing is not null && earlyFingerprint is not null)
        {
            if (existing.Fingerprint != earlyFingerprint)
                throw new IcebergConflictException("Glue delete operation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, cancellationToken).ConfigureAwait(false);
        }

        IcebergGlueTableRecord priorRecord;
        try { priorRecord = await catalog.LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false); }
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
        long? branchBase = branch == "main"
            ? prior.Metadata.CurrentSnapshotId
            : prior.Metadata.References.TryGetValue(branch, out var brRef)
                ? (brRef.Type == "branch" ? brRef.SnapshotId
                    : throw new IcebergConflictException($"Iceberg reference '{branch}' is a tag, not a branch."))
                : null;
        if (existing is null)
        {
            if (string.IsNullOrEmpty(priorRecord.VersionId))
                throw new IcebergConflictException("Glue conditional commit requires a pinned VersionId.");
            if ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) && branchBase != request.ExpectedSnapshotId)
                throw new IcebergConflictException("Glue delete base snapshot changed.");
        }

        using var scratch = CreateWorkspace();
        long snapshotId = IcebergSnapshotCommit.AllocateSnapshotId(prior.Metadata);
        var staged = await stage(prior, scratch.Data, snapshotId, cancellationToken).ConfigureAwait(false);
        if (staged.InputSha256 is not { Length: 64 } || !staged.InputSha256.All(char.IsAsciiHexDigit))
            throw new InvalidDataException("Glue delete commit requires a SHA-256 input fingerprint.");

        string fingerprint = earlyFingerprint ?? Digest(new
        {
            target,
            mode = "glue-delete-v1",
            request.ExpectedTableUuid,
            request.ExpectedSnapshotId,
            staged.InputSha256,
            replaced = request.ReplacedDeleteDataTargets?.OrderBy(s => s, StringComparer.Ordinal).ToArray()
        });
        if (earlyFingerprint is null && branch != "main")
            fingerprint = Digest(new { fingerprint, branch });
        if (existing is not null)
        {
            if (existing.Fingerprint != fingerprint)
                throw new IcebergConflictException("Glue delete operation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, cancellationToken).ConfigureAwait(false);
        }

        var deletes = staged.DeleteFiles.ToArray();
        var addedData = staged.AddedDataFiles?.ToArray() ?? [];
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);
        if (staged.DeleteFileSpecIds is not null)
        {
            if (staged.DeleteFileSpecIds.Count != deletes.Length)
                throw new InvalidDataException("Staged delete spec ID count does not match staged delete files.");
            foreach (int sid in staged.DeleteFileSpecIds)
                if (!prior.Metadata.PartitionSpecs.Any(s => s.SpecId == sid))
                    throw new InvalidDataException($"Staged delete references unknown partition spec ID {sid}.");
        }
        if (deletes.Length == 0 && addedData.Length == 0)
            return new IcebergWriteReceipt(tableUuid, branchBase, request.OperationId,
                0, false, Unchanged: true, Kind: string.IsNullOrEmpty(request.ReceiptKind) ? "delete" : request.ReceiptKind);

        Guid attempt = Guid.NewGuid();
        string dataRoot = location + "/data/" + attempt.ToString("N") + "/";
        string metaRoot = location + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var localToRemote = new Dictionary<string, string>(StringComparer.Ordinal);
        var remoteAddedData = new List<IcebergDataFile>(addedData.Length);
        foreach (var file in addedData)
        {
            string localPath = ValidateStagedDataPath(file, local, scratch, activeSpec);
            string remote = dataRoot + Path.GetFileName(localPath);
            uploads.Add(remote, localPath);
            remoteAddedData.Add(file with { FilePath = remote });
        }
        var remoteDeletes = new List<IcebergDataFile>(deletes.Length);
        foreach (var file in deletes)
        {
            string localPath = ValidateStagedDeletePath(file, prior.Metadata.FormatVersion, local, scratch);
            if (!localToRemote.TryGetValue(localPath, out string? remote))
            {
                remote = dataRoot + Path.GetFileName(localPath);
                localToRemote[localPath] = remote;
                uploads.Add(remote, localPath);
            }
            remoteDeletes.Add(file with { FilePath = remote });
        }

        var replacedTargets = staged.ReplacedDeleteDataTargets ?? request.ReplacedDeleteDataTargets;
        bool allowRetry = !request.ExpectedSnapshotId.HasValue && addedData.Length == 0 && branch == "main" &&
            remoteDeletes.All(d => !string.IsNullOrEmpty(d.ReferencedDataFile));
        var (maxRetries, minWait, maxWait) = allowRetry
            ? IcebergRestWriter.ReadCommitRetryPolicy(prior.Metadata)
            : (0, TimeSpan.Zero, TimeSpan.Zero);
        var referencedTargets = remoteDeletes.Select(d => d.ReferencedDataFile!)
            .Where(s => !string.IsNullOrEmpty(s)).ToHashSet(StringComparer.Ordinal);
        long deleteRows = staged.NewlyDeletedRows ?? deletes.Sum(d => d.RecordCount);
        if (deleteRows < 0)
            throw new InvalidDataException("Staged delete newly deleted row count must be non-negative.");
        long receiptRows = addedData.Length > 0
            ? checked(staged.InsertedRows + staged.UpdatedRows + staged.DeletedRows)
            : deleteRows;
        long reportedDeleted = addedData.Length > 0 ? staged.DeletedRows : deleteRows;

        var dataInventory = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(uploads.Count);
        foreach (var (dest, src) in uploads)
        {
            await using var fs = File.OpenRead(src);
            byte[] sha = await SHA256.HashDataAsync(fs, cancellationToken).ConfigureAwait(false);
            dataInventory.Add((new(dest, fs.Length, Convert.ToHexStringLower(sha)), src, sha));
        }

        IcebergRestJournal.Intent? currentIntent = null;
        List<string> lastMetaDestinations = [];
        for (int commitAttempt = 0; ; commitAttempt++)
        {
            IcebergTableMetadata updatedMetadata;
            string remoteMetaLocation;
            IcebergWriteReceipt receipt;
            IcebergRestJournal.Intent intent;
            IcebergRestJournal.Intent? plannedRebaseIntent = null;
            List<string>? metaDestinations = null;
            try
            {
                Guid attemptId = commitAttempt == 0 ? attempt : Guid.NewGuid();
                string stageDir = commitAttempt == 0 ? scratch.Root : Directory.CreateDirectory(Path.Combine(scratch.Root, "rebase-" + commitAttempt)).FullName;
                var metaLocal = commitAttempt == 0 ? local : new IcebergLocalFileIO(stageDir);
                var artifacts = new List<string>();
                var commit = new IcebergSnapshotCommit(metaLocal, prior, prior.Metadata, stageDir, artifacts,
                    remoteMetadataRoot: metaRoot, fingerprint: fingerprint, targetBranch: branch);
                var (metaLocalUri, committedSnapshot) = await commit.StageAsync(IcebergWriteMode.Append, request.OperationId, remoteAddedData,
                    cancellationToken, addedDeletes: remoteDeletes, replacedDeleteDataTargets: replacedTargets,
                    addedDeleteSpecIds: staged.DeleteFileSpecIds, replacedDeleteEntries: staged.ReplacedDeleteEntries,
                    preallocatedSnapshotId: snapshotId).ConfigureAwait(false);
                string metaLocalPath = metaLocal.Resolve(metaLocalUri);
                remoteMetaLocation = metaRoot + "/" + Path.GetFileName(metaLocalPath);
                var metaUploads = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var artifact in artifacts)
                    metaUploads.Add(metaRoot + "/" + Path.GetFileName(artifact), artifact);
                if (uploads.Values.Concat(metaUploads.Values).Sum(p => new FileInfo(p).Length) > stageLimit)
                    throw new InvalidDataException("Glue delete publication exceeds its staging quota.");

                byte[] metaBytes = await File.ReadAllBytesAsync(metaLocalPath, cancellationToken).ConfigureAwait(false);
                updatedMetadata = IcebergTableMetadata.Parse(metaBytes);
                var snapshot = updatedMetadata.Snapshots.Single(s => s.SnapshotId == committedSnapshot);
                receipt = new IcebergWriteReceipt(tableUuid, committedSnapshot, request.OperationId, receiptRows, false,
                    Kind: string.IsNullOrEmpty(request.ReceiptKind) ? "delete" : request.ReceiptKind,
                    Inserted: staged.InsertedRows, Updated: staged.UpdatedRows, Deleted: reportedDeleted);
                var metaInventory = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(metaUploads.Count);
                foreach (var (dest, src) in metaUploads)
                {
                    await using var fs = File.OpenRead(src);
                    byte[] sha = await SHA256.HashDataAsync(fs, cancellationToken).ConfigureAwait(false);
                    metaInventory.Add((new(dest, fs.Length, Convert.ToHexStringLower(sha)), src, sha));
                }
                var fullInventory = dataInventory.Select(x => x.Item).Concat(metaInventory.Select(x => x.Item)).ToList();
                var uploadPlan = new IcebergRestJournal.UploadPlan(request.OperationId, attemptId, target, tableUuid, location, fingerprint, fullInventory);

                if (commitAttempt == 0)
                {
                    string planDigest = journal.RecordUploadPlan(uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, snapshot.ManifestList, receipt, null, attemptId, planDigest);
                    try
                    {
                        var toUpload = dataInventory.Concat(metaInventory).Select(x => (x.Item.Location, x.SourcePath, x.Sha256)).ToArray();
                        await storage.UploadPlannedAsync(toUpload, cancellationToken).ConfigureAwait(false);
                        cancellationToken.ThrowIfCancellationRequested();
                        journal.Claim(intent);
                    }
                    catch { journal.AbandonUploadPlan(intent); throw; }
                }
                else
                {
                    string planDigest = journal.RecordRebaseUploadPlan(currentIntent!, uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, snapshot.ManifestList, receipt, null, attemptId, planDigest);
                    plannedRebaseIntent = intent;
                    metaDestinations = metaUploads.Keys.ToList();
                    var toUpload = metaInventory.Select(x => (x.Item.Location, x.SourcePath, x.Sha256)).ToArray();
                    await storage.UploadPlannedAsync(toUpload, cancellationToken).ConfigureAwait(false);
                    cancellationToken.ThrowIfCancellationRequested();
                    journal.RebaseAttempt(currentIntent!, intent);
                    plannedRebaseIntent = null;
                }
                metaDestinations ??= metaUploads.Keys.ToList();
            }
            catch when (commitAttempt >= 1)
            {
                if (plannedRebaseIntent is not null)
                    try { journal.AbandonUploadPlan(plannedRebaseIntent); } catch { }
                try { journal.Reject(request.OperationId); } catch { }
                var toClean = metaDestinations is not null
                    ? uploads.Keys.Concat(metaDestinations)
                    : uploads.Keys;
                await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, toClean).ConfigureAwait(false);
                throw;
            }
            currentIntent = intent;
            lastMetaDestinations = metaDestinations;

            try
            {
                _ = await catalog.CommitMetadataAsync(identifier, priorRecord, updatedMetadata, remoteMetaLocation,
                    writerStorage: null, cancellationToken: cancellationToken).ConfigureAwait(false);
                _ = await ReconcileIntentAsync(request.OperationId, intent, cancellationToken).ConfigureAwait(false);
                journal.CompleteUploadPlan(intent);
                return receipt;
            }
            catch (IcebergConflictException) when (allowRetry && commitAttempt < maxRetries)
            {
                await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, lastMetaDestinations).ConfigureAwait(false);
                bool retryReady;
                try
                {
                    var delay = IcebergHttpHelper.ComputeRetryDelay(commitAttempt, minWait, maxWait);
                    if (delay > TimeSpan.Zero) await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                    long prevSeq = prior.Metadata.SelectSnapshot()?.SequenceNumber ?? 0;
                    priorRecord = await catalog.LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
                    prior = priorRecord.Table;
                    ValidateTable(prior);
                    retryReady = prior.Metadata.TableUuid == tableUuid &&
                        prior.Metadata.Location.TrimEnd('/') == location &&
                        !string.IsNullOrEmpty(priorRecord.VersionId) &&
                        !prior.Metadata.Snapshots.Any(s => s.SnapshotId == snapshotId) &&
                        await IcebergRestWriter.TargetsStillDisjointAsync(prior, referencedTargets, prevSeq, cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    try { journal.Reject(request.OperationId); } catch { }
                    await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, uploads.Keys).ConfigureAwait(false);
                    throw;
                }
                if (!retryReady)
                {
                    journal.Reject(request.OperationId);
                    await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, uploads.Keys).ConfigureAwait(false);
                    throw;
                }
            }
            catch (IcebergConflictException)
            {
                journal.Reject(request.OperationId);
                await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, uploads.Keys.Concat(lastMetaDestinations)).ConfigureAwait(false);
                throw;
            }
            catch (IcebergCommitUnknownException) { throw; }
            catch (Exception error) { throw new IcebergCommitUnknownException(request.OperationId, error); }
        }
    }

    private async Task<IcebergWriteReceipt> PublishToGlueAsync(IcebergGlueTableRecord priorRecord,
        IcebergTableMetadata updatedMetadata, string remoteMetaLocation, string manifestList,
        Guid operationId, Guid attempt, string fingerprint, Dictionary<string, string> uploads,
        IcebergWriteReceipt receipt, CancellationToken token, IcebergRestJournal.SqlMergeContext? sqlMerge = null)
    {
        var planned = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(uploads.Count);
        foreach (var (dest, src) in uploads)
        {
            await using var fs = File.OpenRead(src);
            byte[] sha = await SHA256.HashDataAsync(fs, token).ConfigureAwait(false);
            planned.Add((new(dest, fs.Length, Convert.ToHexStringLower(sha)), src, sha));
        }
        var inventory = planned.Select(p => p.Item).ToList();

        string planDigest = journal.RecordUploadPlan(new(operationId, attempt, target, tableUuid, location, fingerprint, inventory));
        var intent = new IcebergRestJournal.Intent(target, fingerprint, manifestList, receipt, sqlMerge, attempt, planDigest);
        try
        {
            await storage.UploadPlannedAsync(planned.Select(p => (p.Item.Location, p.SourcePath, p.Sha256)).ToArray(), token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            journal.Claim(intent);
        }
        catch { journal.AbandonUploadPlan(intent); throw; }

        try
        {
            _ = await catalog.CommitMetadataAsync(identifier, priorRecord, updatedMetadata, remoteMetaLocation,
                writerStorage: null, cancellationToken: token).ConfigureAwait(false);
            _ = await ReconcileIntentAsync(operationId, intent, token).ConfigureAwait(false);
            journal.CompleteUploadPlan(intent);
            return receipt;
        }
        catch (IcebergConflictException)
        {
            journal.Reject(operationId);
            await IcebergRestWriter.CleanupObjectsBestEffortAsync(storage, uploads.Keys).ConfigureAwait(false);
            throw;
        }
        catch (IcebergCommitUnknownException) { throw; }
        catch (Exception error) { throw new IcebergCommitUnknownException(operationId, error); }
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
            bool reachable = snapshot is not null && (
                (table.Metadata.CurrentSnapshotId is long mainHead &&
                    IcebergRefOperations.IsAncestor(table.Metadata, snapshot.SnapshotId, mainHead)) ||
                table.Metadata.References.Values.Any(r => r.Type == "branch" &&
                    IcebergRefOperations.IsAncestor(table.Metadata, snapshot.SnapshotId, r.SnapshotId)));
            bool proven = reachable && snapshot!.ManifestList == intent.ManifestList &&
                (snapshot.Summary.TryGetValue("repark.commit-id", out string? id) || snapshot.Summary.TryGetValue("qengine.commit-id", out id)) && id == operation.ToString("D") &&
                (snapshot.Summary.TryGetValue("repark.input-sha256", out string? digest) || snapshot.Summary.TryGetValue("qengine.input-sha256", out digest)) && digest == intent.Fingerprint;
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
        if (metadata.FormatVersion is not (2 or 3) ||
            metadata.Properties.Keys.Any(k => k.StartsWith("encryption.", StringComparison.Ordinal) ||
                k is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Glue writes require a v2/v3 table with standard storage.");
    }

    private static string ValidateStagedDeletePath(IcebergDataFile file, int formatVersion, IcebergLocalFileIO local, Workspace scratch)
    {
        string path = local.Resolve(file.FilePath);
        if (Path.GetDirectoryName(path) != scratch.Data || file.RecordCount <= 0 || file.FileSizeInBytes <= 0 ||
            new FileInfo(path).Length != file.FileSizeInBytes)
            throw new InvalidDataException("Invalid or unowned staged Glue Iceberg delete file.");
        if (file.Content is not (IcebergFileContent.PositionDeletes or IcebergFileContent.EqualityDeletes))
            throw new InvalidDataException("Staged delete entry must have position or equality delete content.");
        if (file.IsDeletionVector)
        {
            if (formatVersion < 3)
                throw new NotSupportedException("Puffin deletion vectors require Iceberg format version 3.");
            if (string.IsNullOrEmpty(file.ReferencedDataFile) || !file.ContentOffset.HasValue || !file.ContentSizeInBytes.HasValue)
                throw new InvalidDataException("Puffin deletion vector requires referenced_data_file, content_offset and content_size_in_bytes.");
        }
        else
        {
            if (file.FileFormat != "PARQUET")
                throw new NotSupportedException($"Unsupported delete file format '{file.FileFormat}'.");
            if (formatVersion >= 3 && file.Content == IcebergFileContent.PositionDeletes)
                throw new NotSupportedException("Iceberg v3 tables require Puffin deletion vectors instead of Parquet position delete files.");
            if (file.Content == IcebergFileContent.EqualityDeletes && file.EqualityIds is not { Count: > 0 })
                throw new InvalidDataException("Equality delete file requires non-empty equality_ids.");
        }
        return path;
    }

    private static string Digest<T>(T value) =>
        Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(value)));

    internal async Task<string?> TryGetWritePropertyAsync(string key, Guid operationId, CancellationToken token)
    {
        try
        {
            if (operationId != Guid.Empty && ReadIntent(operationId) is { } existing && existing.Receipt.Kind != "delete")
                return null;
            if (initialProperties is not null)
                return initialProperties.TryGetValue(key, out string? v) ? v : null;
            var prior = await catalog.LoadTableRecordAsync(identifier, token).ConfigureAwait(false);
            return prior.Table.Metadata.Properties.TryGetValue(key, out string? loaded) ? loaded : null;
        }
        catch { return null; }
    }

    public void Dispose()
    {
        if (ownsCatalog) catalog.Dispose();
        ownedContext?.Dispose();
    }

    private Workspace CreateWorkspace() =>
        new((ownedContext?.Settings.Storage as IcebergRemoteS3Storage)?.ScratchDirectory);

    private sealed class Workspace(string? baseDirectory = null) : IDisposable
    {
        private readonly DirectoryInfo root = IcebergScratchDirectory.CreateSubdirectory(baseDirectory, "iceberg-glue-pub-");
        public string Root => root.FullName;
        public string Data => root.CreateSubdirectory("data").FullName;
        public void Dispose()
        {
            try { root.Delete(recursive: true); }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException) { }
        }
    }
}
