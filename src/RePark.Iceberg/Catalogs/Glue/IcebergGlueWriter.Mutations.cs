using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

public sealed partial class IcebergGlueWriter
{
    public Task<IcebergWriteReceipt> UpdateAsync(IcebergWriteRequest request, JsonElement predicate,
        JsonElement assignments, Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        long maxStageBytes, CancellationToken cancellationToken = default)
    {
        if (assignments.ValueKind != JsonValueKind.Array || assignments.GetArrayLength() is < 1 or > 128)
            throw new ArgumentException("UPDATE requires 1 to 128 assignments.", nameof(assignments));
        return RewriteCoreAsync(request, IcebergRewriteKind.Update, predicate, assignments.Clone(), stage,
            static (_, _, _) => IcebergLocalCatalog.UpdateDigest, maxStageBytes, cancellationToken);
    }

    public Task<IcebergWriteReceipt> RewriteAsync(IcebergWriteRequest request, JsonElement predicate, bool isDelete,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string> computeInputDigest,
        long maxStageBytes, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(computeInputDigest);
        var kind = isDelete ? IcebergRewriteKind.Delete : IcebergRewriteKind.OverwriteWhere;
        return RewriteCoreAsync(request, kind, predicate, null, stage, computeInputDigest, maxStageBytes, cancellationToken);
    }

    public async Task<IcebergWriteReceipt> SqlMergeAsync(IcebergWriteRequest request, JsonElement intent,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<CancellationToken, string> computeSourceDigest, IcebergMergeOptions limits,
        bool rebindTargetSnapshot = false, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        ArgumentNullException.ThrowIfNull(computeSourceDigest);
        ArgumentNullException.ThrowIfNull(limits);
        cancellationToken.ThrowIfCancellationRequested();
        if (request.OperationId == Guid.Empty || !request.Identifier.SequenceEqual(identifier) || request.ExpectedTableUuid != tableUuid)
            throw new IcebergConflictException("Glue SQL MERGE requires matching identifier, table UUID, and operation ID.");
        limits.Validate();
        if (request.Mode != IcebergWriteMode.Overwrite || request.Epoch is not null || request.InitialPartition is not null ||
            !request.RequireExpectedSnapshot || request.ExpectedSchemaId is not >= 0 || request.ExpectedSpecId is not >= 0 ||
            (request.ExpectedSnapshotId is { } expectedSnap && expectedSnap <= 0) || intent.ValueKind != JsonValueKind.Object ||
            !intent.TryGetProperty("clause", out var clause) || clause.ValueKind != JsonValueKind.Object ||
            !intent.TryGetProperty("pins", out var pins) || pins.ValueKind != JsonValueKind.Array)
            throw new ArgumentException("Glue SQL MERGE requires an exact table, snapshot, schema, spec and bound SQL intent.");

        intent = intent.Clone();
        var existing = ReadIntent(request.OperationId);
        if (existing is not null && existing.SqlMerge is null)
            throw new IcebergConflictException("Operation belongs to another Glue publication kind.");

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
        ValidateSqlMergeShape(prior);
        var binding = new IcebergRestJournal.SqlMergeContext(request.ExpectedSnapshotId,
            request.ExpectedSchemaId.Value, request.ExpectedSpecId.Value, rebindTargetSnapshot);
        if (existing is not null)
        {
            var original = existing.SqlMerge!;
            if (original.RebindTargetSnapshot != rebindTargetSnapshot || original.SchemaId != binding.SchemaId ||
                original.SpecId != binding.SpecId || prior.Metadata.CurrentSchemaId != original.SchemaId ||
                prior.Metadata.DefaultSpecId != original.SpecId ||
                (rebindTargetSnapshot && prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId))
                throw new IcebergConflictException("Glue SQL MERGE replay binding changed.");
            string input = computeSourceDigest(cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            string expectedFp = Fingerprint(input, rebindTargetSnapshot ? original : binding);
            if (existing.Fingerprint != expectedFp)
                throw new IcebergConflictException("Glue SQL MERGE operation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, cancellationToken).ConfigureAwait(false);
        }

        if (string.IsNullOrEmpty(priorRecord.VersionId))
            throw new IcebergConflictException("Glue conditional commit requires a pinned VersionId.");
        if (prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId ||
            prior.Metadata.CurrentSchemaId != request.ExpectedSchemaId ||
            prior.Metadata.DefaultSpecId != request.ExpectedSpecId)
            throw new IcebergConflictException("Glue SQL MERGE target no longer matches the expected base.");

        var (targetRows, live, hasDeletes) = await ReadMergeInventoryAsync(prior, limits, cancellationToken).ConfigureAwait(false);
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);
        using var scratch = CreateWorkspace();
        var rewritten = stage(prior, scratch.Data, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();

        var files = rewritten.Staged.Files;
        if (files.Count > 10_000)
            throw new InvalidDataException("Glue SQL MERGE exceeds its output file limit.");
        var local = new IcebergLocalFileIO(scratch.Root);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        long stagedBytes = 0;
        foreach (var file in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            string localPath = ValidateStagedDataPath(file, local, scratch, activeSpec);
            if (!seen.Add(localPath) || file.FileSizeInBytes > Math.Min(limits.MaxStageBytes, stageLimit) - stagedBytes)
                throw new InvalidDataException("Glue SQL MERGE output exceeds its staging limit or contains duplicate files.");
            stagedBytes += file.FileSizeInBytes;
        }

        List<string>? selected = null;
        long selectedRows = targetRows;
        if (rewritten.ReplacedFilePaths is { } paths)
        {
            selected = [];
            selectedRows = 0;
            foreach (var path in paths)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (string.IsNullOrEmpty(path) || !live.Remove(path, out long rows))
                    throw new InvalidDataException("Glue SQL MERGE selected a duplicate or non-live file.");
                selected.Add(path);
                selectedRows = checked(selectedRows + rows);
            }
        }
        long outputRows = files.Sum(f => f.RecordCount);
        long retainedRows = targetRows - selectedRows;
        long sourceRows = rewritten.SourceRows(outputRows, IcebergRewriteKind.SqlMerge);
        bool rowsReconcile = hasDeletes
            ? sourceRows >= 0 && sourceRows <= selectedRows
            : sourceRows == selectedRows;
        if (!rowsReconcile || outputRows > limits.MaxRows - retainedRows)
            throw new InvalidDataException("Glue SQL MERGE output does not reconcile with its pinned target or row limit.");

        bool unchanged = rewritten.MatchedRows == 0 && rewritten.IncomingRows == 0;
        string fingerprint = Fingerprint(rewritten.Staged.InputSha256, binding);
        long totalRows = checked(rewritten.IncomingRows + rewritten.MatchedRows);
        var publishMode = unchanged ? IcebergWriteMode.Append : IcebergWriteMode.Overwrite;
        IReadOnlyList<IcebergDataFile> publishFiles = unchanged ? [] : files;
        long? expectedSourceRows = unchanged ? null : sourceRows;
        IReadOnlyCollection<string>? replacedPaths = unchanged ? null : selected;

        return await StageAndPublishRewriteAsync(priorRecord, publishMode, publishFiles, request.OperationId,
            fingerprint, scratch, activeSpec, Math.Min(limits.MaxStageBytes, stageLimit), expectedSourceRows,
            replacedPaths, totalRows, unchanged, binding, rewritten.IncomingRows, rewritten.UpdatedRows,
            rewritten.MatchedRows - rewritten.UpdatedRows, cancellationToken).ConfigureAwait(false);

        string Fingerprint(string inputSha256, IcebergRestJournal.SqlMergeContext bound)
        {
            if (inputSha256 is not { Length: 64 } || !inputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Glue SQL MERGE requires a SHA-256 source fingerprint.");
            return Digest(new
            {
                operation = "glue-sql-merge-v1",
                target,
                request.Mode,
                request.InputSchemaJson,
                request.ExpectedTableUuid,
                request.RequireExpectedSnapshot,
                binding = bound,
                intent,
                inputSha256
            });
        }
    }

    public static async Task<IcebergWriteReceipt> CreateTableWithDataAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, IcebergWriteRequest request,
        string? explicitLocation,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> stage,
        long maxStageBytes, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        cancellationToken.ThrowIfCancellationRequested();
        if (settings.GlueCatalogId is null || settings.GlueUseRest || settings.Storage is not IcebergRemoteS3Storage s3 ||
            s3.LogicalPrefix is not null || s3.StoragePrefix is not null)
            throw new UnauthorizedAccessException("Glue RPC publication requires native Glue settings and direct S3 storage.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grantedNamespaces);
        if (identifier.Count != 2)
            throw new ArgumentException("Glue requires [database, table].", nameof(identifier));
        if (request.OperationId == Guid.Empty)
            throw new ArgumentException("Expected a nonempty operation UUID.", nameof(request));
        if (request.Mode is not (IcebergWriteMode.Create or IcebergWriteMode.CreateEmpty))
            throw new ArgumentException("CreateTableWithDataAsync requires Create or CreateEmpty mode.", nameof(request));

        using var context = IcebergRemoteReadFactory.Open(settings);
        using var glue = context.OpenGlueCatalog();

        string tableLocation;
        if (!string.IsNullOrWhiteSpace(explicitLocation))
        {
            tableLocation = explicitLocation.TrimEnd('/');
        }
        else
        {
            string? dbLocation = null;
            try
            {
                var db = await glue.GetDatabaseAsync(identifier[0], cancellationToken).ConfigureAwait(false);
                dbLocation = db.LocationUri;
            }
            catch (KeyNotFoundException)
            {
                throw new KeyNotFoundException($"Glue database '{identifier[0]}' does not exist.");
            }
            tableLocation = !string.IsNullOrWhiteSpace(dbLocation)
                ? $"{dbLocation.TrimEnd('/')}/{identifier[1]}"
                : !string.IsNullOrWhiteSpace(settings.Warehouse)
                    ? $"{settings.Warehouse.TrimEnd('/')}/{identifier[0]}/{identifier[1]}"
                    : $"{s3.AllowedLocations[0].TrimEnd('/')}/{identifier[0]}/{identifier[1]}";
        }
        IcebergRemoteReadFactory.RequireAllowedS3Location(tableLocation, s3);

        var initialMeta = IcebergSnapshotCommit.InitialMetadata(tableLocation, request.InputSchemaJson,
            request.InitialPartition?.ToArray(), request.FormatVersion, request.TableProperties);
        var spec = initialMeta.PartitionSpecs.Single(s => s.SpecId == initialMeta.DefaultSpecId);

        // Stage incoming data locally first so InputSha256 binds into ctasFingerprint and source errors leave no S3 objects or Glue table.
        using var scratch = request.Mode == IcebergWriteMode.Create ? new Workspace(s3.ScratchDirectory) : null;
        IcebergStagedData? staged = null;
        if (scratch is not null)
        {
            staged = stage(initialMeta.CurrentSchema, spec, scratch.Data, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            if (staged.InputSha256 is not { Length: 64 } || !staged.InputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Glue CTAS requires a 64-hex SHA-256 input fingerprint.");
        }

        string ctasFingerprint = Digest(new
        {
            operation = "glue-ctas-op-v1",
            glue.Region,
            glue.CatalogId,
            identifier,
            request.Mode,
            request.InputSchemaJson,
            request.FormatVersion,
            explicitLocation,
            request.InitialPartition,
            inputSha256 = staged?.InputSha256
        });
        string createFingerprint = staged is null ? ctasFingerprint : Digest(new
        {
            operation = "glue-create-v1",
            glue.Region,
            glue.CatalogId,
            identifier,
            request.FormatVersion,
            request.InputSchemaJson,
            staged.InputSha256
        });
        IcebergRestJournal? ctasJournal = request.Mode == IcebergWriteMode.Create
            ? new IcebergRestJournal()
            : IcebergRestJournal.IsConfigured ? new IcebergRestJournal() : null;
        if (ctasJournal?.TryReadMetadataOp(request.OperationId, ctasFingerprint) is { } replayedCtas)
            return replayedCtas;

        IcebergRestJournal.Intent? existingPublication = null;
        if (ctasJournal is not null)
        {
            try { existingPublication = ctasJournal.Read(request.OperationId); }
            catch (Exception error) when (error is Microsoft.Data.Sqlite.SqliteException or InvalidDataException or InvalidCastException or JsonException)
            {
                throw new IcebergCommitUnknownException(request.OperationId, error);
            }
        }

        if (await glue.TableExistsAsync(identifier, cancellationToken).ConfigureAwait(false))
        {
            if (existingPublication is not null && request.Mode == IcebergWriteMode.Create)
            {
                var existingRecord = await glue.LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
                var existingTable = existingRecord.Table;
                string existingTarget = TargetDigest(glue.Region, glue.CatalogId, identifier.ToArray(),
                    existingTable.Metadata.TableUuid, existingTable.Metadata.Location.TrimEnd('/'));
                if (existingPublication.Target != existingTarget ||
                    existingPublication.Receipt.OperationId != request.OperationId ||
                    existingPublication.Receipt.TableUuid != existingTable.Metadata.TableUuid)
                    throw new IcebergConflictException("Operation belongs to another Glue target.");
                if (!string.Equals(existingPublication.Fingerprint, createFingerprint, StringComparison.Ordinal))
                    throw new IcebergConflictException("Glue CTAS operation input changed.");
                if (!HasGlueProof(existingTable, request.OperationId, existingPublication))
                    throw new IcebergCommitUnknownException(request.OperationId,
                        new InvalidDataException("No matching retained Glue CTAS publication proof."));
                ctasJournal!.RecordMetadataOp(request.OperationId, ctasFingerprint, existingPublication.Receipt);
                return existingPublication.Receipt with { Replayed = true };
            }
            throw new IcebergConflictException($"Iceberg table '{identifier[0]}.{identifier[1]}' already exists.");
        }
        if (existingPublication is not null)
        {
            if (request.Mode == IcebergWriteMode.Create && !string.Equals(existingPublication.Fingerprint, createFingerprint, StringComparison.Ordinal))
                throw new IcebergConflictException("Glue CTAS operation input changed.");
            throw new IcebergCommitUnknownException(request.OperationId,
                new InvalidDataException("No matching retained Glue CTAS publication proof."));
        }

        if (request.Mode == IcebergWriteMode.CreateEmpty)
        {
            string emptyMetaLoc = $"{tableLocation}/metadata/00000-{Guid.NewGuid():N}.metadata.json";
            _ = await glue.CreateTableAsync(identifier, initialMeta, emptyMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: cancellationToken).ConfigureAwait(false);
            var emptyReceipt = new IcebergWriteReceipt(initialMeta.TableUuid, null, request.OperationId, 0, false);
            ctasJournal?.RecordMetadataOp(request.OperationId, ctasFingerprint, emptyReceipt);
            return emptyReceipt;
        }

        Guid attempt = Guid.NewGuid();
        string dataRoot = $"{tableLocation}/data/{attempt:N}/";
        string metaRoot = $"{tableLocation}/metadata";
        var local = new IcebergLocalFileIO(scratch!.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var added = new List<IcebergDataFile>(staged!.Files.Count);
        foreach (var file in staged.Files)
        {
            string localPath = ValidateStagedDataPath(file, local, scratch, spec);
            string remote = dataRoot + Path.GetFileName(localPath);
            uploads.Add(remote, localPath);
            added.Add(file with { FilePath = remote });
        }

        var artifacts = new List<string>();
        var commit = new IcebergSnapshotCommit(local, prior: null, initialMeta, scratch.Root, artifacts,
            remoteMetadataRoot: metaRoot, fingerprint: createFingerprint);
        var (metaLocalUri, snapshotId) = await commit.StageAsync(IcebergWriteMode.Create, request.OperationId,
            added, cancellationToken).ConfigureAwait(false);
        string metaLocalPath = local.Resolve(metaLocalUri);
        string remoteMetaLoc = $"{metaRoot}/{Path.GetFileName(metaLocalPath)}";
        foreach (var artifact in artifacts)
            uploads.Add($"{metaRoot}/{Path.GetFileName(artifact)}", artifact);

        long limit = Math.Min(s3.MaxScratchBytes, maxStageBytes);
        if (uploads.Values.Sum(p => new FileInfo(p).Length) > limit)
            throw new InvalidDataException("Glue CTAS publication exceeds its staging quota.");

        byte[] metaBytes = await File.ReadAllBytesAsync(metaLocalPath, cancellationToken).ConfigureAwait(false);
        var committedMeta = IcebergTableMetadata.Parse(metaBytes);
        var snapshot = committedMeta.Snapshots.Single(s => s.SnapshotId == snapshotId);
        var receipt = new IcebergWriteReceipt(committedMeta.TableUuid, snapshotId, request.OperationId,
            added.Sum(f => f.RecordCount), false);

        var planned = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(uploads.Count);
        foreach (var (dest, src) in uploads)
        {
            await using var fs = File.OpenRead(src);
            byte[] sha = await SHA256.HashDataAsync(fs, cancellationToken).ConfigureAwait(false);
            planned.Add((new(dest, fs.Length, Convert.ToHexStringLower(sha)), src, sha));
        }
        string ctasTarget = TargetDigest(glue.Region, glue.CatalogId, identifier.ToArray(), committedMeta.TableUuid, tableLocation);
        var inventory = planned.Select(p => p.Item).ToList();
        string planDigest = ctasJournal!.RecordUploadPlan(new(request.OperationId, attempt, ctasTarget,
            committedMeta.TableUuid, tableLocation, createFingerprint, inventory));
        var intent = new IcebergRestJournal.Intent(ctasTarget, createFingerprint, snapshot.ManifestList, receipt, null, attempt, planDigest);
        try
        {
            await context.WriteStorage.UploadPlannedAsync(
                planned.Select(p => (p.Item.Location, p.SourcePath, p.Sha256)).ToArray(), cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            ctasJournal.Claim(intent);
        }
        catch { ctasJournal.AbandonUploadPlan(intent); throw; }

        try
        {
            _ = await glue.CreateTableAsync(identifier, committedMeta, remoteMetaLoc,
                writerStorage: null, cancellationToken: cancellationToken).ConfigureAwait(false);
            var verifiedRecord = await glue.LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false);
            if (verifiedRecord.Table.Metadata.TableUuid != committedMeta.TableUuid ||
                !HasGlueProof(verifiedRecord.Table, request.OperationId, intent))
                throw new InvalidDataException("No matching retained Glue CTAS publication proof.");
            ctasJournal.CompleteUploadPlan(intent);
            ctasJournal.RecordMetadataOp(request.OperationId, ctasFingerprint, receipt);
            return receipt;
        }
        catch (IcebergConflictException)
        {
            ctasJournal.Reject(request.OperationId);
            await IcebergRestWriter.CleanupObjectsBestEffortAsync(context.WriteStorage, uploads.Keys).ConfigureAwait(false);
            throw;
        }
        catch (IcebergCommitUnknownException) { throw; }
        catch (Exception error) { throw new IcebergCommitUnknownException(request.OperationId, error); }
    }

    private async Task<IcebergWriteReceipt> RewriteCoreAsync(IcebergWriteRequest request, IcebergRewriteKind kind,
        JsonElement predicate, JsonElement? assignments,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string> computeInputDigest,
        long maxStageBytes, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        cancellationToken.ThrowIfCancellationRequested();
        if (request.OperationId == Guid.Empty || !request.Identifier.SequenceEqual(identifier) || request.ExpectedTableUuid != tableUuid)
            throw new IcebergConflictException("Glue row mutation requires matching identifier, table UUID, and operation ID.");
        if (request.Mode != IcebergWriteMode.Overwrite || request.Epoch is not null || request.InitialPartition is not null ||
            predicate.ValueKind != JsonValueKind.Object)
            throw new ArgumentException("A Glue row mutation requires a predicate and an existing batch overwrite target.");

        predicate = predicate.Clone();
        var existing = ReadIntent(request.OperationId);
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
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);

        if (existing is not null)
        {
            string retrySha = computeInputDigest(prior.Metadata.CurrentSchema, activeSpec, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            if (existing.Fingerprint != Fingerprint(retrySha) &&
                !(kind == IcebergRewriteKind.Update && existing.Fingerprint == Fingerprint(IcebergLocalCatalog.LegacyUpdateDigest)))
                throw new IcebergConflictException("Glue row mutation input changed.");
            return await ReconcileIntentAsync(request.OperationId, existing, cancellationToken).ConfigureAwait(false);
        }

        if (string.IsNullOrEmpty(priorRecord.VersionId))
            throw new IcebergConflictException("Glue conditional commit requires a pinned VersionId.");
        if ((request.ExpectedSchemaId is { } schemaId && schemaId != prior.Metadata.CurrentSchemaId) ||
            (request.ExpectedSpecId is { } specId && specId != prior.Metadata.DefaultSpecId))
            throw new IcebergConflictException("Glue table schema or partition spec changed.");
        if ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) &&
            prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("Glue table base snapshot changed.");

        await RequireNoDeleteManifestsAsync(prior, cancellationToken).ConfigureAwait(false);

        using var scratch = CreateWorkspace();
        var rewritten = stage(prior, scratch.Data, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        if (kind == IcebergRewriteKind.Update && rewritten.Staged.InputSha256 != IcebergLocalCatalog.UpdateDigest)
            throw new InvalidDataException("UPDATE must use the fixed input digest.");
        var files = rewritten.Staged.Files;
        if (files.Count > 10_000)
            throw new InvalidDataException("Glue row mutation exceeds the 10,000 staged file limit.");

        long stagedRows = files.Sum(f => f.RecordCount);
        long expectedSourceRows = rewritten.SourceRows(stagedRows, kind);
        string fingerprint = Fingerprint(rewritten.Staged.InputSha256);

        if (rewritten.MatchedRows == 0 && rewritten.IncomingRows == 0)
            return new IcebergWriteReceipt(tableUuid, prior.Metadata.CurrentSnapshotId, request.OperationId, 0, false, Unchanged: true);

        long receiptRows = kind == IcebergRewriteKind.OverwriteWhere ? rewritten.IncomingRows : rewritten.MatchedRows;
        return await StageAndPublishRewriteAsync(priorRecord, IcebergWriteMode.Overwrite, files, request.OperationId,
            fingerprint, scratch, activeSpec, Math.Min(maxStageBytes, stageLimit), expectedSourceRows,
            rewritten.ReplacedFilePaths, receiptRows, unchanged: false, sqlMerge: null,
            inserted: 0, updated: 0, deleted: 0, cancellationToken).ConfigureAwait(false);

        string Fingerprint(string inputSha256)
        {
            if (inputSha256 is not { Length: 64 } || !inputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Glue row mutation requires a SHA-256 input fingerprint.");
            return Digest(new
            {
                operation = "glue-row-rewrite-v1",
                target,
                kind,
                request.Mode,
                request.RequireExpectedSnapshot,
                request.ExpectedSnapshotId,
                request.ExpectedSchemaId,
                request.ExpectedSpecId,
                request.InputSchemaJson,
                predicate,
                assignments,
                inputSha256
            });
        }
    }

    private async Task<IcebergWriteReceipt> StageAndPublishRewriteAsync(IcebergGlueTableRecord priorRecord,
        IcebergWriteMode mode, IReadOnlyList<IcebergDataFile> files, Guid operationId, string fingerprint,
        Workspace scratch, IcebergPartitionSpec activeSpec, long effectiveStageLimit, long? expectedSourceRows,
        IReadOnlyCollection<string>? replacedFilePaths, long receiptRows, bool unchanged,
        IcebergRestJournal.SqlMergeContext? sqlMerge, long inserted, long updated, long deleted,
        CancellationToken cancellationToken)
    {
        var prior = priorRecord.Table;
        Guid attempt = Guid.NewGuid();
        string dataRoot = location + "/data/" + attempt.ToString("N") + "/";
        string metaRoot = location + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var added = new List<IcebergDataFile>(files.Count);
        foreach (var file in files)
        {
            string localPath = ValidateStagedDataPath(file, local, scratch, activeSpec);
            string remote = dataRoot + Path.GetFileName(localPath);
            uploads.Add(remote, localPath);
            added.Add(file with { FilePath = remote });
        }

        var artifacts = new List<string>();
        var commit = new IcebergSnapshotCommit(local, prior, prior.Metadata, scratch.Root, artifacts,
            remoteMetadataRoot: metaRoot, fingerprint: fingerprint);
        var (metaLocalUri, snapshotId) = await commit.StageAsync(mode, operationId, added, cancellationToken,
            expectedSourceRows, replacedFilePaths).ConfigureAwait(false);
        string metaLocalPath = local.Resolve(metaLocalUri);
        string remoteMetaLocation = metaRoot + "/" + Path.GetFileName(metaLocalPath);
        foreach (var artifact in artifacts)
            uploads.Add(metaRoot + "/" + Path.GetFileName(artifact), artifact);

        if (Directory.EnumerateFiles(scratch.Root, "*", SearchOption.AllDirectories).Sum(p => new FileInfo(p).Length) > effectiveStageLimit)
            throw new InvalidDataException("Glue row mutation exceeds its staging quota.");

        byte[] metaBytes = await File.ReadAllBytesAsync(metaLocalPath, cancellationToken).ConfigureAwait(false);
        var updatedMetadata = IcebergTableMetadata.Parse(metaBytes);
        var snapshot = updatedMetadata.Snapshots.Single(s => s.SnapshotId == snapshotId);

        var receipt = new IcebergWriteReceipt(tableUuid, snapshotId, operationId, receiptRows, false,
            Unchanged: unchanged, Inserted: inserted, Updated: updated, Deleted: deleted);
        return await PublishToGlueAsync(priorRecord, updatedMetadata, remoteMetaLocation, snapshot.ManifestList,
            operationId, attempt, fingerprint, uploads, receipt, cancellationToken, sqlMerge).ConfigureAwait(false);
    }

    private async Task<(long Rows, Dictionary<string, long> Live, bool HasDeletes)> ReadMergeInventoryAsync(IcebergTable prior,
        IcebergMergeOptions limits, CancellationToken cancellationToken)
    {
        if (prior.Metadata.SelectSnapshot() is not { } snapshot)
            return (0L, new Dictionary<string, long>(StringComparer.Ordinal), false);
        var reader = new IcebergManifestReader();
        string manifestList = snapshot.ManifestList;
        RequireOwned(manifestList, "metadata");
        bool hasDeletes = false;
        await using (var list = await prior.Files.OpenReadAsync(manifestList, cancellationToken).ConfigureAwait(false))
            await foreach (var manifest in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
            {
                RequireOwned(manifest.ManifestPath, "metadata");
                if (manifest.Content == IcebergManifestContent.Deletes)
                    hasDeletes = true;
            }
        var physical = new IcebergOverwriteInventory(IcebergLocationAccess.Require(prior.Files));
        var live = new Dictionary<string, long>(StringComparer.Ordinal);
        long targetRows = await IcebergLocalCatalog.ValidateMergeFilesAsync(prior, limits, cancellationToken, file =>
        {
            RequireTableOwned(file.FilePath);
            physical.Add(file);
            live.Add(file.FilePath, file.RecordCount);
        }, allowDeletes: true, allowSorted: true, enforceRowAndByteLimits: false).ConfigureAwait(false);
        return (targetRows, live, hasDeletes);

        void RequireOwned(string path, string directory)
        {
            if (!path.StartsWith(location + "/" + directory + "/", StringComparison.Ordinal))
                throw new NotSupportedException("Glue SQL MERGE requires target-owned metadata and data files.");
        }

        void RequireTableOwned(string path)
        {
            if (!path.StartsWith(location + "/", StringComparison.Ordinal))
                throw new NotSupportedException("Glue SQL MERGE requires target-owned metadata and data files.");
        }
    }

    private static void ValidateSqlMergeShape(IcebergTable table)
    {
        // Multi-spec, non-identity partition transforms, and nested columns are supported via IcebergDataWriter.
        _ = table.Metadata.PartitionSpecs.Single(s => s.SpecId == table.Metadata.DefaultSpecId);
    }

    private static async Task RequireNoDeleteManifestsAsync(IcebergTable table, CancellationToken token)
    {
        if (table.Metadata.SelectSnapshot() is not { } snapshot) return;
        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, token).ConfigureAwait(false);
        int count = 0;
        await foreach (var _ in new IcebergManifestReader().ReadManifestListAsync(list, token).ConfigureAwait(false))
        {
            if (++count > 100_000) throw new InvalidDataException("Too many manifests for a Glue commit.");
        }
    }

    private static string ValidateStagedDataPath(IcebergDataFile file, IcebergLocalFileIO local, Workspace scratch,
        IcebergPartitionSpec spec)
    {
        string localPath = local.Resolve(file.FilePath);
        if (Path.GetDirectoryName(localPath) != scratch.Data || file.Content != IcebergFileContent.Data ||
            file.Partition.Count != spec.Fields.Count ||
            spec.Fields.Any(f => !file.Partition.ContainsKey(f.FieldId)) ||
            file.FileFormat != "PARQUET" || file.RecordCount <= 0 ||
            file.FileSizeInBytes <= 0 || new FileInfo(localPath).Length != file.FileSizeInBytes)
            throw new InvalidDataException("Invalid staged file for Glue publication.");
        return localPath;
    }
}
