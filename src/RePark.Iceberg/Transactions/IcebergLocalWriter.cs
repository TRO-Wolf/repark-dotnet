using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

public sealed record IcebergWriteRequest(IReadOnlyList<string> Identifier, IcebergWriteMode Mode,
    Guid OperationId, string InputSchemaJson, string? ExpectedTableUuid = null, long? ExpectedSnapshotId = null,
    bool RequireExpectedSnapshot = false, IcebergEpoch? Epoch = null,
    IReadOnlyList<IcebergPartitionChange>? InitialPartition = null,
    int? ExpectedSchemaId = null, int? ExpectedSpecId = null)
{
    /// <summary>One fresh ID per physical epoch submission. Excluded from the logical operation fingerprint.</summary>
    public Guid? EpochAttemptId { get; init; }
    public int FormatVersion { get; init; } = 2;
    public string? Branch { get; init; }
    public IReadOnlyDictionary<string, string>? TableProperties { get; init; }
}

public sealed record IcebergStagedData(IReadOnlyList<IcebergDataFile> Files, string InputSha256);

/// <summary>Strict, single-head local commits. Only this coordinator publishes the metadata pointer.</summary>
public sealed partial class IcebergLocalCatalog
{
    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stage);
        return WriteAsync(request, (schema, spec, directory, token) => spec.Fields.Count == 0 ? stage(schema, directory, token) :
            throw new NotSupportedException("Partitioned tables require a spec-aware staging callback."), cancellationToken);
    }

    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> stage,
        CancellationToken cancellationToken = default) => WriteCoreAsync(request, stage, null, cancellationToken);

    /// <summary>
    /// Completed retries consume only the digest callback, before creating staging directories. It must
    /// validate and hash the same ordered logical input as stage, using the supplied target schema/spec.
    /// New operations consume only stage, so a source never needs to be enumerated twice per submission.
    /// </summary>
    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> stage,
        CancellationToken cancellationToken,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string> computeInputDigest)
    {
        ArgumentNullException.ThrowIfNull(computeInputDigest);
        return WriteCoreAsync(request, stage, computeInputDigest, cancellationToken);
    }

    public Task<IcebergWriteReceipt> WriteWithMetadataAsync(IcebergWriteRequest request,
        Func<IcebergTableMetadata, string, CancellationToken, IcebergStagedData> stage,
        CancellationToken cancellationToken = default,
        Func<IcebergTableMetadata, CancellationToken, string>? computeInputDigest = null)
    {
        ArgumentNullException.ThrowIfNull(stage);
        return WriteCoreAsync(request, null, null, cancellationToken, stageMetadata: stage, digestMetadata: computeInputDigest);
    }

    private async Task<IcebergWriteReceipt> WriteCoreAsync(IcebergWriteRequest request,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData>? stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string>? computeInputDigest,
        CancellationToken cancellationToken, Rewrite? rewrite = null,
        Func<IcebergTableMetadata, string, CancellationToken, IcebergStagedData>? stageMetadata = null,
        Func<IcebergTableMetadata, CancellationToken, string>? digestMetadata = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (rewrite is null && stageMetadata is null) ArgumentNullException.ThrowIfNull(stage);
        if (request.OperationId == Guid.Empty || !Enum.IsDefined(request.Mode))
            throw new ArgumentException("A valid operation ID and write mode are required.");
        cancellationToken.ThrowIfCancellationRequested();
        request.Epoch?.Validate(request);
        if (request.EpochAttemptId is { } attemptId && (request.Epoch is null || attemptId == Guid.Empty))
            throw new ArgumentException("A staging attempt requires an append epoch and a nonempty attempt ID.");
        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        string? operationFamily = rewrite?.Kind == IcebergRewriteKind.SqlMerge ? SqlMergeOperationFamily : null;
        bool create = request.Mode is IcebergWriteMode.Create or IcebergWriteMode.CreateEmpty;
        if (create && (request.ExpectedTableUuid is not null || request.ExpectedSnapshotId.HasValue ||
            request.ExpectedSchemaId.HasValue || request.ExpectedSpecId.HasValue))
            throw new ArgumentException("Creation requires an absent target.");
        using (var db = Open())
        using (var tx = db.BeginTransaction(deferred: true))
            if (!NamespaceExists(db, tx, ns)) throw new KeyNotFoundException("No such Iceberg namespace.");

        IcebergTable? prior = create ? null : await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var partition = request.InitialPartition is null ? null : IcebergPartitionEvolution.Normalize(request.InitialPartition);
        if (partition is not null && !create)
            throw new ArgumentException("Initial partitioning is available only at table creation.");
        if (request.TableProperties is { Count: > 0 } && !create)
            throw new ArgumentException("Initial table properties are available only at table creation.");
        var dataId = Guid.NewGuid();
        var metadata = prior?.Metadata ?? IcebergSnapshotCommit.InitialMetadata(
            new Uri(CreationRoot(ns, name, dataId)).AbsoluteUri,
            request.InputSchemaJson, partition, request.FormatVersion, request.TableProperties);
        if (rewrite?.Kind == IcebergRewriteKind.SqlMerge)
        {
            using var db = Open();
            ThrowIfMergeFenced(db, null, ns, name, metadata.TableUuid, request.OperationId);
        }
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        if (metadata.Properties.Keys.Any(p => p.StartsWith("encryption.", StringComparison.Ordinal) ||
            p is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Unsupported Iceberg encryption or custom storage policy.");

        string root = Files.Resolve(metadata.Location);
        string dataRoot = Files.Resolve(Path.Combine(root, "data", dataId.ToString("N")));
        string metadataRoot = Files.Resolve(Path.Combine(root, "metadata"));
        if (root == Files.Warehouse) throw new UnauthorizedAccessException("A writable table needs a dedicated directory.");
        if (computeInputDigest is not null || digestMetadata is not null)
        {
            IcebergWriteReceipt? completed;
            using (var db = Open()) completed = Receipt(db, null, ns, name, request.OperationId, null,
                operationFamily: operationFamily);
            if (completed is not null)
            {
                string inputSha256;
                using (IcebergWriteDiagnostics.Measure("retry-digest"))
                    inputSha256 = digestMetadata is not null
                        ? digestMetadata(metadata, cancellationToken)
                        : computeInputDigest!(metadata.CurrentSchema, spec, cancellationToken);
                cancellationToken.ThrowIfCancellationRequested();
                var fingerprint = Fingerprint(inputSha256);
                // Re-read with the exact legacy fingerprint. The journal remains the authority; neither
                // caller-provided operation IDs nor a digest alone establish that a write completed.
                using (var db = Open())
                {
                    try
                    {
                        completed = Receipt(db, null, ns, name, request.OperationId, fingerprint,
                            operationFamily: operationFamily);
                    }
                    catch (IcebergConflictException) when (rewrite?.Kind == IcebergRewriteKind.Update)
                    {
                        completed = Receipt(db, null, ns, name, request.OperationId, Fingerprint(LegacyUpdateDigest),
                            operationFamily: operationFamily);
                    }
                    if (completed is null)
                        throw new IcebergCommitUnknownException(request.OperationId,
                            new InvalidDataException("The completed Iceberg receipt is no longer available."));
                }
                return await VerifyReceiptAsync(identifier, completed, cancellationToken).ConfigureAwait(false);
            }
        }
        if (partition is not null && IcebergInitialPartitionSpec.HasRedundantTimeFields(spec))
        {
            // Older writers allowed these declarations. An existing operation must still be
            // verified against its original digest, including for callers without a digest callback.
            using var db = Open();
            if (Receipt(db, null, ns, name, request.OperationId, null) is null)
                throw new ArgumentException("Only one time partition transform per source column is supported.");
        }
        if (rewrite is not null)
        {
            ValidateBase();
            await ValidateRewriteTargetAsync(prior!, cancellationToken).ConfigureAwait(false);
        }
        var artifacts = new List<string>();
        using var mergeStaging = rewrite?.Kind == IcebergRewriteKind.SqlMerge
            ? StartMergeStaging(ns, name, metadata.TableUuid, request.OperationId) : null;
        // SQL MERGE already owns a staging lease. Each creator registers its own provisional root.
        WriteAttempt? attempt = null;
        if (prior is null)
            attempt = RegisterCreateAttempt(ns, name, metadata.TableUuid, request.OperationId, dataId, cancellationToken);
        else if (mergeStaging is null)
            attempt = RegisterWriteAttempt(ns, name, prior, WriteStagingKind("data", request.Epoch?.ContextSha256),
                request.OperationId, dataId, cancellationToken);
        string stageRoot = mergeStaging?.Payload ?? dataRoot;
        bool promoted = false;
        bool retain = false;
        try
        {
            Directory.CreateDirectory(stageRoot);
            Directory.CreateDirectory(metadataRoot);
            IcebergStagedData staged;
            IcebergRewriteData? mutation = null;
            using (IcebergWriteDiagnostics.Measure("stage"))
            {
                if (rewrite is not null)
                {
                    mutation = rewrite.Stage(prior!, stageRoot, cancellationToken);
                    staged = mutation.Staged;
                    if (rewrite.Kind == IcebergRewriteKind.Update && staged.InputSha256 != UpdateDigest)
                        throw new InvalidDataException("UPDATE must use the fixed input digest.");
                }
                else
                {
                    try
                    {
                        staged = stageMetadata is not null
                            ? stageMetadata(metadata, stageRoot, cancellationToken)
                            : stage!(metadata.CurrentSchema, spec, stageRoot, cancellationToken);
                    }
                    catch (Exception error) when (request.EpochAttemptId.HasValue &&
                        error is InvalidDataException or ArgumentException or NotSupportedException or OverflowException)
                    {
                        // A synchronous staging rejection cannot have reached Publish. Never infer
                        // nonpublication from a timeout, transport error or a missing receipt.
                        ValidateBase();
                        RecordEpochRejection(ns, name, metadata.TableUuid, request);
                        throw;
                    }
                }
            }
            if ((rewrite is not null || request.Mode == IcebergWriteMode.OverwritePartitions) && staged.Files.Count > 10_000)
                throw new InvalidDataException("Iceberg rewrite exceeds the 10,000 staged file limit.");
            var added = staged.Files.ToArray();
            ValidateDigest(staged.InputSha256);
            var seen = new HashSet<string>(StringComparer.Ordinal);
            using (IcebergWriteDiagnostics.Measure("data-sync"))
            foreach (var file in added)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var path = mergeStaging?.ResolveFile(file.FilePath) ?? Files.Resolve(file.FilePath);
                if (Path.GetDirectoryName(path) != stageRoot || !seen.Add(path) || file.Content != IcebergFileContent.Data ||
                    file.FileFormat != "PARQUET" || file.Partition.Count != spec.Fields.Count ||
                    spec.Fields.Any(field => !file.Partition.ContainsKey(field.FieldId)) || file.RecordCount <= 0 ||
                    file.FileSizeInBytes <= 0 || new FileInfo(path).Length != file.FileSizeInBytes)
                    throw new InvalidDataException("Invalid or unowned staged Iceberg data file.");
                using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                RandomAccess.FlushToDisk(handle);
            }
            var fingerprint = Fingerprint(staged.InputSha256);
            using (var db = Open())
                if (Receipt(db, null, ns, name, request.OperationId, fingerprint,
                    operationFamily: operationFamily) is { } replay)
                    return await VerifyReceiptAsync(identifier, replay, cancellationToken).ConfigureAwait(false);
            if (rewrite is null) ValidateBase();
            long stagedRows = added.Sum(f => f.RecordCount);
            long? expectedSourceRows = mutation?.SourceRows(stagedRows, rewrite!.Kind);
            var merge = rewrite?.Kind == IcebergRewriteKind.SqlMerge ? mutation : null;
            long receiptRows = mutation is null ? stagedRows : rewrite!.Kind switch
            {
                IcebergRewriteKind.OverwriteWhere => mutation.IncomingRows,
                IcebergRewriteKind.SqlMerge => checked(mutation.IncomingRows + mutation.MatchedRows),
                _ => mutation.MatchedRows
            };
            using var commitPhase = IcebergWriteDiagnostics.Measure("commit");
            // Unchanged receipts never reference private output. Keep the attempt until cleanup in finally.
            if ((request.Mode == IcebergWriteMode.Append && added.Length == 0) ||
                mutation is { MatchedRows: 0, IncomingRows: 0 })
                return Publish(new(ns, name, request.OperationId, fingerprint, prior!.MetadataLocation, prior.MetadataLocation,
                    metadata.TableUuid, metadata.CurrentSnapshotId, 0, Unchanged: true, ContextSha256: request.Epoch?.ContextSha256,
                    EpochAttemptId: request.EpochAttemptId, OperationFamily: operationFamily),
                    cancellationToken, mergeAttemptId: mergeStaging?.Proof.AttemptId);
            if (mergeStaging is not null)
            {
                using var promotionPhase = IcebergWriteDiagnostics.Measure("promotion");
                added = mergeStaging.Promote(added, dataRoot, Files, prior?.MetadataLocation);
                promoted = true;
            }
            var commit = new IcebergSnapshotCommit(Files, prior, metadata, metadataRoot, artifacts, request.Epoch, targetBranch: request.Branch);
            (string location, long? snapshot) stagedCommit;
            using (IcebergWriteDiagnostics.Measure("manifest"))
                stagedCommit = await commit.StageAsync(request.Mode, request.OperationId, added, cancellationToken,
                    expectedSourceRows, mutation?.ReplacedFilePaths).ConfigureAwait(false);
            var (location, snapshot) = stagedCommit;
            if (request.Mode == IcebergWriteMode.OverwritePartitions && added.Length == 0)
                return Publish(new(ns, name, request.OperationId, fingerprint, prior!.MetadataLocation, location,
                    metadata.TableUuid, snapshot, 0, Unchanged: true), cancellationToken);
            using (IcebergWriteDiagnostics.Measure("directory-sync"))
                IcebergDurability.SyncDirectories(dataRoot, metadataRoot, Files.Warehouse);
            // Once COMMIT starts even a lost connection or a disposal error can mask success.
            using var publishPhase = IcebergWriteDiagnostics.Measure("publish");
            return Publish(new(ns, name, request.OperationId, fingerprint, prior?.MetadataLocation, location,
                metadata.TableUuid, snapshot, receiptRows, ContextSha256: request.Epoch?.ContextSha256,
                Inserted: merge?.IncomingRows ?? 0, Updated: merge?.UpdatedRows ?? 0,
                Deleted: merge is null ? 0 : merge.MatchedRows - merge.UpdatedRows, EpochAttemptId: request.EpochAttemptId,
                OperationFamily: operationFamily),
                cancellationToken, () => retain = true, attempt, mergeAttemptId: mergeStaging?.Proof.AttemptId);
        }
        finally
        {
            if (!retain) CleanupStagedOutput(attempt, artifacts, mergeStaging is null || promoted ? dataRoot : null,
                creationRoot: create ? root : null);
            if (mergeStaging is not null) CleanupMergeStaging(mergeStaging);
        }

        void ValidateBase()
        {
            string branch = string.IsNullOrEmpty(request.Branch) ? "main" : request.Branch;
            long? branchBase = branch == "main"
                ? metadata.CurrentSnapshotId
                : metadata.References.TryGetValue(branch, out var brRef)
                    ? (brRef.Type == "branch" ? brRef.SnapshotId
                        : throw new IcebergConflictException($"Iceberg reference '{branch}' is a tag, not a branch."))
                    : null;
            if ((request.ExpectedTableUuid is not null && metadata.TableUuid != request.ExpectedTableUuid) ||
                ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) &&
                 branchBase != request.ExpectedSnapshotId))
                throw new IcebergConflictException("Iceberg target does not match the expected table or snapshot.");
            if ((request.ExpectedSchemaId.HasValue && request.ExpectedSchemaId != metadata.CurrentSchemaId) ||
                (request.ExpectedSpecId.HasValue && request.ExpectedSpecId != metadata.DefaultSpecId))
                throw new IcebergConflictException("Iceberg target does not match the expected schema or partition spec.");
        }

        string Fingerprint(string inputSha256)
        {
            ValidateDigest(inputSha256);
            // Keep property names and composition identical to pre-optimization journal entries.
            var fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
            {
                ns, name, request.Mode, request.InputSchemaJson, request.ExpectedTableUuid, request.ExpectedSnapshotId,
                request.RequireExpectedSnapshot, InputSha256 = inputSha256
            })));
            if (request.FormatVersion != 2)
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { fingerprint, request.FormatVersion })));
            if (!string.IsNullOrEmpty(request.Branch))
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { fingerprint, request.Branch })));
            if (partition is not null)
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { fingerprint, partition })));
            if (request.ExpectedSchemaId.HasValue || request.ExpectedSpecId.HasValue)
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
                    { fingerprint, request.ExpectedSchemaId, request.ExpectedSpecId })));
            if (request.Epoch is { } epoch)
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { fingerprint, epoch })));
            if (rewrite is { Kind: IcebergRewriteKind.SqlMerge })
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
                    { fingerprint, operation = "sqlMerge", clause = rewrite.Predicate })));
            else if (rewrite is { Kind: IcebergRewriteKind.Update })
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
                    { fingerprint, operation = "update", rewrite.Predicate, rewrite.Assignments })));
            else if (rewrite is not null)
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
                    { fingerprint, IsDelete = rewrite.Kind == IcebergRewriteKind.Delete, rewrite.Predicate })));
            return fingerprint;
        }

        static void ValidateDigest(string digest)
        {
            if (digest is not { Length: 64 } || !digest.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Iceberg writer requires a SHA-256 input fingerprint.");
        }
    }
}
