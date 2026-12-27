using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

public sealed record IcebergDeleteCommitRequest(
    IReadOnlyList<string> Identifier,
    Guid OperationId,
    string ExpectedTableUuid,
    long? ExpectedSnapshotId = null,
    IReadOnlyCollection<string>? ReplacedDeleteDataTargets = null,
    string? IntentFingerprint = null,
    string? Branch = null,
    string ReceiptKind = "delete",
    bool RequireExpectedSnapshot = false);

public sealed record IcebergReplacedDeleteEntry(
    string FilePath,
    long? ContentOffset = null,
    long? ContentSizeInBytes = null);

public sealed record IcebergStagedDeletes(
    IReadOnlyList<IcebergDataFile> DeleteFiles,
    string InputSha256,
    IReadOnlyCollection<string>? ReplacedDeleteDataTargets = null,
    IReadOnlyList<int>? DeleteFileSpecIds = null,
    IReadOnlyCollection<IcebergReplacedDeleteEntry>? ReplacedDeleteEntries = null,
    long? NewlyDeletedRows = null,
    IReadOnlyList<IcebergDataFile>? AddedDataFiles = null,
    long InsertedRows = 0,
    long UpdatedRows = 0,
    long DeletedRows = 0);

public interface IIcebergDeleteCatalog
{
    Task<IcebergWriteReceipt> CommitDeletesAsync(IcebergDeleteCommitRequest request,
        Func<IcebergTable, string, long, CancellationToken, Task<IcebergStagedDeletes>> stage,
        CancellationToken cancellationToken = default);
}

public sealed partial class IcebergLocalCatalog : IIcebergDeleteCatalog
{
    public Task<IcebergWriteReceipt> CommitDeletesAsync(IcebergDeleteCommitRequest request,
        Func<IcebergTable, string, CancellationToken, Task<IcebergStagedDeletes>> stage,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stage);
        return CommitDeletesAsync(request, (table, dataDir, _, ct) => stage(table, dataDir, ct), cancellationToken);
    }

    public async Task<IcebergWriteReceipt> CommitDeletesAsync(IcebergDeleteCommitRequest request,
        Func<IcebergTable, string, long, CancellationToken, Task<IcebergStagedDeletes>> stage,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        if (request.OperationId == Guid.Empty || !Guid.TryParse(request.ExpectedTableUuid, out var expectedUuid))
            throw new ArgumentException("Delete commit requires a valid operation ID and expected table UUID.");
        if (request.IntentFingerprint is not null && string.IsNullOrWhiteSpace(request.IntentFingerprint))
            throw new ArgumentException("Delete commit intent fingerprint cannot be empty or whitespace.");
        cancellationToken.ThrowIfCancellationRequested();

        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        string branch = string.IsNullOrEmpty(request.Branch) ? "main" : request.Branch;
        string receiptKind = string.IsNullOrEmpty(request.ReceiptKind) ? "delete" : request.ReceiptKind;
        string? earlyFingerprint = null;
        if (request.IntentFingerprint is not null)
        {
            earlyFingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
            {
                ns, name, mode = "delete-v1", tableUuid = expectedUuid.ToString("D"),
                request.ExpectedSnapshotId, intentFingerprint = request.IntentFingerprint
            })));
            if (branch != "main")
                earlyFingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { earlyFingerprint, branch })));
            using var db = Open();
            if (Receipt(db, null, ns, name, request.OperationId, earlyFingerprint, receiptKind) is { } replay)
                return await VerifyReceiptAsync(identifier, replay, cancellationToken).ConfigureAwait(false);
        }

        var prior = await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = prior.Metadata;
        if (Guid.Parse(metadata.TableUuid) != expectedUuid)
            throw new IcebergConflictException("Iceberg target does not match the expected table or snapshot.");

        long? branchBase = branch == "main"
            ? metadata.CurrentSnapshotId
            : metadata.References.TryGetValue(branch, out var brRef)
                ? (brRef.Type == "branch" ? brRef.SnapshotId
                    : throw new IcebergConflictException($"Iceberg reference '{branch}' is a tag, not a branch."))
                : null;
        IcebergWriteReceipt? priorReceipt = null;
        if (earlyFingerprint is null)
        {
            using var db = Open();
            priorReceipt = Receipt(db, null, ns, name, request.OperationId, null, receiptKind);
        }
        if (priorReceipt is null && (request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) && branchBase != request.ExpectedSnapshotId)
            throw new IcebergConflictException("Iceberg target does not match the expected table or snapshot.");
        if (metadata.Properties.Keys.Any(p => p.StartsWith("encryption.", StringComparison.Ordinal) ||
            p is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Unsupported Iceberg encryption or custom storage policy.");

        string root = Files.Resolve(metadata.Location);
        if (root == Files.Warehouse) throw new UnauthorizedAccessException("A writable table needs a dedicated directory.");
        var attemptId = Guid.NewGuid();
        string dataRoot = Files.Resolve(Path.Combine(root, "data", attemptId.ToString("N")));
        string metadataRoot = Files.Resolve(Path.Combine(root, "metadata"));
        var artifacts = new List<string>();
        long snapshotId = IcebergSnapshotCommit.AllocateSnapshotId(metadata);
        WriteAttempt? attempt = priorReceipt is null
            ? RegisterWriteAttempt(ns, name, prior, receiptKind, request.OperationId, attemptId, cancellationToken)
            : null;
        bool retain = false;
        try
        {
            Directory.CreateDirectory(dataRoot);
            Directory.CreateDirectory(metadataRoot);
            var staged = await stage(prior, dataRoot, snapshotId, cancellationToken).ConfigureAwait(false);
            if (staged.InputSha256 is not { Length: 64 } || !staged.InputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Delete commit requires a SHA-256 input fingerprint.");

            var deletes = staged.DeleteFiles.ToArray();
            var addedData = staged.AddedDataFiles?.ToArray() ?? [];
            var activeSpec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
            if (staged.DeleteFileSpecIds is not null)
            {
                if (staged.DeleteFileSpecIds.Count != deletes.Length)
                    throw new InvalidDataException("Staged delete spec ID count does not match staged delete files.");
                foreach (int sid in staged.DeleteFileSpecIds)
                    if (!metadata.PartitionSpecs.Any(s => s.SpecId == sid))
                        throw new InvalidDataException($"Staged delete references unknown partition spec ID {sid}.");
            }
            var replacedTargets = staged.ReplacedDeleteDataTargets ?? request.ReplacedDeleteDataTargets;
            var syncedFiles = new HashSet<string>(StringComparer.Ordinal);
            foreach (var file in addedData)
            {
                cancellationToken.ThrowIfCancellationRequested();
                string path = Files.Resolve(file.FilePath);
                if (Path.GetDirectoryName(path) != dataRoot || file.Content != IcebergFileContent.Data ||
                    file.FileFormat != "PARQUET" || file.Partition.Count != activeSpec.Fields.Count ||
                    activeSpec.Fields.Any(field => !file.Partition.ContainsKey(field.FieldId)) || file.RecordCount <= 0 ||
                    file.FileSizeInBytes <= 0 || new FileInfo(path).Length != file.FileSizeInBytes)
                    throw new InvalidDataException("Invalid or unowned staged Iceberg data file for row-delta commit.");
                if (priorReceipt is null && syncedFiles.Add(path))
                {
                    using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                    RandomAccess.FlushToDisk(handle);
                }
            }
            foreach (var file in deletes)
            {
                cancellationToken.ThrowIfCancellationRequested();
                string path = Files.Resolve(file.FilePath);
                if (Path.GetDirectoryName(path) != dataRoot || file.RecordCount <= 0 || file.FileSizeInBytes <= 0 ||
                    new FileInfo(path).Length != file.FileSizeInBytes)
                    throw new InvalidDataException("Invalid or unowned staged Iceberg delete file.");
                if (file.Content is not (IcebergFileContent.PositionDeletes or IcebergFileContent.EqualityDeletes))
                    throw new InvalidDataException("Staged delete entry must have position or equality delete content.");
                if (file.IsDeletionVector)
                {
                    if (metadata.FormatVersion < 3)
                        throw new NotSupportedException("Puffin deletion vectors require Iceberg format version 3.");
                    if (string.IsNullOrEmpty(file.ReferencedDataFile) || !file.ContentOffset.HasValue || !file.ContentSizeInBytes.HasValue)
                        throw new InvalidDataException("Puffin deletion vector requires referenced_data_file, content_offset and content_size_in_bytes.");
                }
                else
                {
                    if (file.FileFormat != "PARQUET")
                        throw new NotSupportedException($"Unsupported delete file format '{file.FileFormat}'.");
                    if (metadata.FormatVersion >= 3 && file.Content == IcebergFileContent.PositionDeletes)
                        throw new NotSupportedException("Iceberg v3 tables require Puffin deletion vectors instead of Parquet position delete files.");
                    if (file.Content == IcebergFileContent.EqualityDeletes && file.EqualityIds is not { Count: > 0 })
                        throw new InvalidDataException("Equality delete file requires non-empty equality_ids.");
                }
                if (priorReceipt is null && syncedFiles.Add(path))
                {
                    using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                    RandomAccess.FlushToDisk(handle);
                }
            }

            string fingerprint = earlyFingerprint ?? Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
            {
                ns, name, mode = "delete-v1", tableUuid = expectedUuid.ToString("D"),
                request.ExpectedSnapshotId, staged.InputSha256,
                replaced = request.ReplacedDeleteDataTargets?.OrderBy(s => s, StringComparer.Ordinal).ToArray()
            })));
            if (earlyFingerprint is null && branch != "main")
                fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { fingerprint, branch })));
            using (var db = Open())
                if (Receipt(db, null, ns, name, request.OperationId, fingerprint, receiptKind) is { } replay)
                    return await VerifyReceiptAsync(identifier, replay, cancellationToken).ConfigureAwait(false);
            if (priorReceipt is not null)
                throw new IcebergCommitUnknownException(request.OperationId,
                    new InvalidDataException("The completed Iceberg receipt is no longer available."));

            if (deletes.Length == 0 && addedData.Length == 0)
                return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, prior.MetadataLocation,
                    metadata.TableUuid, branchBase, 0, receiptKind, Unchanged: true), cancellationToken);

            var commit = new IcebergSnapshotCommit(Files, prior, metadata, metadataRoot, artifacts, targetBranch: branch);
            var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Append, request.OperationId, addedData,
                cancellationToken, addedDeletes: deletes, replacedDeleteDataTargets: replacedTargets,
                addedDeleteSpecIds: staged.DeleteFileSpecIds, replacedDeleteEntries: staged.ReplacedDeleteEntries,
                preallocatedSnapshotId: snapshotId).ConfigureAwait(false);
            IcebergDurability.SyncDirectories(dataRoot, metadataRoot, Files.Warehouse);
            long deleteRows = staged.NewlyDeletedRows ?? deletes.Sum(d => d.RecordCount);
            if (deleteRows < 0)
                throw new InvalidDataException("Staged delete newly deleted row count must be non-negative.");
            long receiptRows = addedData.Length > 0
                ? checked(staged.InsertedRows + staged.UpdatedRows + staged.DeletedRows)
                : deleteRows;
            long reportedDeleted = addedData.Length > 0 ? staged.DeletedRows : deleteRows;
            return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, location,
                metadata.TableUuid, snapshot, receiptRows, receiptKind,
                Inserted: staged.InsertedRows, Updated: staged.UpdatedRows, Deleted: reportedDeleted),
                cancellationToken, () => retain = true, attempt);
        }
        finally
        {
            if (!retain) CleanupStagedOutput(attempt, artifacts, dataRoot);
        }
    }
}
