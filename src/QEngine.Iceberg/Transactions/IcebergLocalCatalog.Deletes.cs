using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed record IcebergDeleteCommitRequest(
    IReadOnlyList<string> Identifier,
    Guid OperationId,
    string ExpectedTableUuid,
    long? ExpectedSnapshotId = null,
    IReadOnlyCollection<string>? ReplacedDeleteDataTargets = null);

public sealed record IcebergStagedDeletes(
    IReadOnlyList<IcebergDataFile> DeleteFiles,
    string InputSha256,
    IReadOnlyCollection<string>? ReplacedDeleteDataTargets = null);

public sealed partial class IcebergLocalCatalog
{
    public async Task<IcebergWriteReceipt> CommitDeletesAsync(IcebergDeleteCommitRequest request,
        Func<IcebergTable, string, CancellationToken, Task<IcebergStagedDeletes>> stage,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        if (request.OperationId == Guid.Empty || !Guid.TryParse(request.ExpectedTableUuid, out var expectedUuid))
            throw new ArgumentException("Delete commit requires a valid operation ID and expected table UUID.");
        cancellationToken.ThrowIfCancellationRequested();

        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        var prior = await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = prior.Metadata;
        if (Guid.Parse(metadata.TableUuid) != expectedUuid ||
            (request.ExpectedSnapshotId.HasValue && metadata.CurrentSnapshotId != request.ExpectedSnapshotId))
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
        var attempt = RegisterWriteAttempt(ns, name, prior, "delete", request.OperationId, attemptId, cancellationToken);
        bool retain = false;
        try
        {
            Directory.CreateDirectory(dataRoot);
            Directory.CreateDirectory(metadataRoot);
            var staged = await stage(prior, dataRoot, cancellationToken).ConfigureAwait(false);
            if (staged.InputSha256 is not { Length: 64 } || !staged.InputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Delete commit requires a SHA-256 input fingerprint.");

            var deletes = staged.DeleteFiles.ToArray();
            var replacedTargets = staged.ReplacedDeleteDataTargets ?? request.ReplacedDeleteDataTargets;
            var syncedFiles = new HashSet<string>(StringComparer.Ordinal);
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
                if (syncedFiles.Add(path))
                {
                    using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                    RandomAccess.FlushToDisk(handle);
                }
            }

            var sortedReplaced = replacedTargets?.OrderBy(s => s, StringComparer.Ordinal).ToArray();
            string fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
            {
                ns, name, mode = "delete-v1", tableUuid = expectedUuid.ToString("D"),
                request.ExpectedSnapshotId, staged.InputSha256, replaced = sortedReplaced
            })));
            using (var db = Open())
                if (Receipt(db, null, ns, name, request.OperationId, fingerprint, "delete") is { } replay)
                    return await VerifyReceiptAsync(identifier, replay, cancellationToken).ConfigureAwait(false);

            if (deletes.Length == 0)
                return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, prior.MetadataLocation,
                    metadata.TableUuid, metadata.CurrentSnapshotId, 0, "delete", Unchanged: true), cancellationToken);

            var commit = new IcebergSnapshotCommit(Files, prior, metadata, metadataRoot, artifacts);
            var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Append, request.OperationId, [],
                cancellationToken, addedDeletes: deletes, replacedDeleteDataTargets: replacedTargets).ConfigureAwait(false);
            IcebergDurability.SyncDirectories(dataRoot, metadataRoot, Files.Warehouse);
            long deleteRows = deletes.Sum(d => d.RecordCount);
            return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, location,
                metadata.TableUuid, snapshot, deleteRows, "delete", Deleted: deleteRows),
                cancellationToken, () => retain = true, attempt);
        }
        finally
        {
            if (!retain) CleanupStagedOutput(attempt, artifacts, dataRoot);
        }
    }
}
