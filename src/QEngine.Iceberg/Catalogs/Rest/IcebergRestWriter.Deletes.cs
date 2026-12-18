using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed partial class IcebergRestWriter
{
    public async Task<IcebergWriteReceipt> CommitDeletesAsync(IcebergDeleteCommitRequest request,
        Func<IcebergTable, string, long, CancellationToken, Task<IcebergStagedDeletes>> stage,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        cancellationToken.ThrowIfCancellationRequested();
        RequireTarget(request.Identifier, request.ExpectedTableUuid, request.OperationId);
        if (request.IntentFingerprint is not null && string.IsNullOrWhiteSpace(request.IntentFingerprint))
            throw new ArgumentException("Delete commit intent fingerprint cannot be empty or whitespace.");

        string? earlyFingerprint = request.IntentFingerprint is null
            ? null
            : Digest(new
            {
                target,
                mode = "rest-delete-v1",
                request.ExpectedTableUuid,
                request.ExpectedSnapshotId,
                request.IntentFingerprint
            });
        if (earlyFingerprint is not null)
        {
            var earlyReplay = await ReplayAsync(request.OperationId, earlyFingerprint, cancellationToken).ConfigureAwait(false);
            if (earlyReplay is not null) return earlyReplay;
        }

        var existing = ReadIntent(request.OperationId);
        IcebergTable prior;
        IcebergS3FileIO storage;
        try { (prior, storage) = await LoadForWriteAsync(cancellationToken).ConfigureAwait(false); }
        catch (Exception error) when (existing is not null)
        {
            throw new IcebergCommitUnknownException(request.OperationId, error);
        }
        ValidateTable(prior, allowPartitioned: true);
        if (existing is null && request.ExpectedSnapshotId.HasValue &&
            prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("REST delete base snapshot changed.");

        using var scratch = new Workspace();
        long snapshotId = IcebergSnapshotCommit.AllocateSnapshotId(prior.Metadata);
        var staged = await stage(prior, scratch.Data, snapshotId, cancellationToken).ConfigureAwait(false);
        if (staged.InputSha256 is not { Length: 64 } || !staged.InputSha256.All(char.IsAsciiHexDigit))
            throw new InvalidDataException("Remote delete commit requires a SHA-256 input fingerprint.");

        string fingerprint = earlyFingerprint ?? Digest(new
        {
            target,
            mode = "rest-delete-v1",
            request.ExpectedTableUuid,
            request.ExpectedSnapshotId,
            staged.InputSha256,
            replaced = request.ReplacedDeleteDataTargets?.OrderBy(s => s, StringComparer.Ordinal).ToArray()
        });
        var replay = await ReplayAsync(request.OperationId, fingerprint, cancellationToken).ConfigureAwait(false);
        if (replay is not null) return replay;

        var deletes = staged.DeleteFiles.ToArray();
        if (staged.DeleteFileSpecIds is not null)
        {
            if (staged.DeleteFileSpecIds.Count != deletes.Length)
                throw new InvalidDataException("Staged delete spec ID count does not match staged delete files.");
            foreach (int sid in staged.DeleteFileSpecIds)
                if (!prior.Metadata.PartitionSpecs.Any(s => s.SpecId == sid))
                    throw new InvalidDataException($"Staged delete references unknown partition spec ID {sid}.");
        }
        if (deletes.Length == 0)
            return new IcebergWriteReceipt(grant.TableUuid, prior.Metadata.CurrentSnapshotId, request.OperationId,
                0, false, Unchanged: true, Kind: "delete");

        Guid attempt = Guid.NewGuid();
        string baseLoc = grant.Location.TrimEnd('/');
        string dataRoot = baseLoc + "/data/" + attempt.ToString("N") + "/";
        string metaRoot = baseLoc + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var localToRemote = new Dictionary<string, string>(StringComparer.Ordinal);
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
        var artifacts = new List<string>();
        var commit = new IcebergSnapshotCommit(local, prior, prior.Metadata, scratch.Root, artifacts,
            remoteMetadataRoot: metaRoot, fingerprint: fingerprint);
        var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Append, request.OperationId, [],
            cancellationToken, addedDeletes: remoteDeletes, replacedDeleteDataTargets: replacedTargets,
            addedDeleteSpecIds: staged.DeleteFileSpecIds, replacedDeleteEntries: staged.ReplacedDeleteEntries,
            preallocatedSnapshotId: snapshotId).ConfigureAwait(false);
        string json = local.Resolve(location);
        foreach (var path in artifacts)
            if (path != json) uploads.Add(metaRoot + "/" + Path.GetFileName(path), path);
        if (uploads.Values.Sum(p => new FileInfo(p).Length) > stageLimit)
            throw new InvalidDataException("Remote delete publication exceeds the staging quota.");

        using var doc = JsonDocument.Parse(await File.ReadAllBytesAsync(json, cancellationToken).ConfigureAwait(false));
        var update = doc.RootElement.GetProperty("snapshots").EnumerateArray().Last();
        long deleteRows = staged.NewlyDeletedRows ?? deletes.Sum(d => d.RecordCount);
        if (deleteRows < 0)
            throw new InvalidDataException("Staged delete newly deleted row count must be non-negative.");
        var receipt = new IcebergWriteReceipt(grant.TableUuid, snapshot, request.OperationId, deleteRows, false,
            Kind: "delete", Deleted: deleteRows);
        var inventory = new List<IcebergRestJournal.PlannedObject>();
        foreach (var (destination, path) in uploads)
        {
            await using var source = File.OpenRead(path);
            string sha = Convert.ToHexStringLower(await SHA256.HashDataAsync(source, cancellationToken).ConfigureAwait(false));
            inventory.Add(new(destination, source.Length, sha));
        }

        string manifestList = update.GetProperty("manifest-list").GetString()!;
        string planDigest = journal.RecordUploadPlan(new(request.OperationId, attempt, target, grant.TableUuid,
            grant.Location, fingerprint, inventory));
        var intent = new IcebergRestJournal.Intent(target, fingerprint, manifestList, receipt, null, attempt, planDigest);
        try
        {
            foreach (var (destination, path) in uploads)
                await storage.PutNewAsync(destination, path, cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            journal.Claim(intent);
        }
        catch { journal.AbandonUploadPlan(intent); throw; }
        try
        {
            await catalog.CommitAsync(grant.Identifier, prior.Metadata, update, cancellationToken).ConfigureAwait(false);
            _ = await ReconcileAsync(request.OperationId, cancellationToken).ConfigureAwait(false);
            journal.CompleteUploadPlan(intent);
            return receipt;
        }
        catch (IcebergConflictException) { journal.Reject(request.OperationId); throw; }
        catch (IcebergCommitUnknownException) { throw; }
        catch (Exception error) { throw new IcebergCommitUnknownException(request.OperationId, error); }
    }

    private static string ValidateStagedDeletePath(IcebergDataFile file, int formatVersion, IcebergLocalFileIO local, Workspace scratch)
    {
        string path = local.Resolve(file.FilePath);
        if (Path.GetDirectoryName(path) != scratch.Data || file.RecordCount <= 0 || file.FileSizeInBytes <= 0 ||
            new FileInfo(path).Length != file.FileSizeInBytes)
            throw new InvalidDataException("Invalid or unowned staged remote Iceberg delete file.");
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
}
