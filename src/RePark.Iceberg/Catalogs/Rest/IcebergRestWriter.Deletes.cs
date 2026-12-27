using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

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

        string branch = string.IsNullOrEmpty(request.Branch) ? "main" : request.Branch;
        string receiptKind = string.IsNullOrEmpty(request.ReceiptKind) ? "delete" : request.ReceiptKind;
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
        if (earlyFingerprint is not null && branch != "main")
            earlyFingerprint = Digest(new { earlyFingerprint, branch });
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
        long? branchBase = branch == "main"
            ? prior.Metadata.CurrentSnapshotId
            : prior.Metadata.References.TryGetValue(branch, out var brRef)
                ? (brRef.Type == "branch" ? brRef.SnapshotId
                    : throw new IcebergConflictException($"Iceberg reference '{branch}' is a tag, not a branch."))
                : null;
        if (existing is null && (request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) && branchBase != request.ExpectedSnapshotId)
            throw new IcebergConflictException("REST delete base snapshot changed.");

        using var scratch = CreateWorkspace();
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
        if (earlyFingerprint is null && branch != "main")
            fingerprint = Digest(new { fingerprint, branch });
        var replay = await ReplayAsync(request.OperationId, fingerprint, cancellationToken).ConfigureAwait(false);
        if (replay is not null) return replay;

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
            return new IcebergWriteReceipt(grant.TableUuid, branchBase, request.OperationId,
                0, false, Unchanged: true, Kind: receiptKind);

        Guid attempt = Guid.NewGuid();
        string baseLoc = grant.Location.TrimEnd('/');
        string dataRoot = baseLoc + "/data/" + attempt.ToString("N") + "/";
        string metaRoot = baseLoc + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var localToRemote = new Dictionary<string, string>(StringComparer.Ordinal);
        var remoteAddedData = new List<IcebergDataFile>(addedData.Length);
        foreach (var file in addedData)
        {
            string localPath = ValidateStagedPath(file, local, scratch, activeSpec);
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
        var (maxRetries, minWait, maxWait) = allowRetry ? ReadCommitRetryPolicy(prior.Metadata) : (0, TimeSpan.Zero, TimeSpan.Zero);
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
        foreach (var (destination, path) in uploads)
        {
            await using var source = File.OpenRead(path);
            byte[] sha = await SHA256.HashDataAsync(source, cancellationToken).ConfigureAwait(false);
            dataInventory.Add((new(destination, source.Length, Convert.ToHexStringLower(sha)), path, sha));
        }

        IcebergRestJournal.Intent? currentIntent = null;
        List<string> lastMetaDestinations = [];
        for (int commitAttempt = 0; ; commitAttempt++)
        {
            JsonElement update;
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
                var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Append, request.OperationId, remoteAddedData,
                    cancellationToken, addedDeletes: remoteDeletes, replacedDeleteDataTargets: replacedTargets,
                    addedDeleteSpecIds: staged.DeleteFileSpecIds, replacedDeleteEntries: staged.ReplacedDeleteEntries,
                    preallocatedSnapshotId: snapshotId).ConfigureAwait(false);
                string json = metaLocal.Resolve(location);
                var metaUploads = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var path in artifacts)
                    if (path != json) metaUploads.Add(metaRoot + "/" + Path.GetFileName(path), path);
                if (uploads.Values.Concat(metaUploads.Values).Sum(p => new FileInfo(p).Length) > stageLimit)
                    throw new InvalidDataException("Remote delete publication exceeds the staging quota.");

                using var doc = JsonDocument.Parse(await File.ReadAllBytesAsync(json, cancellationToken).ConfigureAwait(false));
                update = doc.RootElement.GetProperty("snapshots").EnumerateArray().Last().Clone();
                receipt = new IcebergWriteReceipt(grant.TableUuid, snapshot, request.OperationId, receiptRows, false,
                    Kind: receiptKind, Inserted: staged.InsertedRows, Updated: staged.UpdatedRows, Deleted: reportedDeleted);
                var metaInventory = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(metaUploads.Count);
                foreach (var (destination, path) in metaUploads)
                {
                    await using var source = File.OpenRead(path);
                    byte[] sha = await SHA256.HashDataAsync(source, cancellationToken).ConfigureAwait(false);
                    metaInventory.Add((new(destination, source.Length, Convert.ToHexStringLower(sha)), path, sha));
                }
                var fullInventory = dataInventory.Select(x => x.Item).Concat(metaInventory.Select(x => x.Item)).ToList();
                string manifestList = update.GetProperty("manifest-list").GetString()!;
                var uploadPlan = new IcebergRestJournal.UploadPlan(request.OperationId, attemptId, target, grant.TableUuid,
                    grant.Location, fingerprint, fullInventory);

                if (commitAttempt == 0)
                {
                    string planDigest = journal.RecordUploadPlan(uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, manifestList, receipt, null, attemptId, planDigest);
                    try
                    {
                        var toUpload = dataInventory.Concat(metaInventory)
                            .Select(x => (x.Item.Location, x.SourcePath, x.Sha256)).ToArray();
                        await storage.UploadPlannedAsync(toUpload, cancellationToken).ConfigureAwait(false);
                        cancellationToken.ThrowIfCancellationRequested();
                        journal.Claim(intent);
                    }
                    catch { journal.AbandonUploadPlan(intent); throw; }
                }
                else
                {
                    string planDigest = journal.RecordRebaseUploadPlan(currentIntent!, uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, manifestList, receipt, null, attemptId, planDigest);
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
                await CleanupObjectsBestEffortAsync(storage, toClean).ConfigureAwait(false);
                throw;
            }
            currentIntent = intent;
            lastMetaDestinations = metaDestinations;

            try
            {
                await catalog.CommitAsync(grant.Identifier, prior.Metadata, update, cancellationToken, branch: branch).ConfigureAwait(false);
                _ = await ReconcileAsync(request.OperationId, cancellationToken).ConfigureAwait(false);
                journal.CompleteUploadPlan(intent);
                return receipt;
            }
            catch (IcebergConflictException) when (allowRetry && commitAttempt < maxRetries)
            {
                await CleanupObjectsBestEffortAsync(storage, lastMetaDestinations).ConfigureAwait(false);
                bool retryReady;
                try
                {
                    var delay = IcebergHttpHelper.ComputeRetryDelay(commitAttempt, minWait, maxWait);
                    if (delay > TimeSpan.Zero) await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                    long prevSeq = prior.Metadata.SelectSnapshot()?.SequenceNumber ?? 0;
                    (prior, storage) = await LoadForWriteAsync(cancellationToken).ConfigureAwait(false);
                    ValidateTable(prior, allowPartitioned: true);
                    retryReady = !prior.Metadata.Snapshots.Any(s => s.SnapshotId == snapshotId) &&
                        await TargetsStillDisjointAsync(prior, referencedTargets, prevSeq, cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    try { journal.Reject(request.OperationId); } catch { }
                    await CleanupObjectsBestEffortAsync(storage, uploads.Keys).ConfigureAwait(false);
                    throw;
                }
                if (!retryReady)
                {
                    journal.Reject(request.OperationId);
                    await CleanupObjectsBestEffortAsync(storage, uploads.Keys).ConfigureAwait(false);
                    throw;
                }
            }
            catch (IcebergConflictException)
            {
                journal.Reject(request.OperationId);
                await CleanupObjectsBestEffortAsync(storage, uploads.Keys.Concat(lastMetaDestinations)).ConfigureAwait(false);
                throw;
            }
            catch (IcebergCommitUnknownException) { throw; }
            catch (Exception error) { throw new IcebergCommitUnknownException(request.OperationId, error); }
        }
    }

    internal static async Task<bool> TargetsStillDisjointAsync(IcebergTable refreshed, IReadOnlySet<string> targetDataFiles,
        long priorSequenceNumber, CancellationToken token)
    {
        if (targetDataFiles.Count == 0 || refreshed.Metadata.SelectSnapshot() is not { } snap) return false;
        var liveData = new HashSet<string>(StringComparer.Ordinal);
        var reader = new IcebergManifestReader();
        await using var list = await refreshed.Files.OpenReadAsync(snap.ManifestList, token).ConfigureAwait(false);
        await foreach (var manifest in reader.ReadManifestListAsync(list, token).ConfigureAwait(false))
        {
            if (manifest.Content == IcebergManifestContent.Deletes &&
                manifest.SequenceNumber > priorSequenceNumber)
            {
                await using var delStream = await refreshed.Files.OpenReadAsync(manifest.ManifestPath, token).ConfigureAwait(false);
                await foreach (var entry in reader.ReadManifestAsync(delStream, manifest, token).ConfigureAwait(false))
                {
                    if (entry.Status == IcebergEntryStatus.Deleted) continue;
                    // Reject retry if any new delete targets our data files or is a global equality delete.
                    if (entry.DataFile.Content == IcebergFileContent.EqualityDeletes ||
                        entry.DataFile.ReferencedDataFile is null ||
                        targetDataFiles.Contains(entry.DataFile.ReferencedDataFile))
                        return false;
                }
            }
            else if (manifest.Content == IcebergManifestContent.Data)
            {
                await using var dataStream = await refreshed.Files.OpenReadAsync(manifest.ManifestPath, token).ConfigureAwait(false);
                await foreach (var entry in reader.ReadManifestAsync(dataStream, manifest, token).ConfigureAwait(false))
                    if (entry.Status != IcebergEntryStatus.Deleted) liveData.Add(entry.DataFile.FilePath);
            }
        }
        return targetDataFiles.All(liveData.Contains);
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
