using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

public sealed partial class IcebergRestWriter
{
    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage, CancellationToken token) =>
        WriteCoreAsync(request, (schema, _, dir, ct) => stage(schema, dir, ct), null, token);

    /// <summary>
    /// Journaled retries validate and hash the same ordered logical input as stage without creating
    /// publication files. A fresh retained REST snapshot proof is still required before returning a
    /// receipt. New operations consume only stage, so each submission enumerates its input once.
    /// </summary>
    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage, CancellationToken token,
        Func<IcebergSchema, CancellationToken, string> computeInputDigest)
    {
        ArgumentNullException.ThrowIfNull(computeInputDigest);
        return WriteCoreAsync(request, (schema, _, dir, ct) => stage(schema, dir, ct),
            (schema, _, ct) => computeInputDigest(schema, ct), token);
    }

    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> stage,
        CancellationToken token,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string>? computeInputDigest = null) =>
        WriteCoreAsync(request, stage, computeInputDigest, token);

    public Task<IcebergWriteReceipt> WriteWithMetadataAsync(IcebergWriteRequest request,
        Func<IcebergTableMetadata, string, CancellationToken, IcebergStagedData> stage,
        CancellationToken token = default,
        Func<IcebergTableMetadata, CancellationToken, string>? computeInputDigest = null) =>
        WriteCoreAsync(request, null, null, token, stageMetadata: stage, digestMetadata: computeInputDigest);

    private async Task<IcebergWriteReceipt> WriteCoreAsync(IcebergWriteRequest request,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData>? stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string>? computeInputDigest, CancellationToken token,
        Func<IcebergTableMetadata, string, CancellationToken, IcebergStagedData>? stageMetadata = null,
        Func<IcebergTableMetadata, CancellationToken, string>? digestMetadata = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (stageMetadata is null) ArgumentNullException.ThrowIfNull(stage);
        token.ThrowIfCancellationRequested();
        RequireTarget(request.Identifier, request.ExpectedTableUuid, request.OperationId);
        if (request.Mode is not (IcebergWriteMode.Append or IcebergWriteMode.Overwrite or IcebergWriteMode.OverwritePartitions) ||
            request.Epoch is not null || request.InitialPartition is not null)
            throw new NotSupportedException("REST publication requires conditional append, overwrite, or overwritePartitions of an existing table.");
        string branch = string.IsNullOrEmpty(request.Branch) ? "main" : request.Branch;
        var intent = (computeInputDigest is null && digestMetadata is null) ? null : ReadIntent(request.OperationId);
        IcebergTable prior;
        IcebergS3FileIO storage;
        try { (prior, storage) = await LoadForWriteAsync(token).ConfigureAwait(false); }
        catch (Exception error) when (intent is not null)
        {
            throw new IcebergCommitUnknownException(request.OperationId, error);
        }
        ValidateTable(prior, allowPartitioned: true);
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);
        if (request.Mode == IcebergWriteMode.OverwritePartitions && activeSpec.Fields.Count == 0)
            throw new NotSupportedException("Dynamic partition overwrite requires a partitioned Iceberg table.");
        if (intent is not null)
        {
            string inputSha256;
            using (IcebergWriteDiagnostics.Measure("retry-digest"))
                inputSha256 = digestMetadata is not null
                    ? digestMetadata(prior.Metadata, token)
                    : computeInputDigest!(prior.Metadata.CurrentSchema, activeSpec, token);
            token.ThrowIfCancellationRequested();
            return await ReplayAsync(request.OperationId, Fingerprint(inputSha256), token).ConfigureAwait(false) ??
                throw new IcebergCommitUnknownException(request.OperationId,
                    new InvalidDataException("The REST publication intent is no longer available."));
        }
        using var scratch = CreateWorkspace();
        IcebergStagedData staged;
        using (IcebergWriteDiagnostics.Measure("stage"))
            staged = stageMetadata is not null
                ? stageMetadata(prior.Metadata, scratch.Data, token)
                : stage!(prior.Metadata.CurrentSchema, activeSpec, scratch.Data, token);
        string fingerprint = Fingerprint(staged.InputSha256);
        var replay = await ReplayAsync(request.OperationId, fingerprint, token).ConfigureAwait(false);
        if (replay is not null) return replay;
        if ((request.ExpectedSchemaId is { } schema && schema != prior.Metadata.CurrentSchemaId) ||
            (request.ExpectedSpecId is { } spec && spec != prior.Metadata.DefaultSpecId))
            throw new IcebergConflictException("REST schema or partition spec no longer matches the expected base.");
        long? branchBase = branch == "main"
            ? prior.Metadata.CurrentSnapshotId
            : prior.Metadata.References.TryGetValue(branch, out var brRef)
                ? (brRef.Type == "branch" ? brRef.SnapshotId
                    : throw new IcebergConflictException($"Iceberg reference '{branch}' is a tag, not a branch."))
                : null;
        if ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) &&
            branchBase != request.ExpectedSnapshotId)
            throw new IcebergConflictException("REST snapshot no longer matches the expected base.");
        if (request.Mode == IcebergWriteMode.OverwritePartitions && staged.Files.Count == 0)
            return new IcebergWriteReceipt(grant.TableUuid, branchBase, request.OperationId, 0, false, Unchanged: true);
        return await PublishAsync(prior, storage, request.OperationId, request.Mode, staged.Files, fingerprint, scratch,
            null, token, branch: branch,
            allowOptimisticRetry: request.Mode == IcebergWriteMode.Append &&
                !request.RequireExpectedSnapshot && !request.ExpectedSnapshotId.HasValue).ConfigureAwait(false);

        string Fingerprint(string InputSha256) => ComputeWriteFingerprint(request, branch, InputSha256);
    }

    private string ComputeWriteFingerprint(IcebergWriteRequest request, string branch, string InputSha256)
    {
        if (InputSha256 is not { Length: 64 } || !InputSha256.All(char.IsAsciiHexDigit))
            throw new InvalidDataException("REST writer requires a SHA-256 input fingerprint.");
        // Keep names and composition identical to 0.66 intents, including implicit snapshot bases.
        string value = Digest(new { target, request.Mode, request.RequireExpectedSnapshot,
            request.ExpectedSnapshotId, request.InputSchemaJson, InputSha256 });
        if (request.ExpectedSchemaId.HasValue || request.ExpectedSpecId.HasValue)
            value = Digest(new { fingerprint = value, request.ExpectedSchemaId, request.ExpectedSpecId });
        if (branch != "main")
            value = Digest(new { fingerprint = value, branch });
        return value;
    }

    public void ValidateMergeRequest(IcebergMergeRequest request)
    {
        _ = IcebergLocalCatalog.NormalizeMerge(request);
        RequireTarget(request.Identifier, request.ExpectedTableUuid, request.OperationId);
    }

    public async Task<IcebergWriteReceipt> MergeAsync(IcebergMergeRequest request, string inputSha256,
        Func<IcebergTable, string, CancellationToken, IcebergMergeStagedData> stage, CancellationToken cancellationToken = default)
    {
        request = IcebergLocalCatalog.NormalizeMerge(request);
        RequireTarget(request.Identifier, request.ExpectedTableUuid, request.OperationId);
        var fingerprint = IcebergLocalCatalog.MergeFingerprint(request, inputSha256);
        var replay = await ReplayAsync(request.OperationId, fingerprint, cancellationToken).ConfigureAwait(false);
        if (replay is not null) return replay;
        var (prior, storage) = await LoadForWriteAsync(cancellationToken).ConfigureAwait(false);
        ValidateTable(prior);
        if (prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("REST merge base snapshot changed.");
        var (count, hasDeletes) = await IcebergLocalCatalog.ValidateMergeTableWithDeletesAsync(prior, request.Options!, cancellationToken).ConfigureAwait(false);
        using var scratch = CreateWorkspace();
        var staged = stage(prior, scratch.Data, cancellationToken);
        var counts = staged.Counts;
        long scannedTarget = checked(counts.Updated + counts.Unchanged + counts.Deleted);
        if ((hasDeletes ? scannedTarget > count : scannedTarget != count) ||
            staged.Files.Sum(f => f.RecordCount) != counts.OutputRows || counts.OutputRows > request.Options!.MaxRows)
            throw new InvalidDataException("REST merge output is inconsistent with the target.");
        return await PublishAsync(prior, storage, request.OperationId, IcebergWriteMode.Overwrite, staged.Files, fingerprint,
            scratch, counts, cancellationToken).ConfigureAwait(false);
    }

    private static void ValidateTable(IcebergTable table, bool sqlMerge = false, bool allowPartitioned = false)
    {
        var metadata = table.Metadata;
        var spec = metadata.PartitionSpecs.Single(spec => spec.SpecId == metadata.DefaultSpecId);
        if (metadata.FormatVersion is not (2 or 3) ||
            (!sqlMerge && !allowPartitioned && spec.Fields.Count != 0) ||
            metadata.Properties.Keys.Any(k => k.StartsWith("encryption.", StringComparison.Ordinal) ||
                k is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Remote writes require a v2/v3 table with standard storage.");
    }

    internal static (int MaxRetries, TimeSpan MinWait, TimeSpan MaxWait) ReadCommitRetryPolicy(IcebergTableMetadata metadata)
    {
        int retries = 4;
        if (metadata.Properties.TryGetValue("commit.retry.num-retries", out string? rText) &&
            int.TryParse(rText, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int parsedRetries))
            retries = Math.Clamp(parsedRetries, 0, 10);
        int minMs = 100;
        if (metadata.Properties.TryGetValue("commit.retry.min-wait-ms", out string? minText) &&
            int.TryParse(minText, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int parsedMin))
            minMs = Math.Clamp(parsedMin, 0, 60_000);
        int maxMs = 10_000;
        if (metadata.Properties.TryGetValue("commit.retry.max-wait-ms", out string? maxText) &&
            int.TryParse(maxText, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int parsedMax))
            maxMs = Math.Clamp(parsedMax, minMs, 60_000);
        return (retries, TimeSpan.FromMilliseconds(minMs), TimeSpan.FromMilliseconds(maxMs));
    }

    internal static async Task CleanupObjectsBestEffortAsync(IcebergS3FileIO storage, IEnumerable<string> locations)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        foreach (string loc in locations.Distinct(StringComparer.Ordinal))
        {
            if (IcebergRestCatalog.IsDedicatedS3TablesLocation(loc)) continue;
            try { await storage.DeleteObjectAsync(loc, cts.Token).ConfigureAwait(false); }
            catch { }
        }
    }

    private async Task<IcebergWriteReceipt> PublishAsync(IcebergTable prior, IcebergS3FileIO storage, Guid operation,
        IcebergWriteMode mode, IReadOnlyList<IcebergDataFile> staged, string fingerprint, Workspace scratch,
        IcebergMergeCounts? counts, CancellationToken token, RewritePublication? rewrite = null, string branch = "main",
        bool allowOptimisticRetry = false)
    {
        Guid attempt = Guid.NewGuid();
        string baseLoc = grant.Location.TrimEnd('/');
        string data = baseLoc + "/data/" + attempt.ToString("N") + "/";
        string metadata = baseLoc + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var dataUploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var added = new List<IcebergDataFile>();
        var spec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);
        foreach (var file in staged)
        {
            string path = ValidateStagedPath(file, local, scratch, spec);
            string remote = data + Path.GetFileName(path);
            dataUploads.Add(remote, path);
            added.Add(file with { FilePath = remote });
        }

        var (maxRetries, minWait, maxWait) = allowOptimisticRetry ? ReadCommitRetryPolicy(prior.Metadata) : (0, TimeSpan.Zero, TimeSpan.Zero);
        var dataInventory = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(dataUploads.Count);
        foreach (var (destination, path) in dataUploads)
        {
            await using var source = File.OpenRead(path);
            byte[] sha = await SHA256.HashDataAsync(source, token).ConfigureAwait(false);
            dataInventory.Add((new(destination, source.Length, Convert.ToHexStringLower(sha)), path, sha));
        }

        IcebergRestJournal.Intent? currentIntent = null;
        int initialSchemaId = prior.Metadata.CurrentSchemaId;
        int initialSpecId = prior.Metadata.DefaultSpecId;
        List<string> lastMetadataDestinations = [];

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
                string metaStageDir = commitAttempt == 0 ? scratch.Root : Directory.CreateDirectory(Path.Combine(scratch.Root, "rebase-" + commitAttempt)).FullName;
                var metaLocal = commitAttempt == 0 ? local : new IcebergLocalFileIO(metaStageDir);
                var artifacts = new List<string>();
                var commit = new IcebergSnapshotCommit(metaLocal, prior, prior.Metadata, metaStageDir, artifacts,
                    remoteMetadataRoot: metadata, fingerprint: fingerprint, targetBranch: branch);
                var (location, snapshot) = await commit.StageAsync(mode, operation, added, token,
                    rewrite?.ExpectedSourceRows, rewrite?.ReplacedFilePaths).ConfigureAwait(false);
                string json = metaLocal.Resolve(location);
                var metaUploads = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var path in artifacts)
                    if (path != json) metaUploads.Add(metadata + "/" + Path.GetFileName(path), path);

                long retainedBytes = rewrite is null
                    ? dataUploads.Values.Concat(metaUploads.Values).Sum(path => new FileInfo(path).Length)
                    : Directory.EnumerateFiles(scratch.Root, "*", SearchOption.AllDirectories).Sum(path => new FileInfo(path).Length);
                if (retainedBytes > Math.Min(stageLimit, rewrite?.MaxStageBytes ?? stageLimit))
                    throw new InvalidDataException("Remote publication exceeds the staging quota.");

                using var doc = JsonDocument.Parse(await File.ReadAllBytesAsync(json, token).ConfigureAwait(false));
                update = doc.RootElement.GetProperty("snapshots").EnumerateArray().Last().Clone();
                receipt = new IcebergWriteReceipt(grant.TableUuid, snapshot, operation, rewrite?.Rows ?? added.Sum(f => f.RecordCount), false,
                    Unchanged: rewrite?.Unchanged ?? false,
                    Kind: counts is null ? "data" : "merge", Inserted: counts?.Inserted ?? 0, Updated: counts?.Updated ?? 0,
                    Deleted: counts?.Deleted ?? 0, UnchangedRows: counts?.Unchanged ?? 0);
                if (rewrite is { HasMergeCounts: true })
                    receipt = receipt with { Inserted = rewrite.Inserted, Updated = rewrite.Updated, Deleted = rewrite.Deleted };

                var metaInventory = new List<(IcebergRestJournal.PlannedObject Item, string SourcePath, byte[] Sha256)>(metaUploads.Count);
                foreach (var (destination, path) in metaUploads)
                {
                    await using var source = File.OpenRead(path);
                    byte[] sha = await SHA256.HashDataAsync(source, token).ConfigureAwait(false);
                    metaInventory.Add((new(destination, source.Length, Convert.ToHexStringLower(sha)), path, sha));
                }
                var fullInventory = dataInventory.Select(x => x.Item).Concat(metaInventory.Select(x => x.Item)).ToList();
                string manifestList = update.GetProperty("manifest-list").GetString()!;
                var uploadPlan = new IcebergRestJournal.UploadPlan(operation, attemptId, target, grant.TableUuid,
                    grant.Location, fingerprint, fullInventory);

                if (commitAttempt == 0)
                {
                    string planDigest = journal.RecordUploadPlan(uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, manifestList, receipt,
                        rewrite?.Binding, attemptId, planDigest);
                    try
                    {
                        var toUpload = dataInventory.Concat(metaInventory)
                            .Select(x => (x.Item.Location, x.SourcePath, x.Sha256)).ToArray();
                        await storage.UploadPlannedAsync(toUpload, token).ConfigureAwait(false);
                        token.ThrowIfCancellationRequested();
                        journal.Claim(intent);
                    }
                    catch { journal.AbandonUploadPlan(intent); throw; }
                }
                else
                {
                    // Record rebased upload plan before uploading rebased manifest/manifest-list objects.
                    string planDigest = journal.RecordRebaseUploadPlan(currentIntent!, uploadPlan);
                    intent = new IcebergRestJournal.Intent(target, fingerprint, manifestList, receipt,
                        rewrite?.Binding, attemptId, planDigest);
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
                try { journal.Reject(operation); } catch { }
                var toClean = metaDestinations is not null
                    ? dataUploads.Keys.Concat(metaDestinations)
                    : dataUploads.Keys;
                await CleanupObjectsBestEffortAsync(storage, toClean).ConfigureAwait(false);
                throw;
            }
            currentIntent = intent;
            lastMetadataDestinations = metaDestinations;

            try
            {
                await catalog.CommitAsync(grant.Identifier, prior.Metadata, update, token, branch).ConfigureAwait(false);
                _ = await ReconcileAsync(operation, token).ConfigureAwait(false);
                journal.CompleteUploadPlan(intent);
                return receipt;
            }
            catch (IcebergConflictException) when (allowOptimisticRetry && commitAttempt < maxRetries)
            {
                // Clean up only the rejected attempt's stale manifest/manifest-list files; keep uploaded Parquet data files.
                await CleanupObjectsBestEffortAsync(storage, lastMetadataDestinations).ConfigureAwait(false);
                bool retryReady;
                try
                {
                    var delay = IcebergHttpHelper.ComputeRetryDelay(commitAttempt, minWait, maxWait);
                    if (delay > TimeSpan.Zero) await Task.Delay(delay, token).ConfigureAwait(false);
                    (prior, storage) = await LoadForWriteAsync(token).ConfigureAwait(false);
                    ValidateTable(prior, allowPartitioned: true);
                    retryReady = prior.Metadata.CurrentSchemaId == initialSchemaId &&
                        prior.Metadata.DefaultSpecId == initialSpecId;
                }
                catch
                {
                    try { journal.Reject(operation); } catch { }
                    await CleanupObjectsBestEffortAsync(storage, dataUploads.Keys).ConfigureAwait(false);
                    throw;
                }
                if (!retryReady)
                {
                    journal.Reject(operation);
                    await CleanupObjectsBestEffortAsync(storage, dataUploads.Keys).ConfigureAwait(false);
                    throw;
                }
            }
            catch (IcebergConflictException)
            {
                journal.Reject(operation);
                await CleanupObjectsBestEffortAsync(storage, dataUploads.Keys.Concat(lastMetadataDestinations)).ConfigureAwait(false);
                throw;
            }
            catch (IcebergCommitUnknownException) { throw; }
            catch (Exception error) { throw new IcebergCommitUnknownException(operation, error); }
        }
    }

    private static string ValidateStagedPath(IcebergDataFile file, IcebergLocalFileIO local, Workspace scratch,
        IcebergPartitionSpec? spec = null)
    {
        string path = local.Resolve(file.FilePath);
        if (Path.GetDirectoryName(path) != scratch.Data || file.Content != IcebergFileContent.Data ||
            file.Partition.Count != (spec?.Fields.Count ?? 0) ||
            spec?.Fields.Any(f => !file.Partition.ContainsKey(f.FieldId)) == true ||
            file.RecordCount <= 0 || file.FileFormat != "PARQUET" ||
            file.FileSizeInBytes <= 0 || new FileInfo(path).Length != file.FileSizeInBytes)
            throw new InvalidDataException("Invalid remote staged file.");
        return path;
    }

    private Workspace CreateWorkspace() =>
        new((context.Settings.Storage as IcebergRemoteS3Storage)?.ScratchDirectory);

    private sealed class Workspace(string? baseDirectory = null) : IDisposable
    {
        private readonly DirectoryInfo root = IcebergScratchDirectory.CreateSubdirectory(baseDirectory, "iceberg-publication-");
        public string Root => root.FullName;
        public string Data => root.CreateSubdirectory("data").FullName;
        public void Dispose()
        {
            try { root.Delete(recursive: true); }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException) { }
        }
    }
}
