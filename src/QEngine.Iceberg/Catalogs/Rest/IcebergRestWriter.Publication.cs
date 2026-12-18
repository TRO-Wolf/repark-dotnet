using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed partial class IcebergRestWriter
{
    public Task<IcebergWriteReceipt> WriteAsync(IcebergWriteRequest request,
        Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage, CancellationToken token) =>
        WriteCoreAsync(request, stage, null, token);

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
        return WriteCoreAsync(request, stage, computeInputDigest, token);
    }

    private async Task<IcebergWriteReceipt> WriteCoreAsync(IcebergWriteRequest request,
        Func<IcebergSchema, string, CancellationToken, IcebergStagedData> stage,
        Func<IcebergSchema, CancellationToken, string>? computeInputDigest, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        token.ThrowIfCancellationRequested();
        RequireTarget(request.Identifier, request.ExpectedTableUuid, request.OperationId);
        if (request.Mode is not (IcebergWriteMode.Append or IcebergWriteMode.Overwrite) ||
            request.Epoch is not null || request.InitialPartition is not null)
            throw new NotSupportedException("REST publication requires conditional append or overwrite of an existing table.");
        var intent = computeInputDigest is null ? null : ReadIntent(request.OperationId);
        IcebergTable prior;
        try { prior = await LoadAsync(token).ConfigureAwait(false); }
        catch (Exception error) when (intent is not null)
        {
            throw new IcebergCommitUnknownException(request.OperationId, error);
        }
        ValidateTable(prior);
        if (intent is not null)
        {
            string inputSha256;
            using (IcebergWriteDiagnostics.Measure("retry-digest"))
                inputSha256 = computeInputDigest!(prior.Metadata.CurrentSchema, token);
            token.ThrowIfCancellationRequested();
            // A local intent is not a receipt. Re-read the journal with the exact legacy fingerprint
            // and freshly load the catalog after hashing, even if an earlier response was successful.
            return await ReplayAsync(request.OperationId, Fingerprint(inputSha256), token).ConfigureAwait(false) ??
                throw new IcebergCommitUnknownException(request.OperationId,
                    new InvalidDataException("The REST publication intent is no longer available."));
        }
        using var scratch = new Workspace();
        IcebergStagedData staged;
        using (IcebergWriteDiagnostics.Measure("stage"))
            staged = stage(prior.Metadata.CurrentSchema, scratch.Data, token);
        string fingerprint = Fingerprint(staged.InputSha256);
        var replay = await ReplayAsync(request.OperationId, fingerprint, token).ConfigureAwait(false);
        if (replay is not null) return replay;
        if ((request.ExpectedSchemaId is { } schema && schema != prior.Metadata.CurrentSchemaId) ||
            (request.ExpectedSpecId is { } spec && spec != prior.Metadata.DefaultSpecId))
            throw new IcebergConflictException("REST schema or partition spec no longer matches the expected base.");
        if ((request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue) &&
            prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("REST snapshot no longer matches the expected base.");
        return await PublishAsync(prior, request.OperationId, request.Mode, staged.Files, fingerprint, scratch, null, token)
            .ConfigureAwait(false);

        string Fingerprint(string InputSha256)
        {
            if (InputSha256 is not { Length: 64 } || !InputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("REST writer requires a SHA-256 input fingerprint.");
            // Keep names and composition identical to 0.66 intents, including implicit snapshot bases.
            string value = Digest(new { target, request.Mode, request.RequireExpectedSnapshot,
                request.ExpectedSnapshotId, request.InputSchemaJson, InputSha256 });
            if (request.ExpectedSchemaId.HasValue || request.ExpectedSpecId.HasValue)
                value = Digest(new { fingerprint = value, request.ExpectedSchemaId, request.ExpectedSpecId });
            return value;
        }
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
        var prior = await LoadAsync(cancellationToken).ConfigureAwait(false);
        ValidateTable(prior);
        if (prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("REST merge base snapshot changed.");
        var count = await IcebergLocalCatalog.ValidateMergeTable(prior, request.Options!, cancellationToken).ConfigureAwait(false);
        using var scratch = new Workspace();
        var staged = stage(prior, scratch.Data, cancellationToken);
        var counts = staged.Counts;
        if (checked(counts.Updated + counts.Unchanged + counts.Deleted) != count ||
            staged.Files.Sum(f => f.RecordCount) != counts.OutputRows || counts.OutputRows > request.Options!.MaxRows)
            throw new InvalidDataException("REST merge output is inconsistent with the target.");
        return await PublishAsync(prior, request.OperationId, IcebergWriteMode.Overwrite, staged.Files, fingerprint,
            scratch, counts, cancellationToken).ConfigureAwait(false);
    }

    private static void ValidateTable(IcebergTable table, bool sqlMerge = false)
    {
        var metadata = table.Metadata;
        var spec = metadata.PartitionSpecs.Single(spec => spec.SpecId == metadata.DefaultSpecId);
        if (sqlMerge && (metadata.PartitionSpecs.Count != 1 || spec.Fields.Any(field => field.Transform != "identity") ||
            metadata.CurrentSchema.Fields.Any(field => field.Type is not IcebergPrimitiveType)))
            throw new NotSupportedException("REST SQL MERGE requires primitive columns and one unpartitioned or identity spec.");
        if (metadata.FormatVersion is not (2 or 3) || metadata.DefaultSortOrderId != 0 ||
            (!sqlMerge && spec.Fields.Count != 0) ||
            metadata.Properties.Keys.Any(k => k.StartsWith("encryption.", StringComparison.Ordinal) ||
                k is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Remote writes require an unsorted v2/v3 table with standard storage. Only SQL MERGE supports identity partitions.");
    }

    private async Task<IcebergWriteReceipt> PublishAsync(IcebergTable prior, Guid operation, IcebergWriteMode mode,
        IReadOnlyList<IcebergDataFile> staged, string fingerprint, Workspace scratch, IcebergMergeCounts? counts,
        CancellationToken token, SqlMergePublication? sqlMerge = null)
    {
        Guid attempt = Guid.NewGuid();
        string data = grant.Location + "/data/" + attempt.ToString("N") + "/";
        string metadata = grant.Location + "/metadata";
        var local = new IcebergLocalFileIO(scratch.Root);
        var uploads = new Dictionary<string, string>(StringComparer.Ordinal);
        var added = new List<IcebergDataFile>();
        var spec = sqlMerge is null ? null : prior.Metadata.PartitionSpecs.Single();
        foreach (var file in staged)
        {
            string path = ValidateStagedPath(file, local, scratch, spec);
            string remote = data + Path.GetFileName(path);
            uploads.Add(remote, path);
            added.Add(file with { FilePath = remote });
        }
        var artifacts = new List<string>();
        var commit = new IcebergSnapshotCommit(local, prior, prior.Metadata, scratch.Root, artifacts,
            remoteMetadataRoot: metadata, fingerprint: fingerprint);
        var (location, snapshot) = await commit.StageAsync(mode, operation, added, token,
            sqlMerge?.ExpectedSourceRows, sqlMerge?.ReplacedFilePaths).ConfigureAwait(false);
        string json = local.Resolve(location);
        foreach (var path in artifacts)
            if (path != json) uploads.Add(metadata + "/" + Path.GetFileName(path), path);
        var retainedPaths = sqlMerge is null ? uploads.Values.AsEnumerable() : Directory.EnumerateFiles(scratch.Root, "*", SearchOption.AllDirectories);
        if (retainedPaths.Sum(path => new FileInfo(path).Length) > Math.Min(stageLimit, sqlMerge?.MaxStageBytes ?? stageLimit))
            throw new InvalidDataException("Remote publication exceeds the staging quota.");
        using var doc = JsonDocument.Parse(await File.ReadAllBytesAsync(json, token).ConfigureAwait(false));
        var update = doc.RootElement.GetProperty("snapshots").EnumerateArray().Last();
        var receipt = new IcebergWriteReceipt(grant.TableUuid, snapshot, operation, sqlMerge?.Rows ?? added.Sum(f => f.RecordCount), false,
            Unchanged: sqlMerge?.Unchanged ?? false,
            Kind: counts is null ? "data" : "merge", Inserted: counts?.Inserted ?? 0, Updated: counts?.Updated ?? 0,
            Deleted: counts?.Deleted ?? 0, UnchangedRows: counts?.Unchanged ?? 0);
        if (sqlMerge is not null) receipt = receipt with { Inserted = sqlMerge.Inserted, Updated = sqlMerge.Updated,
            Deleted = sqlMerge.Deleted };
        var inventory = new List<IcebergRestJournal.PlannedObject>();
        foreach (var (destination, path) in uploads)
        {
            await using var source = File.OpenRead(path);
            string digest = Convert.ToHexStringLower(await SHA256.HashDataAsync(source, token).ConfigureAwait(false));
            inventory.Add(new(destination, source.Length, digest));
        }
        string manifestList = update.GetProperty("manifest-list").GetString()!;
        string planDigest = journal.RecordUploadPlan(new(operation, attempt, target, grant.TableUuid,
            grant.Location, fingerprint, inventory));
        var intent = new IcebergRestJournal.Intent(target, fingerprint, manifestList, receipt,
            sqlMerge?.Binding, attempt, planDigest);
        try
        {
            foreach (var (destination, path) in uploads)
                await context.WriteStorage.PutNewAsync(destination, path, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            journal.Claim(intent);
        }
        catch { journal.AbandonUploadPlan(intent); throw; }
        try
        {
            await catalog.CommitAsync(grant.Identifier, prior.Metadata, update, token).ConfigureAwait(false);
            _ = await ReconcileAsync(operation, token).ConfigureAwait(false);
            journal.CompleteUploadPlan(intent);
            return receipt;
        }
        catch (IcebergConflictException) { journal.Reject(operation); throw; }
        catch (IcebergCommitUnknownException) { throw; }
        catch (Exception error) { throw new IcebergCommitUnknownException(operation, error); }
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

    private sealed class Workspace : IDisposable
    {
        private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("iceberg-publication-");
        public string Root => root.FullName;
        public string Data => root.CreateSubdirectory("data").FullName;
        public void Dispose()
        {
            try { root.Delete(recursive: true); }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException) { }
        }
    }
}
