using System.Text.Json;

namespace RePark.Iceberg;

public sealed partial class IcebergRestWriter
{
    /// <summary>
    /// A bounded copy-on-write SQL rewrite. Every attempt, including a no-op, publishes one snapshot
    /// carrying durable operation proof. Journaled attempts are reconciled and never submitted again.
    /// </summary>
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
        RequireTarget(request.Identifier, request.ExpectedTableUuid, request.OperationId);
        limits.Validate();
        if (request.Mode != IcebergWriteMode.Overwrite || request.Epoch is not null || request.InitialPartition is not null ||
            !request.RequireExpectedSnapshot || request.ExpectedSchemaId is not >= 0 || request.ExpectedSpecId is not >= 0 ||
            (request.ExpectedSnapshotId is { } expectedSnap && expectedSnap <= 0) || intent.ValueKind != JsonValueKind.Object ||
            !intent.TryGetProperty("clause", out var clause) || clause.ValueKind != JsonValueKind.Object ||
            !intent.TryGetProperty("pins", out var pins) || pins.ValueKind != JsonValueKind.Array)
            throw new ArgumentException("REST SQL MERGE requires an exact table, snapshot, schema, spec and bound SQL intent.");
        intent = intent.Clone();
        var existing = ReadIntent(request.OperationId);
        if (existing is not null && existing.SqlMerge is null)
            throw new IcebergConflictException("Operation belongs to another REST publication kind.");
        IcebergTable prior;
        IcebergS3FileIO storage;
        try { (prior, storage) = await LoadForWriteAsync(cancellationToken).ConfigureAwait(false); }
        catch (Exception error) when (existing is not null)
        { throw new IcebergCommitUnknownException(request.OperationId, error); }
        ValidateTable(prior, sqlMerge: true);
        var binding = new IcebergRestJournal.SqlMergeContext(request.ExpectedSnapshotId,
            request.ExpectedSchemaId.Value, request.ExpectedSpecId.Value, rebindTargetSnapshot);
        if (existing is not null)
        {
            var original = existing.SqlMerge!;
            if (original.RebindTargetSnapshot != rebindTargetSnapshot || original.SchemaId != binding.SchemaId ||
                original.SpecId != binding.SpecId || prior.Metadata.CurrentSchemaId != original.SchemaId ||
                prior.Metadata.DefaultSpecId != original.SpecId ||
                (rebindTargetSnapshot && prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId))
                throw new IcebergConflictException("REST SQL MERGE replay binding changed.");
            string input;
            using (IcebergWriteDiagnostics.Measure("retry-digest")) input = computeSourceDigest(cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            return await ReplayAsync(request.OperationId, Fingerprint(input,
                rebindTargetSnapshot ? original : binding), cancellationToken).ConfigureAwait(false) ??
                throw new IcebergCommitUnknownException(request.OperationId, new InvalidDataException("Missing REST SQL MERGE intent."));
        }
        if (prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId ||
            prior.Metadata.CurrentSchemaId != request.ExpectedSchemaId || prior.Metadata.DefaultSpecId != request.ExpectedSpecId)
            throw new IcebergConflictException("REST SQL MERGE target no longer matches the expected base.");
        var (targetRows, live, hasDeletes) = await ReadMergeInventoryAsync(prior, limits, cancellationToken).ConfigureAwait(false);
        using var scratch = CreateWorkspace();
        IcebergRewriteData rewritten;
        using (IcebergWriteDiagnostics.Measure("stage")) rewritten = stage(prior, scratch.Data, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var activeSpec = prior.Metadata.PartitionSpecs.Single(s => s.SpecId == prior.Metadata.DefaultSpecId);
        var publication = ValidateSqlMergeOutput(rewritten, binding, activeSpec,
            scratch, limits, targetRows, live, hasDeletes, cancellationToken);
        string fingerprint = Fingerprint(rewritten.Staged.InputSha256, binding);
        // A no-op records durable proof while retaining every existing data file and its sequence IDs.
        return await PublishAsync(prior, storage, request.OperationId,
            publication.Unchanged ? IcebergWriteMode.Append : IcebergWriteMode.Overwrite,
            publication.Unchanged ? [] : rewritten.Staged.Files, fingerprint, scratch, null, cancellationToken, publication)
            .ConfigureAwait(false);

        string Fingerprint(string inputSha256, IcebergRestJournal.SqlMergeContext bound)
        {
            if (inputSha256 is not { Length: 64 } || !inputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("REST SQL MERGE requires a SHA-256 source fingerprint.");
            return Digest(new { operation = "rest-sql-merge-v1", target, request.Mode, request.InputSchemaJson,
                request.ExpectedTableUuid, request.RequireExpectedSnapshot, binding = bound, intent, inputSha256 });
        }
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
        await using (var list = await prior.Files.OpenReadAsync(manifestList, cancellationToken)
            .ConfigureAwait(false))
            await foreach (var manifest in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
            {
                RequireOwned(manifest.ManifestPath, "metadata");
                if (manifest.Content == IcebergManifestContent.Deletes)
                    hasDeletes = true;
            }
        // Keep the exact manifest spelling for membership. The planner bounds the live path index
        // and rejects duplicates. Resolve even pruned paths against the authorized storage grant.
        var physical = new IcebergOverwriteInventory(IcebergLocationAccess.Require(prior.Files));
        var live = new Dictionary<string, long>(StringComparer.Ordinal);
        long targetRows = await IcebergLocalCatalog.ValidateMergeFilesAsync(prior, limits, cancellationToken, file =>
        {
            RequireTableOwned(file.FilePath);
            physical.Add(file);
            live.Add(file.FilePath, file.RecordCount);
        }, allowDeletes: true, allowSorted: true, enforceRowAndByteLimits: false).ConfigureAwait(false);
        return (targetRows, live, hasDeletes);

        void RequireOwned(string location, string directory)
        {
            if (!location.StartsWith(grant.Location.TrimEnd('/') + "/" + directory + "/", StringComparison.Ordinal))
                throw new NotSupportedException("REST SQL MERGE requires target-owned metadata and data files.");
        }

        void RequireTableOwned(string location)
        {
            if (!location.StartsWith(grant.Location.TrimEnd('/') + "/", StringComparison.Ordinal))
                throw new NotSupportedException("REST SQL MERGE requires target-owned metadata and data files.");
        }
    }

    private RewritePublication ValidateSqlMergeOutput(IcebergRewriteData rewritten,
        IcebergRestJournal.SqlMergeContext binding, IcebergPartitionSpec spec, Workspace scratch,
        IcebergMergeOptions limits, long targetRows, Dictionary<string, long> live, bool hasDeletes, CancellationToken cancellationToken)
    {
        var files = rewritten.Staged.Files;
        if (files.Count > 10_000)
            throw new InvalidDataException("REST SQL MERGE exceeds its output file limit.");
        var local = new IcebergLocalFileIO(scratch.Root);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        long stagedBytes = 0;
        foreach (var file in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!seen.Add(ValidateStagedPath(file, local, scratch, spec)) ||
                file.FileSizeInBytes > Math.Min(limits.MaxStageBytes, stageLimit) - stagedBytes)
                throw new InvalidDataException("REST SQL MERGE output exceeds its staging limit or contains duplicate files.");
            stagedBytes += file.FileSizeInBytes;
        }
        // Freeze the selection before publication. A null selection is the original full-table
        // contract. An empty selection retains every file, including for an insert-only MERGE.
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
                    throw new InvalidDataException("REST SQL MERGE selected a duplicate or non-live file.");
                selected.Add(path);
                selectedRows = checked(selectedRows + rows);
            }
        }
        long outputRows = files.Sum(file => file.RecordCount);
        long retainedRows = targetRows - selectedRows;
        long sourceRows = rewritten.SourceRows(outputRows, IcebergRewriteKind.SqlMerge);
        bool rowsReconcile = hasDeletes
            ? sourceRows >= 0 && sourceRows <= selectedRows
            : sourceRows == selectedRows;
        if (!rowsReconcile || outputRows > limits.MaxRows - retainedRows)
            throw new InvalidDataException("REST SQL MERGE output does not reconcile with its pinned target or row limit.");
        bool unchanged = rewritten.MatchedRows == 0 && rewritten.IncomingRows == 0;
        long total = checked(rewritten.IncomingRows + rewritten.MatchedRows);
        return new(binding, total, unchanged, true, rewritten.IncomingRows, rewritten.UpdatedRows,
            rewritten.MatchedRows - rewritten.UpdatedRows, limits.MaxStageBytes,
            unchanged ? null : sourceRows, unchanged ? null : selected);
    }

    private sealed record RewritePublication(IcebergRestJournal.SqlMergeContext? Binding, long Rows, bool Unchanged,
        bool HasMergeCounts, long Inserted, long Updated, long Deleted, long MaxStageBytes,
        long? ExpectedSourceRows, IReadOnlyCollection<string>? ReplacedFilePaths);
}
