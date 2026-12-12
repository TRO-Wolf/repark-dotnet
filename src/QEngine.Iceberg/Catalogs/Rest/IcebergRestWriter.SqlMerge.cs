using System.Text.Json;

namespace QEngine.Iceberg;

public sealed partial class IcebergRestWriter
{
    /// <summary>
    /// A bounded full-target SQL rewrite. Every attempt, including a no-op, publishes one snapshot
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
            request.ExpectedSnapshotId is not > 0 || intent.ValueKind != JsonValueKind.Object ||
            !intent.TryGetProperty("clause", out var clause) || clause.ValueKind != JsonValueKind.Object ||
            !intent.TryGetProperty("pins", out var pins) || pins.ValueKind != JsonValueKind.Array)
            throw new ArgumentException("REST SQL MERGE requires an exact table, snapshot, schema, spec and bound SQL intent.");
        intent = intent.Clone();
        var existing = ReadIntent(request.OperationId);
        if (existing is not null && existing.SqlMerge is null)
            throw new IcebergConflictException("Operation belongs to another REST publication kind.");
        IcebergTable prior;
        try { prior = await LoadAsync(cancellationToken).ConfigureAwait(false); }
        catch (Exception error) when (existing is not null)
        { throw new IcebergCommitUnknownException(request.OperationId, error); }
        ValidateTable(prior);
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
        long targetRows = await IcebergLocalCatalog.ValidateMergeTable(prior, limits, cancellationToken).ConfigureAwait(false);
        var reader = new IcebergManifestReader();
        string manifestList = prior.Metadata.SelectSnapshot()!.ManifestList;
        RequireOwned(manifestList, "metadata");
        await using (var list = await prior.Files.OpenReadAsync(manifestList, cancellationToken)
            .ConfigureAwait(false))
            await foreach (var manifest in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
            {
                RequireOwned(manifest.ManifestPath, "metadata");
                if (manifest.Content != IcebergManifestContent.Data)
                    throw new NotSupportedException("REST SQL MERGE requires a target without delete manifests.");
            }
        await foreach (var task in new IcebergScanPlanner(new(MaxIndexBytes: Math.Min(16L << 20, limits.MaxMemoryBytes)))
            .PlanAsync(prior, cancellationToken: cancellationToken).ConfigureAwait(false))
            RequireOwned(task.Data.DataFile.FilePath, "data");
        using var scratch = new Workspace();
        IcebergRewriteData rewritten;
        using (IcebergWriteDiagnostics.Measure("stage")) rewritten = stage(prior, scratch.Data, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var files = rewritten.Staged.Files;
        if (files.Count > 10_000 || rewritten.ReplacedFilePaths is not null)
            throw new InvalidDataException("REST SQL MERGE requires a bounded full-target rewrite.");
        var local = new IcebergLocalFileIO(scratch.Root);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        long stagedBytes = 0;
        foreach (var file in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!seen.Add(ValidateStagedPath(file, local, scratch)) ||
                file.FileSizeInBytes > Math.Min(limits.MaxStageBytes, stageLimit) - stagedBytes)
                throw new InvalidDataException("REST SQL MERGE output exceeds its staging limit or contains duplicate files.");
            stagedBytes += file.FileSizeInBytes;
        }
        long outputRows = files.Sum(file => file.RecordCount);
        if (rewritten.SourceRows(outputRows, IcebergRewriteKind.SqlMerge) != targetRows || outputRows > limits.MaxRows)
            throw new InvalidDataException("REST SQL MERGE output does not cover the pinned target exactly.");
        string fingerprint = Fingerprint(rewritten.Staged.InputSha256, binding);
        bool unchanged = rewritten.MatchedRows == 0 && rewritten.IncomingRows == 0;
        var publication = new SqlMergePublication(binding, checked(rewritten.MatchedRows + rewritten.IncomingRows),
            rewritten.IncomingRows, rewritten.UpdatedRows, rewritten.MatchedRows - rewritten.UpdatedRows, unchanged);
        // A no-op records durable proof while retaining every existing data file and its sequence IDs.
        return await PublishAsync(prior, request.OperationId, unchanged ? IcebergWriteMode.Append : IcebergWriteMode.Overwrite,
            unchanged ? [] : files, fingerprint, scratch, null, cancellationToken, publication,
            unchanged ? null : targetRows, limits.MaxStageBytes).ConfigureAwait(false);

        string Fingerprint(string inputSha256, IcebergRestJournal.SqlMergeContext bound)
        {
            if (inputSha256 is not { Length: 64 } || !inputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("REST SQL MERGE requires a SHA-256 source fingerprint.");
            return Digest(new { operation = "rest-sql-merge-v1", target, request.Mode, request.InputSchemaJson,
                request.ExpectedTableUuid, request.RequireExpectedSnapshot, binding = bound, intent, inputSha256 });
        }

        void RequireOwned(string location, string directory)
        {
            if (!location.StartsWith(grant.Location + "/" + directory + "/", StringComparison.Ordinal))
                throw new NotSupportedException("REST SQL MERGE requires target-owned metadata and data files.");
        }
    }

    private sealed record SqlMergePublication(IcebergRestJournal.SqlMergeContext Binding, long Rows,
        long Inserted, long Updated, long Deleted, bool Unchanged);
}
