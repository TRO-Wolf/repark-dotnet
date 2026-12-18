using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    public Task<IcebergWriteReceipt> CreateBranchAsync(IReadOnlyList<string> identifier, Guid operationId,
        string branchName, long snapshotId, string? expectedTableUuid = null, IcebergRefOptions? options = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "create-branch", branchName, snapshotId, options },
            m => IcebergRefOperations.CreateBranch(m, branchName, snapshotId, options), cancellationToken);

    public Task<IcebergWriteReceipt> ReplaceBranchAsync(IReadOnlyList<string> identifier, Guid operationId,
        string branchName, long snapshotId, string? expectedTableUuid = null, IcebergRefOptions? options = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "replace-branch", branchName, snapshotId, options },
            m => IcebergRefOperations.ReplaceBranch(m, branchName, snapshotId, options), cancellationToken);

    public Task<IcebergWriteReceipt> DropBranchAsync(IReadOnlyList<string> identifier, Guid operationId,
        string branchName, bool ifExists = false, string? expectedTableUuid = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "drop-branch", branchName, ifExists },
            m => IcebergRefOperations.DropBranch(m, branchName, ifExists), cancellationToken);

    public Task<IcebergWriteReceipt> CreateTagAsync(IReadOnlyList<string> identifier, Guid operationId,
        string tagName, long snapshotId, string? expectedTableUuid = null, long? maxRefAgeMs = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "create-tag", tagName, snapshotId, maxRefAgeMs },
            m => IcebergRefOperations.CreateTag(m, tagName, snapshotId, maxRefAgeMs), cancellationToken);

    public Task<IcebergWriteReceipt> ReplaceTagAsync(IReadOnlyList<string> identifier, Guid operationId,
        string tagName, long snapshotId, string? expectedTableUuid = null, long? maxRefAgeMs = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "replace-tag", tagName, snapshotId, maxRefAgeMs },
            m => IcebergRefOperations.ReplaceTag(m, tagName, snapshotId, maxRefAgeMs), cancellationToken);

    public Task<IcebergWriteReceipt> DropTagAsync(IReadOnlyList<string> identifier, Guid operationId,
        string tagName, bool ifExists = false, string? expectedTableUuid = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "drop-tag", tagName, ifExists },
            m => IcebergRefOperations.DropTag(m, tagName, ifExists), cancellationToken);

    public Task<IcebergWriteReceipt> FastForwardBranchAsync(IReadOnlyList<string> identifier, Guid operationId,
        string fromBranch, string toBranch, string? expectedTableUuid = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "fast-forward", fromBranch, toBranch },
            m => IcebergRefOperations.FastForward(m, fromBranch, toBranch), cancellationToken);

    public Task<IcebergWriteReceipt> RollbackToSnapshotAsync(IReadOnlyList<string> identifier, Guid operationId,
        long targetSnapshotId, string branchName = "main", bool requireAncestor = true, string? expectedTableUuid = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "rollback-snapshot", targetSnapshotId, branchName, requireAncestor },
            m => IcebergRefOperations.RollbackToSnapshot(m, targetSnapshotId, branchName, requireAncestor), cancellationToken);

    public Task<IcebergWriteReceipt> RollbackToTimestampAsync(IReadOnlyList<string> identifier, Guid operationId,
        long timestampMs, string branchName = "main", string? expectedTableUuid = null,
        CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "rollback-timestamp", timestampMs, branchName },
            m => IcebergRefOperations.RollbackToTimestamp(m, timestampMs, branchName), cancellationToken);

    public Task<IcebergWriteReceipt> CherryPickAsync(IReadOnlyList<string> identifier, Guid operationId,
        long snapshotId, string? expectedTableUuid = null, CancellationToken cancellationToken = default) =>
        PublishRefAsync(identifier, operationId, expectedTableUuid,
            new { op = "cherry-pick", snapshotId },
            m => IcebergRefOperations.CherryPick(m, snapshotId), cancellationToken);

    private async Task<IcebergWriteReceipt> PublishRefAsync(IReadOnlyList<string> identifier, Guid operationId,
        string? expectedTableUuid, object payload, Func<IcebergTableMetadata, IcebergTableMetadata> transform,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.", nameof(operationId));
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        var (ns, name) = WritableName(parts);
        string? normalizedUuid = expectedTableUuid is null ? null : Guid.Parse(expectedTableUuid).ToString("D");
        string fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            ns, name, mode = "ref-v1", tableUuid = normalizedUuid, payload
        })));
        using (var db = Open())
            if (Receipt(db, null, ns, name, operationId, fingerprint, "ref") is { } replay) return replay;

        var prior = await LoadTableAsync(parts, cancellationToken).ConfigureAwait(false);
        if (normalizedUuid is not null && !string.Equals(prior.Metadata.TableUuid, normalizedUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("The Iceberg table identity differs from the expected base.");

        var evolved = transform(prior.Metadata);
        return await PublishEvolutionAsync(ns, name, operationId, fingerprint, prior, evolved, "ref",
            cancellationToken).ConfigureAwait(false);
    }
}
