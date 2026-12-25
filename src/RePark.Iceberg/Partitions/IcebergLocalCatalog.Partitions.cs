using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed record IcebergPartitionEvolutionRequest(IReadOnlyList<string> Identifier, Guid OperationId,
    string ExpectedTableUuid, long? ExpectedSnapshotId, int ExpectedSchemaId, int ExpectedSpecId,
    IReadOnlyList<IcebergPartitionChange> Changes);

public sealed partial class IcebergLocalCatalog
{
    /// <summary>Publish a partition-only metadata revision. The partition receipt's Rows member carries the resulting spec ID.</summary>
    public async Task<IcebergWriteReceipt> EvolvePartitionAsync(IcebergPartitionEvolutionRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.OperationId == Guid.Empty || !Guid.TryParse(request.ExpectedTableUuid, out var uuid) ||
            request.ExpectedSnapshotId < 0 || request.ExpectedSchemaId < 0 || request.ExpectedSpecId < 0)
            throw new ArgumentException("Partition evolution requires a valid operation ID and expected table, snapshot, schema and spec IDs.");
        cancellationToken.ThrowIfCancellationRequested();
        var changes = IcebergPartitionEvolution.Normalize(request.Changes);
        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        var fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        { ns, name, mode = "partition-v1", uuid = uuid.ToString("D"), request.ExpectedSnapshotId, request.ExpectedSchemaId, request.ExpectedSpecId, changes })));
        using (var db = Open())
            if (Receipt(db, null, ns, name, request.OperationId, fingerprint, "partition") is { } replay) return replay;
        var prior = await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = prior.Metadata;
        if (Guid.Parse(metadata.TableUuid) != uuid || metadata.CurrentSnapshotId != request.ExpectedSnapshotId ||
            metadata.CurrentSchemaId != request.ExpectedSchemaId || metadata.DefaultSpecId != request.ExpectedSpecId)
            throw new IcebergConflictException("The partition evolution table, snapshot, schema or spec differs from the expected base.");
        var evolved = IcebergPartitionEvolution.Apply(metadata, changes);
        return await PublishEvolutionAsync(ns, name, request.OperationId, fingerprint, prior, evolved, "partition",
            cancellationToken).ConfigureAwait(false);
    }
}
