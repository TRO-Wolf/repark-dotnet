using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed record IcebergSchemaEvolutionRequest(IReadOnlyList<string> Identifier, Guid OperationId,
    string ExpectedTableUuid, long? ExpectedSnapshotId, int ExpectedSchemaId, IReadOnlyList<IcebergSchemaChange> Changes);

public sealed partial class IcebergLocalCatalog
{
    /// <summary>
    /// Publish a schema-only metadata revision using an exact expected UUID, snapshot, schema and
    /// metadata head. The receipt's Rows member carries the resulting schema ID for kind "schema".
    /// </summary>
    public async Task<IcebergWriteReceipt> EvolveSchemaAsync(IcebergSchemaEvolutionRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.OperationId == Guid.Empty || !Guid.TryParse(request.ExpectedTableUuid, out var expectedUuid) ||
            request.ExpectedSchemaId < 0 || request.ExpectedSnapshotId < 0)
            throw new ArgumentException("Schema evolution requires an operation ID and valid expected table, snapshot and schema IDs.");
        cancellationToken.ThrowIfCancellationRequested();
        var changes = IcebergSchemaEvolution.Normalize(request.Changes);
        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        var fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            ns, name, mode = "schema-v1", tableUuid = expectedUuid.ToString("D"), request.ExpectedSnapshotId,
            request.ExpectedSchemaId, changes
        })));
        using (var db = Open())
            if (Receipt(db, null, ns, name, request.OperationId, fingerprint, "schema") is { } replay) return replay;

        var prior = await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = prior.Metadata;
        if (Guid.Parse(metadata.TableUuid) != expectedUuid || metadata.CurrentSnapshotId != request.ExpectedSnapshotId ||
            metadata.CurrentSchemaId != request.ExpectedSchemaId)
            throw new IcebergConflictException("The Iceberg table identity, snapshot or schema differs from the expected base.");
        // Finish all semantic validation before reserving an operation proof or creating a metadata file.
        var evolved = IcebergSchemaEvolution.Apply(metadata, changes);
        return await PublishEvolutionAsync(ns, name, request.OperationId, fingerprint, prior, evolved, "schema",
            cancellationToken).ConfigureAwait(false);
    }

    public IcebergWriteReceipt? ReconcileSchema(IReadOnlyList<string> identifier, Guid operationId)
    {
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.", nameof(operationId));
        var (ns, name) = WritableName(identifier);
        using var db = Open();
        return Receipt(db, null, ns, name, operationId, null, "schema");
    }
}
