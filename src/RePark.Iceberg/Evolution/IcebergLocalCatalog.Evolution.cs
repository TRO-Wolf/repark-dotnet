using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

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

    public async Task<IcebergWriteReceipt> UpgradeFormatVersionAsync(IReadOnlyList<string> identifier,
        Guid operationId, int targetFormatVersion = 3, string? expectedTableUuid = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.", nameof(operationId));
        if (targetFormatVersion != 3)
            throw new NotSupportedException($"Only upgrades to Iceberg format version 3 are supported (got {targetFormatVersion}).");
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        var (ns, name) = WritableName(parts);
        string? normalizedUuid = expectedTableUuid is null ? null : Guid.Parse(expectedTableUuid).ToString("D");
        var fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            ns, name, mode = "format-v1", tableUuid = normalizedUuid, targetFormatVersion
        })));
        using (var db = Open())
            if (Receipt(db, null, ns, name, operationId, fingerprint, "format") is { } replay) return replay;

        var prior = await LoadTableAsync(parts, cancellationToken).ConfigureAwait(false);
        if (normalizedUuid is not null && !string.Equals(prior.Metadata.TableUuid, normalizedUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("The Iceberg table identity differs from the expected base.");
        var upgraded = IcebergFormatUpgrade.UpgradeToV3(prior.Metadata);
        return await PublishEvolutionAsync(ns, name, operationId, fingerprint, prior, upgraded, "format",
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<IcebergWriteReceipt> EvolveSortOrderAsync(IcebergSortOrderEvolutionRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.OperationId == Guid.Empty || !Guid.TryParse(request.ExpectedTableUuid, out var expectedUuid) ||
            request.ExpectedSchemaId < 0 || request.ExpectedSnapshotId < 0)
            throw new ArgumentException("Sort order evolution requires valid IDs.");
        cancellationToken.ThrowIfCancellationRequested();
        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        string fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            ns, name, mode = "sort-v1", tableUuid = expectedUuid.ToString("D"),
            request.ExpectedSnapshotId, request.ExpectedSchemaId, request.Fields
        })));
        using (var db = Open())
            if (Receipt(db, null, ns, name, request.OperationId, fingerprint, "sort") is { } replay) return replay;

        var prior = await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = prior.Metadata;
        if (Guid.Parse(metadata.TableUuid) != expectedUuid || metadata.CurrentSnapshotId != request.ExpectedSnapshotId ||
            metadata.CurrentSchemaId != request.ExpectedSchemaId)
            throw new IcebergConflictException("The Iceberg table identity, snapshot or schema differs from the expected base.");
        var evolved = IcebergSortOrderEvolution.Apply(metadata, request.Fields);
        return await PublishEvolutionAsync(ns, name, request.OperationId, fingerprint, prior, evolved, "sort",
            cancellationToken).ConfigureAwait(false);
    }

    public async Task<IcebergWriteReceipt> UpdatePropertiesAsync(IcebergPropertiesEvolutionRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.OperationId == Guid.Empty || !Guid.TryParse(request.ExpectedTableUuid, out var expectedUuid) ||
            request.ExpectedSnapshotId < 0)
            throw new ArgumentException("Property updates require an operation ID and valid table and snapshot IDs.");
        cancellationToken.ThrowIfCancellationRequested();
        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        var sortedUpdates = request.Updates?.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToArray();
        var sortedRemovals = request.Removals?.OrderBy(k => k, StringComparer.Ordinal).ToArray();
        string fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            ns, name, mode = "properties-v1", tableUuid = expectedUuid.ToString("D"),
            request.ExpectedSnapshotId, updates = sortedUpdates, removals = sortedRemovals
        })));
        using (var db = Open())
            if (Receipt(db, null, ns, name, request.OperationId, fingerprint, "properties") is { } replay) return replay;

        var prior = await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = prior.Metadata;
        if (Guid.Parse(metadata.TableUuid) != expectedUuid || metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("The Iceberg table identity or snapshot differs from the expected base.");
        var evolved = IcebergPropertiesEvolution.Apply(metadata, request.Updates, request.Removals);
        Files.ValidateTable(evolved);
        return await PublishEvolutionAsync(ns, name, request.OperationId, fingerprint, prior, evolved, "properties",
            cancellationToken).ConfigureAwait(false);
    }
}
