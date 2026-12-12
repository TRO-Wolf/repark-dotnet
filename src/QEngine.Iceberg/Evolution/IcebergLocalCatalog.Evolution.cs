using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;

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
        if (ReferenceEquals(evolved, metadata))
            return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, prior.MetadataLocation,
                metadata.TableUuid, metadata.CurrentSnapshotId, metadata.CurrentSchemaId, "schema", Unchanged: true), cancellationToken);

        var root = JsonNode.Parse(evolved.RawJson.GetRawText())!.AsObject();
        root["last-updated-ms"] = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        (root["metadata-log"] ??= new JsonArray()).AsArray().Add(new JsonObject
        {
            ["timestamp-ms"] = metadata.LastUpdatedMs, ["metadata-file"] = prior.MetadataLocation
        });
        var bytes = JsonSerializer.SerializeToUtf8Bytes(root);
        _ = IcebergTableMetadata.Parse(bytes);
        var tableRoot = Files.Resolve(metadata.Location);
        if (tableRoot == Files.Warehouse) throw new UnauthorizedAccessException("A writable table needs a dedicated directory.");
        var directory = Files.Resolve(Path.Combine(tableRoot, "metadata"));
        var path = Files.Resolve(Path.Combine(directory, $"{Guid.NewGuid():N}.metadata.json"));
        var location = new Uri(path).AbsoluteUri;
        var retain = false;
        var created = false;
        try
        {
            Directory.CreateDirectory(directory);
            await using (var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None,
                64 * 1024, FileOptions.Asynchronous))
            {
                created = true;
                await stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
                stream.Flush(flushToDisk: true);
            }
            IcebergDurability.SyncDirectories(directory, directory, Files.Warehouse);
            return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, location,
                metadata.TableUuid, metadata.CurrentSnapshotId, evolved.CurrentSchemaId, "schema"), cancellationToken,
                committing: () => retain = true);
        }
        finally
        {
            // Once COMMIT starts, only authoritative receipt reconciliation can establish the outcome.
            if (created && !retain)
                try { File.Delete(Files.Resolve(path)); }
                catch (IOException) { }
                catch (UnauthorizedAccessException) { }
        }
    }

    public IcebergWriteReceipt? ReconcileSchema(IReadOnlyList<string> identifier, Guid operationId)
    {
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.", nameof(operationId));
        var (ns, name) = WritableName(identifier);
        using var db = Open();
        return Receipt(db, null, ns, name, operationId, null, "schema");
    }
}
