using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;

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
        if (ReferenceEquals(evolved, metadata))
            return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, prior.MetadataLocation,
                metadata.TableUuid, metadata.CurrentSnapshotId, metadata.DefaultSpecId, "partition", Unchanged: true), cancellationToken);
        var root = JsonNode.Parse(evolved.RawJson.GetRawText())!.AsObject();
        root["last-updated-ms"] = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        (root["metadata-log"] ??= new JsonArray()).AsArray().Add(new JsonObject
        { ["timestamp-ms"] = metadata.LastUpdatedMs, ["metadata-file"] = prior.MetadataLocation });
        var bytes = JsonSerializer.SerializeToUtf8Bytes(root);
        _ = IcebergTableMetadata.Parse(bytes);
        var tableRoot = Files.Resolve(metadata.Location);
        if (tableRoot == Files.Warehouse) throw new UnauthorizedAccessException("A writable table needs a dedicated directory.");
        var directory = Files.Resolve(Path.Combine(tableRoot, "metadata"));
        var path = Files.Resolve(Path.Combine(directory, $"{Guid.NewGuid():N}.metadata.json"));
        var retain = false;
        var created = false;
        try
        {
            Directory.CreateDirectory(directory);
            await using (var output = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous))
            {
                created = true;
                await output.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
                output.Flush(flushToDisk: true);
            }
            IcebergDurability.SyncDirectories(directory, directory, Files.Warehouse);
            return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, new Uri(path).AbsoluteUri,
                metadata.TableUuid, metadata.CurrentSnapshotId, evolved.DefaultSpecId, "partition"), cancellationToken, committing: () => retain = true);
        }
        finally
        {
            if (created && !retain)
                try { File.Delete(Files.Resolve(path)); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }
    }
}
