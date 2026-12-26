using System.Text.Json;
using System.Text.Json.Nodes;

namespace RePark.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    // Schema and partition changes publish one metadata file and keep the current snapshot.
    // Their receipts store the resulting schema or spec ID in Rows, including for a no-op.
    private async Task<IcebergWriteReceipt> PublishEvolutionAsync(string ns, string name, Guid operationId,
        string fingerprint, IcebergTable prior, IcebergTableMetadata evolved, string kind, CancellationToken token,
        IReadOnlyCollection<long>? expiredSnapshotIds = null)
    {
        var metadata = prior.Metadata;
        long resultId = kind switch
        {
            "schema" => evolved.CurrentSchemaId,
            "partition" => evolved.DefaultSpecId,
            "format" => evolved.FormatVersion,
            "ref" => evolved.CurrentSnapshotId ?? 0L,
            "sort" => evolved.DefaultSortOrderId,
            "properties" => 0L,
            _ => throw new ArgumentOutOfRangeException(nameof(kind))
        };
        if (ReferenceEquals(evolved, metadata))
            return Publish(new(ns, name, operationId, fingerprint, prior.MetadataLocation, prior.MetadataLocation,
                metadata.TableUuid, evolved.CurrentSnapshotId, resultId, kind, Unchanged: true), token);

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
        var attemptId = Guid.NewGuid();
        var path = Files.Resolve(Path.Combine(directory, $"{attemptId:N}.metadata.json"));
        var attempt = RegisterWriteAttempt(ns, name, prior, kind, operationId, attemptId, token);
        bool retain = false, created = false;
        try
        {
            Directory.CreateDirectory(directory);
            await using (var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None,
                64 * 1024, FileOptions.Asynchronous))
            {
                created = true;
                await stream.WriteAsync(bytes, token).ConfigureAwait(false);
                stream.Flush(flushToDisk: true);
            }
            IcebergDurability.SyncDirectories(directory, directory, Files.Warehouse);
            return Publish(new(ns, name, operationId, fingerprint, prior.MetadataLocation, new Uri(path).AbsoluteUri,
                metadata.TableUuid, evolved.CurrentSnapshotId, resultId, kind, ExpiredSnapshotIds: expiredSnapshotIds), token,
                committing: () => retain = true, writeAttempt: attempt);
        }
        finally
        {
            // Never touch an unowned path after CreateNew fails, or a file that may have become visible.
            if (created && !retain && Cleanup(() => File.Delete(Files.Resolve(path))))
                RetireCleanedAttempt(attempt);
        }
    }
}
