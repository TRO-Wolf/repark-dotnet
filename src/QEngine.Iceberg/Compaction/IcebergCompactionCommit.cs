using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

internal sealed class IcebergCompactionCommit(IcebergCompactionPlan plan, IcebergLocalFileIO files,
    string directory, List<string> artifacts)
{
    private readonly IcebergManifestReader reader = new();
    private readonly IcebergManifestWriter writer = new();

    public async Task<(string Location, long Snapshot)> StageAsync(Guid operationId, IcebergDataFile added, CancellationToken token)
    {
        var table = plan.Table;
        var metadata = table.Metadata;
        long id;
        do { id = BinaryPrimitives.ReadInt64LittleEndian(RandomNumberGenerator.GetBytes(8)) & long.MaxValue; }
        while (id == 0 || metadata.Snapshots.Any(snapshot => snapshot.SnapshotId == id));
        long sequence = checked(metadata.LastSequenceNumber + 1);
        var spec = metadata.PartitionSpecs[0];
        var selected = plan.SelectedFiles.Select(entry => entry.DataFile.FilePath).ToHashSet(StringComparer.Ordinal);
        List<IcebergManifest> manifests = [];
        int visited = 0, removed = 0;
        long removedRows = 0;
        var parent = metadata.SelectSnapshot() ?? throw new InvalidOperationException("A compaction replacement requires a data snapshot.");
        await using (var list = await files.OpenReadAsync(parent.ManifestList, token).ConfigureAwait(false))
        await foreach (var manifest in reader.ReadManifestListAsync(list, token).ConfigureAwait(false))
        {
            if (++visited > 100_000) throw new InvalidDataException("Too many manifests for compaction.");
            if (manifest.Content != IcebergManifestContent.Data) continue; // Preflight proved no live delete files.
            bool hasLiveFiles = false, affected = false;
            await using (var input = await OpenManifestAsync(manifest, token).ConfigureAwait(false))
            await foreach (var entry in reader.ReadLiveEntriesAsync(input, manifest, token).ConfigureAwait(false))
            {
                hasLiveFiles = true;
                if (selected.Contains(entry.DataFile.FilePath)) affected = true;
            }
            // A prior replacement's deleted entries stay in its immutable manifest list.
            // Only carry a parent data manifest forward if the full decode found a live file.
            if (!hasLiveFiles) continue;
            if (!affected) { manifests.Add(manifest); continue; }
            // Keep the original writer schema for retained metrics after a legal type promotion.
            // The new compacted file is written separately with the current schema.
            var sourceSchema = await ReadSourceSchemaAsync(manifest, metadata.FormatVersion, token).ConfigureAwait(false);
            await using var source = await OpenManifestAsync(manifest, token).ConfigureAwait(false);
            var (location, output) = Create("replaced.avro");
            await using (output)
            {
                manifests.Add(await writer.WriteManifestAsync(output, location, sourceSchema, spec,
                    IcebergManifestContent.Data, id, sequence, Entries(), token, metadata.FormatVersion).ConfigureAwait(false));
                output.Flush(true);
            }

            async IAsyncEnumerable<IcebergManifestWriteEntry> Entries()
            {
                await foreach (var entry in reader.ReadLiveEntriesAsync(source, manifest, token).ConfigureAwait(false))
                {
                    if (selected.Contains(entry.DataFile.FilePath))
                    {
                        removed = checked(removed + 1);
                        removedRows = checked(removedRows + entry.DataFile.RecordCount);
                        yield return new(IcebergEntryStatus.Deleted, id, entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
                    }
                    else yield return new(IcebergEntryStatus.Existing, entry.SnapshotId,
                        entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
                }
            }
        }
        if (removed != selected.Count || removedRows != plan.Rows)
            throw new InvalidDataException("Compaction source files changed after selection.");
        var (addedLocation, addedOutput) = Create("compacted.avro");
        await using (addedOutput)
        {
            manifests.Add(await writer.WriteManifestAsync(addedOutput, addedLocation, metadata.CurrentSchema, spec,
                IcebergManifestContent.Data, id, sequence, new[]
                {
                    new IcebergManifestWriteEntry(IcebergEntryStatus.Added, id, metadata.LastSequenceNumber, null, added)
                }, token, metadata.FormatVersion, firstRowId: null).ConfigureAwait(false));
            addedOutput.Flush(true);
        }
        long assignedRowIds = 0;
        if (metadata.FormatVersion >= 3)
        {
            long nextRowId = metadata.NextRowId;
            for (int i = 0; i < manifests.Count; i++)
            {
                var manifest = manifests[i];
                if (manifest.Content == IcebergManifestContent.Deletes)
                {
                    if (manifest.FirstRowId.HasValue)
                        manifests[i] = manifest with { FirstRowId = null };
                    continue;
                }
                if (!manifest.FirstRowId.HasValue)
                {
                    manifests[i] = manifest with { FirstRowId = nextRowId };
                    long manifestLiveRows = checked((manifest.AddedRowsCount ?? 0L) + (manifest.ExistingRowsCount ?? 0L));
                    nextRowId = checked(nextRowId + manifestLiveRows);
                }
            }
            assignedRowIds = checked(nextRowId - metadata.NextRowId);
        }
        var (listLocation, listOutput) = Create("list.avro");
        await using (listOutput)
        {
            await writer.WriteManifestListAsync(listOutput, id, parent.SnapshotId, sequence, manifests, token, metadata.FormatVersion).ConfigureAwait(false);
            listOutput.Flush(true);
        }
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        long now = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        var summary = new JsonObject
        {
            ["operation"] = "replace", ["qengine.commit-id"] = operationId.ToString("D"),
            ["added-data-files"] = "1", ["deleted-data-files"] = removed.ToString(CultureInfo.InvariantCulture),
            ["added-records"] = plan.Rows.ToString(CultureInfo.InvariantCulture), ["deleted-records"] = plan.Rows.ToString(CultureInfo.InvariantCulture),
            ["added-files-size"] = added.FileSizeInBytes.ToString(CultureInfo.InvariantCulture),
            ["removed-files-size"] = plan.InputBytes.ToString(CultureInfo.InvariantCulture),
            ["qengine.compaction.input-files"] = removed.ToString(CultureInfo.InvariantCulture), ["qengine.compaction.output-files"] = "1"
        };
        var snapshotObj = new JsonObject
        {
            ["snapshot-id"] = id, ["parent-snapshot-id"] = parent.SnapshotId, ["sequence-number"] = sequence,
            ["timestamp-ms"] = now, ["schema-id"] = metadata.CurrentSchemaId, ["manifest-list"] = listLocation, ["summary"] = summary
        };
        if (metadata.FormatVersion >= 3)
        {
            snapshotObj["first-row-id"] = metadata.NextRowId;
            snapshotObj["added-rows"] = assignedRowIds;
            root["next-row-id"] = checked(metadata.NextRowId + assignedRowIds);
        }
        (root["snapshots"] ??= new JsonArray()).AsArray().Add(snapshotObj);
        (root["snapshot-log"] ??= new JsonArray()).AsArray().Add(new JsonObject { ["snapshot-id"] = id, ["timestamp-ms"] = now });
        (root["metadata-log"] ??= new JsonArray()).AsArray().Add(new JsonObject
        {
            ["timestamp-ms"] = metadata.LastUpdatedMs, ["metadata-file"] = table.MetadataLocation
        });
        root["last-sequence-number"] = sequence; root["last-updated-ms"] = now; root["current-snapshot-id"] = id;
        var refs = (root["refs"] ??= new JsonObject()).AsObject();
        (refs["main"] ??= new JsonObject { ["type"] = "branch" }).AsObject()["snapshot-id"] = id;
        var bytes = JsonSerializer.SerializeToUtf8Bytes(root);
        _ = IcebergTableMetadata.Parse(bytes);
        var (metadataLocation, metadataOutput) = Create("metadata.json");
        await using (metadataOutput)
        {
            await metadataOutput.WriteAsync(bytes, token).ConfigureAwait(false);
            metadataOutput.Flush(true);
        }
        return (metadataLocation, id);
    }

    private async ValueTask<Stream> OpenManifestAsync(IcebergManifest manifest, CancellationToken token)
    {
        var stream = await files.OpenReadAsync(manifest.ManifestPath, token).ConfigureAwait(false);
        if (stream.Length == manifest.ManifestLength) return stream;
        await stream.DisposeAsync().ConfigureAwait(false);
        throw new InvalidDataException("Source manifest length changed during compaction.");
    }

    private async Task<IcebergSchema> ReadSourceSchemaAsync(IcebergManifest manifest, int formatVersion, CancellationToken token)
    {
        IcebergSchema? schema = null;
        await using var stream = await OpenManifestAsync(manifest, token).ConfigureAwait(false);
        var container = new AvroObjectContainer(stream, new(), (header, _) =>
        {
            if (!header.TryGetValue("schema", out var json)) throw new InvalidDataException("Compaction source manifest has no table schema.");
            try
            {
                using var document = JsonDocument.Parse(json, new JsonDocumentOptions { MaxDepth = IcebergTableMetadata.MaxJsonDepth });
                MetadataJson.ValidateTree(document.RootElement);
                schema = new IcebergSchemaReader(formatVersion: formatVersion).Read(document.RootElement);
            }
            catch (JsonException error) { throw new InvalidDataException("Invalid source manifest schema.", error); }
        });
        await using var entries = container.ReadAsync(token).GetAsyncEnumerator(token);
        _ = await entries.MoveNextAsync().ConfigureAwait(false);
        return schema ?? throw new InvalidDataException("Missing source manifest schema.");
    }

    private (string Location, FileStream Output) Create(string suffix)
    {
        string path = files.Resolve(Path.Combine(directory, $"{Guid.NewGuid():N}.{suffix}"));
        var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous);
        artifacts.Add(path);
        return (new Uri(path).AbsoluteUri, stream);
    }
}
