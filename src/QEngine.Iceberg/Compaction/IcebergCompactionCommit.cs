using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

internal sealed class IcebergCompactionCommit(IcebergCompactionPlan plan, IIcebergFileIO files,
    string directory, List<string> artifacts, string? remoteMetadataRoot = null)
{
    private readonly IcebergManifestReader reader = new();
    private readonly IcebergManifestWriter writer = new();

    internal sealed record StagedCommit(
        string? MetadataLocation,
        long SnapshotId,
        IcebergTableMetadata UpdatedMetadata,
        JsonObject AddedSnapshotJson,
        IReadOnlyList<(string LocalPath, string RemoteUri)> RemoteArtifacts);

    public async Task<(string Location, long Snapshot)> StageAsync(Guid operationId, IReadOnlyList<IcebergDataFile> added, CancellationToken token)
    {
        var staged = await StageCoreAsync(operationId, added, writeMetadataFile: true, token).ConfigureAwait(false);
        return (staged.MetadataLocation!, staged.SnapshotId);
    }

    public Task<StagedCommit> StageRemoteAsync(Guid operationId, IReadOnlyList<IcebergDataFile> added, bool writeMetadataFile, CancellationToken token) =>
        StageCoreAsync(operationId, added, writeMetadataFile, token);

    private async Task<StagedCommit> StageCoreAsync(Guid operationId, IReadOnlyList<IcebergDataFile> added,
        bool writeMetadataFile, CancellationToken token)
    {
        var table = plan.Table;
        var metadata = table.Metadata;
        long id;
        do { id = BinaryPrimitives.ReadInt64LittleEndian(RandomNumberGenerator.GetBytes(8)) & long.MaxValue; }
        while (id == 0 || metadata.Snapshots.Any(snapshot => snapshot.SnapshotId == id));
        long sequence = checked(metadata.LastSequenceNumber + 1);
        var defaultSpec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var specsById = metadata.PartitionSpecs.ToDictionary(s => s.SpecId);
        var selected = plan.SelectedFiles.Select(entry => entry.DataFile.FilePath).ToHashSet(StringComparer.Ordinal);
        var obsoleteDeletes = plan.ObsoleteDeleteFilePaths;
        var remoteArtifacts = new List<(string LocalPath, string RemoteUri)>();

        List<IcebergManifest> manifests = [];
        int visited = 0, removed = 0;
        long removedRows = 0, removedBytes = 0;
        int removedDeleteFiles = 0;
        long removedPosDeletes = 0, removedEqDeletes = 0;

        var parent = metadata.SelectSnapshot() ?? throw new InvalidOperationException("A compaction replacement requires a data snapshot.");
        await using (var list = await files.OpenReadAsync(parent.ManifestList, token).ConfigureAwait(false))
        await foreach (var manifest in reader.ReadManifestListAsync(list, token).ConfigureAwait(false))
        {
            if (++visited > 100_000) throw new InvalidDataException("Too many manifests for compaction.");
            if (!specsById.TryGetValue(manifest.PartitionSpecId, out var manifestSpec))
                throw new InvalidDataException($"Compaction source manifest references unknown partition spec {manifest.PartitionSpecId}.");

            if (manifest.Content == IcebergManifestContent.Deletes)
            {
                bool hasLiveDeletes = false, deleteAffected = false;
                await using (var input = await OpenManifestAsync(manifest, token).ConfigureAwait(false))
                await foreach (var entry in reader.ReadLiveEntriesAsync(input, manifest, token).ConfigureAwait(false))
                {
                    hasLiveDeletes = true;
                    if (obsoleteDeletes.Contains(entry.DataFile.FilePath)) deleteAffected = true;
                }
                if (!hasLiveDeletes) continue;
                if (!deleteAffected) { manifests.Add(manifest); continue; }

                var sourceDelSchema = await ReadSourceSchemaAsync(manifest, metadata.FormatVersion, token).ConfigureAwait(false);
                await using var delSource = await OpenManifestAsync(manifest, token).ConfigureAwait(false);
                var (delLoc, delOut) = Create("replaced-deletes.avro", remoteArtifacts);
                await using (delOut)
                {
                    manifests.Add(await writer.WriteManifestAsync(delOut, delLoc, sourceDelSchema, manifestSpec,
                        IcebergManifestContent.Deletes, id, sequence, DeleteEntries(), token, metadata.FormatVersion).ConfigureAwait(false));
                    delOut.Flush(true);
                }

                async IAsyncEnumerable<IcebergManifestWriteEntry> DeleteEntries()
                {
                    await foreach (var entry in reader.ReadLiveEntriesAsync(delSource, manifest, token).ConfigureAwait(false))
                    {
                        if (obsoleteDeletes.Contains(entry.DataFile.FilePath))
                        {
                            removedDeleteFiles = checked(removedDeleteFiles + 1);
                            if (entry.DataFile.Content == IcebergFileContent.PositionDeletes)
                                removedPosDeletes = checked(removedPosDeletes + entry.DataFile.RecordCount);
                            else if (entry.DataFile.Content == IcebergFileContent.EqualityDeletes)
                                removedEqDeletes = checked(removedEqDeletes + entry.DataFile.RecordCount);
                            yield return new(IcebergEntryStatus.Deleted, id, entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
                        }
                        else
                        {
                            yield return new(IcebergEntryStatus.Existing, entry.SnapshotId,
                                entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
                        }
                    }
                }
                continue;
            }

            bool hasLiveFiles = false, affected = false;
            await using (var input = await OpenManifestAsync(manifest, token).ConfigureAwait(false))
            await foreach (var entry in reader.ReadLiveEntriesAsync(input, manifest, token).ConfigureAwait(false))
            {
                hasLiveFiles = true;
                if (selected.Contains(entry.DataFile.FilePath)) affected = true;
            }
            if (!hasLiveFiles) continue;
            if (!affected) { manifests.Add(manifest); continue; }

            var sourceSchema = await ReadSourceSchemaAsync(manifest, metadata.FormatVersion, token).ConfigureAwait(false);
            await using var source = await OpenManifestAsync(manifest, token).ConfigureAwait(false);
            var (location, output) = Create("replaced.avro", remoteArtifacts);
            await using (output)
            {
                manifests.Add(await writer.WriteManifestAsync(output, location, sourceSchema, manifestSpec,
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
                        removedBytes = checked(removedBytes + entry.DataFile.FileSizeInBytes);
                        yield return new(IcebergEntryStatus.Deleted, id, entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
                    }
                    else
                    {
                        yield return new(IcebergEntryStatus.Existing, entry.SnapshotId,
                            entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile);
                    }
                }
            }
        }
        if (removed != selected.Count || removedRows != plan.Rows)
            throw new InvalidDataException("Compaction source files changed after selection.");

        long addedRows = added.Sum(f => f.RecordCount);
        long addedBytes = added.Sum(f => f.FileSizeInBytes);
        if (added.Count > 0)
        {
            long dataSeq = metadata.LastSequenceNumber > 0 ? metadata.LastSequenceNumber : sequence;
            var (addedLocation, addedOutput) = Create("compacted.avro", remoteArtifacts);
            await using (addedOutput)
            {
                manifests.Add(await writer.WriteManifestAsync(addedOutput, addedLocation, metadata.CurrentSchema, defaultSpec,
                    IcebergManifestContent.Data, id, sequence, added.Select(file =>
                        new IcebergManifestWriteEntry(IcebergEntryStatus.Added, id, dataSeq, null, file)),
                    token, metadata.FormatVersion, firstRowId: null).ConfigureAwait(false));
                addedOutput.Flush(true);
            }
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

        var (listLocation, listOutput) = Create("list.avro", remoteArtifacts);
        await using (listOutput)
        {
            await writer.WriteManifestListAsync(listOutput, id, parent.SnapshotId, sequence, manifests, token, metadata.FormatVersion).ConfigureAwait(false);
            listOutput.Flush(true);
        }

        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        long now = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        var summary = new JsonObject
        {
            ["operation"] = "replace",
            ["qengine.commit-id"] = operationId.ToString("D"),
            ["added-data-files"] = added.Count.ToString(CultureInfo.InvariantCulture),
            ["deleted-data-files"] = removed.ToString(CultureInfo.InvariantCulture),
            ["added-records"] = addedRows.ToString(CultureInfo.InvariantCulture),
            ["deleted-records"] = removedRows.ToString(CultureInfo.InvariantCulture),
            ["added-files-size"] = addedBytes.ToString(CultureInfo.InvariantCulture),
            ["removed-files-size"] = removedBytes.ToString(CultureInfo.InvariantCulture),
            ["qengine.compaction.input-files"] = removed.ToString(CultureInfo.InvariantCulture),
            ["qengine.compaction.output-files"] = added.Count.ToString(CultureInfo.InvariantCulture)
        };
        if (removedDeleteFiles > 0)
            summary["removed-delete-files"] = removedDeleteFiles.ToString(CultureInfo.InvariantCulture);
        if (removedPosDeletes > 0)
            summary["removed-position-deletes"] = removedPosDeletes.ToString(CultureInfo.InvariantCulture);
        if (removedEqDeletes > 0)
            summary["removed-equality-deletes"] = removedEqDeletes.ToString(CultureInfo.InvariantCulture);

        // Preserve and update total-* snapshot summary counters.
        if (TrySummaryLong(parent, "total-records", out long prevTotalRecords))
            summary["total-records"] = Math.Max(0, checked(prevTotalRecords - removedRows + addedRows)).ToString(CultureInfo.InvariantCulture);
        if (TrySummaryLong(parent, "total-data-files", out long prevTotalFiles))
            summary["total-data-files"] = Math.Max(0, checked(prevTotalFiles - removed + added.Count)).ToString(CultureInfo.InvariantCulture);
        if (TrySummaryLong(parent, "total-files-size", out long prevTotalSize))
            summary["total-files-size"] = Math.Max(0, checked(prevTotalSize - removedBytes + addedBytes)).ToString(CultureInfo.InvariantCulture);
        if (TrySummaryLong(parent, "total-delete-files", out long prevTotalDelFiles))
            summary["total-delete-files"] = Math.Max(0, checked(prevTotalDelFiles - removedDeleteFiles)).ToString(CultureInfo.InvariantCulture);
        if (TrySummaryLong(parent, "total-position-deletes", out long prevTotalPosDel))
            summary["total-position-deletes"] = Math.Max(0, checked(prevTotalPosDel - removedPosDeletes)).ToString(CultureInfo.InvariantCulture);
        if (TrySummaryLong(parent, "total-equality-deletes", out long prevTotalEqDel))
            summary["total-equality-deletes"] = Math.Max(0, checked(prevTotalEqDel - removedEqDeletes)).ToString(CultureInfo.InvariantCulture);

        var snapshotObj = new JsonObject
        {
            ["snapshot-id"] = id,
            ["parent-snapshot-id"] = parent.SnapshotId,
            ["sequence-number"] = sequence,
            ["timestamp-ms"] = now,
            ["schema-id"] = metadata.CurrentSchemaId,
            ["manifest-list"] = listLocation,
            ["summary"] = summary
        };
        if (metadata.FormatVersion >= 3)
        {
            snapshotObj["first-row-id"] = metadata.NextRowId;
            snapshotObj["added-rows"] = assignedRowIds;
            root["next-row-id"] = checked(metadata.NextRowId + assignedRowIds);
        }
        (root["snapshots"] ??= new JsonArray()).AsArray().Add(snapshotObj.DeepClone());
        (root["snapshot-log"] ??= new JsonArray()).AsArray().Add(new JsonObject { ["snapshot-id"] = id, ["timestamp-ms"] = now });
        (root["metadata-log"] ??= new JsonArray()).AsArray().Add(new JsonObject
        {
            ["timestamp-ms"] = metadata.LastUpdatedMs, ["metadata-file"] = table.MetadataLocation
        });
        root["last-sequence-number"] = sequence;
        root["last-updated-ms"] = now;
        root["current-snapshot-id"] = id;
        var refs = (root["refs"] ??= new JsonObject()).AsObject();
        (refs["main"] ??= new JsonObject { ["type"] = "branch" }).AsObject()["snapshot-id"] = id;
        var bytes = JsonSerializer.SerializeToUtf8Bytes(root);
        var updatedMeta = IcebergTableMetadata.Parse(bytes);

        string? metadataLocation = null;
        if (writeMetadataFile)
        {
            var (loc, metadataOutput) = Create("metadata.json", remoteArtifacts);
            metadataLocation = loc;
            await using (metadataOutput)
            {
                await metadataOutput.WriteAsync(bytes, token).ConfigureAwait(false);
                metadataOutput.Flush(true);
            }
        }
        return new(metadataLocation, id, updatedMeta, snapshotObj, remoteArtifacts);
    }

    private static bool TrySummaryLong(IcebergSnapshot snapshot, string key, out long value)
    {
        if (snapshot.Summary.TryGetValue(key, out string? raw) &&
            long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out value))
            return true;
        value = 0;
        return false;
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

    private (string Location, FileStream Output) Create(string suffix, List<(string LocalPath, string RemoteUri)> remoteArtifacts)
    {
        string fileName = $"{Guid.NewGuid():N}.{suffix}";
        string path = files is IcebergLocalFileIO local
            ? local.Resolve(Path.Combine(directory, fileName))
            : Path.Combine(directory, fileName);
        var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous);
        artifacts.Add(path);
        if (remoteMetadataRoot is not null)
        {
            string remoteUri = $"{remoteMetadataRoot.TrimEnd('/')}/{fileName}";
            remoteArtifacts.Add((path, remoteUri));
            return (remoteUri, stream);
        }
        return (new Uri(path).AbsoluteUri, stream);
    }
}
