using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

internal sealed class IcebergSnapshotCommit(IcebergLocalFileIO files, IcebergTable? prior,
    IcebergTableMetadata metadata, string directory, List<string> artifacts, IcebergEpoch? epoch = null,
    string? remoteMetadataRoot = null, string? fingerprint = null, string? targetBranch = null)
{
    private readonly IcebergManifestWriter writer = new();
    private readonly IcebergManifestReader reader = new();

    internal static IcebergTableMetadata InitialMetadata(string location, string schemaJson,
        IcebergPartitionChange[]? initialPartition = null, int formatVersion = 2,
        IReadOnlyDictionary<string, string>? properties = null)
    {
        if (formatVersion is not (2 or 3))
            throw new NotSupportedException($"Unsupported Iceberg format version {formatVersion}.");
        IcebergPropertiesEvolution.ValidateWritableProperties(properties);
        var schema = JsonNode.Parse(schemaJson)?.AsObject() ?? throw new ArgumentException("Expected an Iceberg schema.");
        var fields = schema["fields"]?.AsArray() ?? throw new ArgumentException("Missing Iceberg fields.");
        if (fields.Count == 0) throw new NotSupportedException("Table creation requires at least one column.");
        bool nested = fields.Any(f => f?["type"] is not JsonValue);
        var model = nested || initialPartition is not null || formatVersion >= 3
            ? new IcebergSchemaReader(formatVersion: formatVersion).Read(JsonSerializer.SerializeToElement(schema)) : null;
        int lastColumnId = model?.HighestFieldId ?? fields.Max(f => f!["id"]!.GetValue<int>());
        var partitionFields = initialPartition is null
            ? new JsonArray() : IcebergInitialPartitionSpec.Bind(model!, initialPartition);
        var propsNode = new JsonObject();
        if (properties is not null)
            foreach (var (k, v) in properties) propsNode[k] = v;
        var root = new JsonObject
        {
            ["format-version"] = formatVersion, ["table-uuid"] = Guid.NewGuid().ToString("D"), ["location"] = location,
            ["last-sequence-number"] = 0, ["last-updated-ms"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            ["last-column-id"] = lastColumnId,
            ["schemas"] = new JsonArray(schema), ["current-schema-id"] = 0,
            ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = partitionFields }),
            ["default-spec-id"] = 0, ["last-partition-id"] = 999 + partitionFields.Count,
            ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
            ["default-sort-order-id"] = 0, ["properties"] = propsNode
        };
        if (formatVersion >= 3) root["next-row-id"] = 0L;
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    internal static long AllocateSnapshotId(IcebergTableMetadata metadata)
    {
        long id;
        do { id = BinaryPrimitives.ReadInt64LittleEndian(RandomNumberGenerator.GetBytes(8)) & long.MaxValue; }
        while (id == 0 || metadata.Snapshots.Any(s => s.SnapshotId == id));
        return id;
    }

    internal async Task<(string Location, long? Snapshot)> StageAsync(IcebergWriteMode mode, Guid operationId,
        IReadOnlyList<IcebergDataFile> added, CancellationToken token, long? expectedSourceRows = null,
        IReadOnlyCollection<string>? replacedFilePaths = null, IReadOnlyList<IcebergDataFile>? addedDeletes = null,
        IReadOnlyCollection<string>? replacedDeleteDataTargets = null,
        IReadOnlyList<int>? addedDeleteSpecIds = null,
        IReadOnlyCollection<IcebergReplacedDeleteEntry>? replacedDeleteEntries = null,
        long? preallocatedSnapshotId = null)
    {
        int formatVersion = metadata.FormatVersion;
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var touched = mode == IcebergWriteMode.OverwritePartitions
            ? new IcebergPartitionOverwriteKeys(metadata.CurrentSchema, spec, added) : null;
        if (replacedFilePaths is not null && (mode != IcebergWriteMode.Overwrite || prior is null || expectedSourceRows is null))
            throw new ArgumentException("Selective file replacement requires a pinned row mutation.");
        var selection = replacedFilePaths is null ? null : new IcebergRewriteSelection(replacedFilePaths, token);
        var replacedDeleteTargets = replacedDeleteDataTargets is null ? null : new HashSet<string>(replacedDeleteDataTargets, StringComparer.Ordinal);
        var replacedDeleteSet = replacedDeleteEntries is null ? null : new HashSet<IcebergReplacedDeleteEntry>(replacedDeleteEntries);
        bool hasDeleteReplacements = replacedDeleteSet is { Count: > 0 } ||
            (replacedDeleteSet is null && replacedDeleteTargets is { Count: > 0 });
        if (addedDeletes is not null && addedDeleteSpecIds is not null && addedDeleteSpecIds.Count != addedDeletes.Count)
            throw new InvalidDataException("Delete partition spec IDs do not match added delete files.");
        HashSet<string>? historicalTombstones = null;
        if (touched is not null)
        {
            if (prior is null)
                throw new NotSupportedException("Dynamic partition overwrite requires an existing Iceberg table.");
            historicalTombstones = await ValidatePartitionOverwriteAsync(spec.SpecId, token).ConfigureAwait(false);
            // Spark dynamic overwrite replaces only partitions present in the input. Empty input touches none.
            if (added.Count == 0) return (prior.MetadataLocation, metadata.CurrentSnapshotId);
        }
        if (mode == IcebergWriteMode.CreateEmpty)
        {
            if (prior is not null || added.Count != 0)
                throw new InvalidDataException("Empty Iceberg table creation cannot include rows or replace a table.");
            return (await WriteMetadataAsync(JsonSerializer.SerializeToUtf8Bytes(metadata.RawJson), token).ConfigureAwait(false), null);
        }
        long id;
        if (preallocatedSnapshotId.HasValue)
        {
            if (preallocatedSnapshotId.Value <= 0 || metadata.Snapshots.Any(s => s.SnapshotId == preallocatedSnapshotId.Value))
                throw new ArgumentException("Preallocated snapshot ID must be positive and unused.", nameof(preallocatedSnapshotId));
            id = preallocatedSnapshotId.Value;
        }
        else
        {
            id = AllocateSnapshotId(metadata);
        }
        long seq = checked(metadata.LastSequenceNumber + 1);
        var manifests = new List<IcebergManifest>();
        int removedFiles = 0;
        long removedRows = 0;
        long removedBytes = 0;
        int removedDeleteFiles = 0;
        int removedDvFiles = 0;
        long removedPosDeletes = 0;
        long removedEqDeletes = 0;
        var inventory = touched is not null || selection is not null
            ? new IcebergOverwriteInventory(IcebergLocationAccess.Require(prior?.Files ?? files)) : null;
        string branchName = string.IsNullOrEmpty(targetBranch) ? "main" : targetBranch;
        IcebergSnapshot? parentSnapshot = branchName == "main"
            ? metadata.SelectSnapshot()
            : metadata.References.TryGetValue(branchName, out var existingRef)
                ? (existingRef.Type == "branch"
                    ? metadata.SelectSnapshot(existingRef.SnapshotId)
                    : throw new IcebergConflictException($"Iceberg reference '{branchName}' is a tag, not a branch."))
                : null;
        bool priorHadLiveDeletes = false;
        int retainedDeleteFiles = 0;
        long retainedPosDeletes = 0;
        long retainedEqDeletes = 0;
        HashSet<string>? removedDataPaths = touched is not null || selection is not null
            ? new HashSet<string>(StringComparer.Ordinal) : null;
        if (parentSnapshot is { } parent)
        {
            var dataManifests = new List<IcebergManifest>();
            var deleteManifests = new List<IcebergManifest>();
            await using (var input = await (prior?.Files ?? files).OpenReadAsync(parent.ManifestList, token).ConfigureAwait(false))
            {
                int manifestCount = 0;
                await foreach (var m in reader.ReadManifestListAsync(input, token).ConfigureAwait(false))
                {
                    if (++manifestCount > 100_000) throw new InvalidDataException("Too many manifests for a local commit.");
                    if (remoteMetadataRoot is null) files.Resolve(m.ManifestPath);
                    if (m.Content == IcebergManifestContent.Deletes) deleteManifests.Add(m);
                    else dataManifests.Add(m);
                }
            }

            foreach (var m in dataManifests)
            {
                if (mode == IcebergWriteMode.Append)
                {
                    manifests.Add(m);
                    continue;
                }
                if (historicalTombstones?.Contains(m.ManifestPath) == true) continue;
                var writerSpec = metadata.PartitionSpecs.SingleOrDefault(candidate => candidate.SpecId == m.PartitionSpecId) ??
                    throw new InvalidDataException("Source manifest references an unknown writer spec.");
                await using var stream = await (prior?.Files ?? files).OpenReadAsync(m.ManifestPath, token).ConfigureAwait(false);
                if (stream.Length != m.ManifestLength) throw new InvalidDataException("Invalid source manifest length.");
                if (selection is not null)
                {
                    var (live, affected) = await selection.InspectAsync(reader, stream, m, inventory!, token).ConfigureAwait(false);
                    if (!affected)
                    {
                        if (live) manifests.Add(m);
                        continue;
                    }
                    stream.Position = 0;
                }
                // Rewind the same pinned object for schema and entries, including on remote storage.
                var writerSchema = ResolveSchemaForSpec(metadata, writerSpec);
                if (inventory is not null)
                {
                    writerSchema = await ReadSourceSchemaAsync(stream, formatVersion, token).ConfigureAwait(false);
                    stream.Position = 0;
                }
                var (path, output) = Create("removed.avro");
                int before = removedFiles;
                await using (output)
                {
                    var deleted = await writer.WriteManifestAsync(output, path, writerSchema, writerSpec,
                        IcebergManifestContent.Data, id, seq, RemovedEntries(), token, formatVersion).ConfigureAwait(false);
                    output.Flush(true);
                    if (deleted.DeletedFilesCount > 0) manifests.Add(deleted);
                }

                if (removedFiles == before)
                {
                    File.Delete(files.Resolve(artifacts[^1]));
                    artifacts.RemoveAt(artifacts.Count - 1);
                    if (touched is not null) manifests.Add(m);
                }

                async IAsyncEnumerable<IcebergManifestWriteEntry> RemovedEntries()
                {
                    await foreach (var e in reader.ReadLiveEntriesAsync(stream, m, token).ConfigureAwait(false))
                    {
                        if (remoteMetadataRoot is null && inventory is null) files.Resolve(e.DataFile.FilePath);
                        if (touched is not null) inventory!.Add(e.DataFile);
                        bool matchesTouched = touched is not null &&
                            (m.PartitionSpecId == spec.SpecId
                                ? touched.Contains(e.DataFile.Partition)
                                : touched.TryProjectFromHistoricalSpec(writerSpec, e.DataFile.Partition, out var projected) &&
                                  touched.Contains(projected));
                        if ((touched is not null && !matchesTouched) ||
                            (selection is not null && !selection.Take(e.DataFile.FilePath)))
                        {
                            yield return new(IcebergEntryStatus.Existing, e.SnapshotId,
                                e.SequenceNumber, e.FileSequenceNumber, e.DataFile);
                            continue;
                        }
                        removedDataPaths?.Add(e.DataFile.FilePath);
                        removedFiles = checked(removedFiles + 1);
                        removedRows = checked(removedRows + e.DataFile.RecordCount);
                        removedBytes = checked(removedBytes + e.DataFile.FileSizeInBytes);
                        yield return new(IcebergEntryStatus.Deleted, id, e.SequenceNumber, e.FileSequenceNumber, e.DataFile);
                    }
                }
            }

            foreach (var m in deleteManifests)
            {
                if (mode == IcebergWriteMode.Append && !hasDeleteReplacements)
                {
                    manifests.Add(m);
                    continue;
                }
                if (mode != IcebergWriteMode.Append && m.AddedFilesCount == 0 && m.ExistingFilesCount == 0)
                    continue;
                var writerSpecDel = metadata.PartitionSpecs.SingleOrDefault(c => c.SpecId == m.PartitionSpecId) ??
                    throw new InvalidDataException("Source delete manifest references an unknown writer spec.");
                await using var delStream = await (prior?.Files ?? files).OpenReadAsync(m.ManifestPath, token).ConfigureAwait(false);
                var writerSchemaDel = await ReadSourceSchemaAsync(delStream, formatVersion, token).ConfigureAwait(false);
                delStream.Position = 0;
                var (delPath, delOut) = Create("replaced-deletes.avro");
                bool anyLive = false;
                bool anyReplaced = false;
                bool fullOverwrite = mode == IcebergWriteMode.Overwrite && selection is null && !hasDeleteReplacements;
                await using (delOut)
                {
                    var rewritten = await writer.WriteManifestAsync(delOut, delPath, writerSchemaDel, writerSpecDel,
                        IcebergManifestContent.Deletes, id, seq, FilteredDeletes(), token, formatVersion).ConfigureAwait(false);
                    delOut.Flush(true);
                    if (anyReplaced) manifests.Add(rewritten);
                }
                if (!anyReplaced)
                {
                    File.Delete(files.Resolve(artifacts[^1]));
                    artifacts.RemoveAt(artifacts.Count - 1);
                    if (anyLive || mode == IcebergWriteMode.Append) manifests.Add(m);
                }

                async IAsyncEnumerable<IcebergManifestWriteEntry> FilteredDeletes()
                {
                    await foreach (var e in reader.ReadLiveEntriesAsync(delStream, m, token).ConfigureAwait(false))
                    {
                        anyLive = true;
                        priorHadLiveDeletes = true;
                        bool isReplaced;
                        if (fullOverwrite)
                        {
                            isReplaced = true;
                        }
                        else
                        {
                            bool explicitReplace = hasDeleteReplacements && (replacedDeleteSet is not null
                                ? replacedDeleteSet.Contains(new IcebergReplacedDeleteEntry(
                                    e.DataFile.FilePath, e.DataFile.ContentOffset, e.DataFile.ContentSizeInBytes))
                                : e.DataFile.IsDeletionVector && e.DataFile.ReferencedDataFile is { } target &&
                                  replacedDeleteTargets!.Contains(target));
                            bool dataReplaced = removedDataPaths is not null &&
                                e.DataFile.ReferencedDataFile is { } refData &&
                                removedDataPaths.Contains(refData);
                            bool partitionReplaced = touched is not null &&
                                (m.PartitionSpecId == spec.SpecId
                                    ? touched.Contains(e.DataFile.Partition)
                                    : touched.TryProjectFromHistoricalSpec(writerSpecDel, e.DataFile.Partition, out var projDel) &&
                                      touched.Contains(projDel));
                            isReplaced = explicitReplace || dataReplaced || partitionReplaced;
                        }
                        if (isReplaced)
                        {
                            anyReplaced = true;
                            removedDeleteFiles = checked(removedDeleteFiles + 1);
                            if (e.DataFile.IsDeletionVector) removedDvFiles = checked(removedDvFiles + 1);
                            if (e.DataFile.Content == IcebergFileContent.PositionDeletes)
                                removedPosDeletes = checked(removedPosDeletes + e.DataFile.RecordCount);
                            else if (e.DataFile.Content == IcebergFileContent.EqualityDeletes)
                                removedEqDeletes = checked(removedEqDeletes + e.DataFile.RecordCount);
                            yield return new(IcebergEntryStatus.Deleted, id, e.SequenceNumber, e.FileSequenceNumber, e.DataFile);
                        }
                        else
                        {
                            retainedDeleteFiles = checked(retainedDeleteFiles + 1);
                            if (e.DataFile.Content == IcebergFileContent.PositionDeletes)
                                retainedPosDeletes = checked(retainedPosDeletes + e.DataFile.RecordCount);
                            else if (e.DataFile.Content == IcebergFileContent.EqualityDeletes)
                                retainedEqDeletes = checked(retainedEqDeletes + e.DataFile.RecordCount);
                            yield return new(IcebergEntryStatus.Existing, e.SnapshotId, e.SequenceNumber, e.FileSequenceNumber, e.DataFile);
                        }
                    }
                }
            }
        }
        selection?.VerifyComplete();
        if (expectedSourceRows.HasValue &&
            (priorHadLiveDeletes
                ? (expectedSourceRows.Value < 0 || expectedSourceRows.Value > removedRows)
                : removedRows != expectedSourceRows.Value))
            throw new InvalidDataException("Iceberg row mutation counts do not reconcile with the live source manifests.");
        long addedRowCount = added.Sum(f => f.RecordCount);
        if (added.Count > 0)
        {
            var (path, output) = Create("added.avro");
            await using (output)
            {
                manifests.Add(await writer.WriteManifestAsync(output, path, metadata.CurrentSchema, spec,
                    IcebergManifestContent.Data, id, seq, added.Select(file =>
                        new IcebergManifestWriteEntry(IcebergEntryStatus.Added, id, null, null, file)),
                    token, formatVersion, firstRowId: null).ConfigureAwait(false));
                output.Flush(true);
            }
        }
        if (addedDeletes is { Count: > 0 })
        {
            var deletesBySpec = new SortedDictionary<int, List<IcebergDataFile>>();
            for (int i = 0; i < addedDeletes.Count; i++)
            {
                int delSpecId = addedDeleteSpecIds is not null ? addedDeleteSpecIds[i] : metadata.DefaultSpecId;
                if (!deletesBySpec.TryGetValue(delSpecId, out var listForSpec))
                    deletesBySpec[delSpecId] = listForSpec = [];
                listForSpec.Add(addedDeletes[i]);
            }
            foreach (var (delSpecId, specDeletes) in deletesBySpec)
            {
                var delSpec = metadata.PartitionSpecs.SingleOrDefault(s => s.SpecId == delSpecId) ??
                    throw new InvalidDataException($"Added delete file references unknown partition spec ID {delSpecId}.");
                var delSchema = ResolveSchemaForSpec(metadata, delSpec);
                var (delPath, delOut) = Create("deletes.avro");
                await using (delOut)
                {
                    manifests.Add(await writer.WriteManifestAsync(delOut, delPath, delSchema, delSpec,
                        IcebergManifestContent.Deletes, id, seq, specDeletes.Select(file =>
                            new IcebergManifestWriteEntry(IcebergEntryStatus.Added, id, null, null, file)),
                        token, formatVersion).ConfigureAwait(false));
                    delOut.Flush(true);
                }
            }
        }
        long? snapshotFirstRowId = formatVersion >= 3 ? metadata.NextRowId : null;
        long assignedRowIds = 0;
        if (formatVersion >= 3)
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
        var (listPath, list) = Create("list.avro");
        await using (list)
        {
            await writer.WriteManifestListAsync(list, id, parentSnapshot?.SnapshotId, seq, manifests, token, formatVersion).ConfigureAwait(false);
            list.Flush(true);
        }
        var bytes = BuildMetadata(mode, operationId, id, seq, listPath, added, removedFiles, removedRows, removedBytes, inventory,
            addedDeletes, removedDeleteFiles, removedDvFiles, removedPosDeletes, removedEqDeletes,
            retainedDeleteFiles, retainedPosDeletes, retainedEqDeletes,
            snapshotFirstRowId, addedRowCount, assignedRowIds, branchName, parentSnapshot);
        return (await WriteMetadataAsync(bytes, token).ConfigureAwait(false), id);
    }

    private async Task<HashSet<string>> ValidatePartitionOverwriteAsync(int specId, CancellationToken token)
    {
        var tombstones = new HashSet<string>(StringComparer.Ordinal);
        string branchName = string.IsNullOrEmpty(targetBranch) ? "main" : targetBranch;
        IcebergSnapshot? snapshot = branchName == "main"
            ? metadata.SelectSnapshot()
            : metadata.References.TryGetValue(branchName, out var brRef) && brRef.Type == "branch"
                ? metadata.SelectSnapshot(brRef.SnapshotId) : null;
        if (snapshot is null) return tombstones;
        IIcebergFileIO sourceFiles = prior?.Files ?? files;
        var access = IcebergLocationAccess.Require(sourceFiles);
        await using var list = await sourceFiles.OpenReadAsync(snapshot.ManifestList, token).ConfigureAwait(false);
        int count = 0;
        long indexBytes = 0;
        var manifestPaths = new HashSet<string>(StringComparer.Ordinal);
        await foreach (var manifest in reader.ReadManifestListAsync(list, token).ConfigureAwait(false))
        {
            if (++count > 100_000) throw new InvalidDataException("Too many manifests for a commit.");
            string path = access.ResolveLocation(manifest.ManifestPath);
            indexBytes = checked(indexBytes + 320L + path.Length * 2L);
            if (indexBytes > 64L << 20) throw new InvalidDataException("Partition overwrite exceeds the 64 MiB manifest index limit.");
            if (manifest.SequenceNumber > snapshot.SequenceNumber || !manifestPaths.Add(path))
                throw new InvalidDataException("Invalid source manifest sequence or duplicate manifest.");
            if (!metadata.PartitionSpecs.Any(candidate => candidate.SpecId == manifest.PartitionSpecId))
                throw new InvalidDataException("Source manifest references an unknown writer spec.");
            if (manifest.Content == IcebergManifestContent.Data && manifest.PartitionSpecId != specId)
            {
                await using var input = await sourceFiles.OpenReadAsync(manifest.ManifestPath, token).ConfigureAwait(false);
                if (input.Length != manifest.ManifestLength) throw new InvalidDataException("Invalid source manifest length.");
                bool hasLive = false;
                await foreach (var _ in reader.ReadLiveEntriesAsync(input, manifest, token).ConfigureAwait(false))
                {
                    hasLive = true;
                    break;
                }
                if (!hasLive) tombstones.Add(manifest.ManifestPath);
            }
        }
        return tombstones;
    }

    private static IcebergSchema ResolveSchemaForSpec(IcebergTableMetadata metadata, IcebergPartitionSpec spec)
    {
        static bool HasSources(IcebergSchema schema, IcebergPartitionSpec candidate) =>
            candidate.Fields.All(f => schema.FindField(f.SourceId)?.Type is IcebergPrimitiveType);
        if (HasSources(metadata.CurrentSchema, spec)) return metadata.CurrentSchema;
        return metadata.Schemas
            .OrderByDescending(s => s.SchemaId)
            .FirstOrDefault(s => HasSources(s, spec))
            ?? metadata.CurrentSchema;
    }

    private static async Task<IcebergSchema> ReadSourceSchemaAsync(Stream stream, int formatVersion, CancellationToken token)
    {
        IcebergSchema? schema = null;
        var container = new AvroObjectContainer(stream, new(), (header, _) =>
        {
            if (!header.TryGetValue("schema", out var json)) throw new InvalidDataException("Source manifest has no table schema.");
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

    private async Task<string> WriteMetadataAsync(byte[] bytes, CancellationToken token)
    {
        _ = IcebergTableMetadata.Parse(bytes);
        var (location, json) = Create("metadata.json");
        await using (json)
        {
            await json.WriteAsync(bytes, token).ConfigureAwait(false);
            json.Flush(true);
        }
        return location;
    }

    private (string Uri, FileStream Output) Create(string suffix)
    {
        string path = files.Resolve(Path.Combine(directory, $"{Guid.NewGuid():N}.{suffix}"));
        var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous);
        artifacts.Add(path);
        string uri = remoteMetadataRoot is not null && suffix != "metadata.json"
            ? remoteMetadataRoot + "/" + Path.GetFileName(path) : new Uri(path).AbsoluteUri;
        return (uri, stream);
    }

    private byte[] BuildMetadata(IcebergWriteMode mode, Guid operationId, long id, long seq, string listPath,
        IReadOnlyList<IcebergDataFile> added, int removedFiles, long removedRows, long removedBytes,
        IcebergOverwriteInventory? inventory, IReadOnlyList<IcebergDataFile>? addedDeletes = null,
        int removedDeleteFiles = 0, int removedDvFiles = 0, long removedPosDeletes = 0, long removedEqDeletes = 0,
        int retainedDeleteFiles = 0, long retainedPosDeletes = 0, long retainedEqDeletes = 0,
        long? snapshotFirstRowId = null, long addedRowCount = 0, long assignedRowIds = 0, string branchName = "main", IcebergSnapshot? parentSnapshot = null)
    {
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        long now = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        if (metadata.SnapshotLog.Count > 0)
            now = Math.Max(now, metadata.SnapshotLog[^1].TimestampMs);
        int addedPosDeleteFiles = addedDeletes?.Count(d => d.Content == IcebergFileContent.PositionDeletes && !d.IsDeletionVector) ?? 0;
        int addedEqDeleteFiles = addedDeletes?.Count(d => d.Content == IcebergFileContent.EqualityDeletes) ?? 0;
        int addedDvFiles = addedDeletes?.Count(d => d.IsDeletionVector) ?? 0;
        long addedPosDeleteRows = addedDeletes?.Where(d => d.Content == IcebergFileContent.PositionDeletes).Sum(d => d.RecordCount) ?? 0;
        long addedEqDeleteRows = addedDeletes?.Where(d => d.Content == IcebergFileContent.EqualityDeletes).Sum(d => d.RecordCount) ?? 0;
        int totalAddedDeletes = addedDeletes?.Count ?? 0;
        string operation = mode is IcebergWriteMode.Overwrite or IcebergWriteMode.OverwritePartitions ||
            (totalAddedDeletes > 0 && added.Count > 0)
            ? "overwrite"
            : totalAddedDeletes > 0 && added.Count == 0 ? "delete" : "append";
        var summary = new JsonObject
        {
            ["operation"] = operation,
            ["qengine.commit-id"] = operationId.ToString("D"),
            ["added-records"] = addedRowCount.ToString(CultureInfo.InvariantCulture),
            ["added-data-files"] = added.Count.ToString(CultureInfo.InvariantCulture),
            ["added-files-size"] = added.Sum(f => f.FileSizeInBytes).ToString(CultureInfo.InvariantCulture),
            ["deleted-data-files"] = removedFiles.ToString(CultureInfo.InvariantCulture),
            ["deleted-records"] = removedRows.ToString(CultureInfo.InvariantCulture),
            ["removed-files-size"] = removedBytes.ToString(CultureInfo.InvariantCulture)
        };
        if (totalAddedDeletes > 0)
        {
            summary["added-delete-files"] = totalAddedDeletes.ToString(CultureInfo.InvariantCulture);
            if (addedPosDeleteFiles > 0) summary["added-position-delete-files"] = addedPosDeleteFiles.ToString(CultureInfo.InvariantCulture);
            if (addedEqDeleteFiles > 0) summary["added-equality-delete-files"] = addedEqDeleteFiles.ToString(CultureInfo.InvariantCulture);
            if (addedDvFiles > 0) summary["added-dvs"] = addedDvFiles.ToString(CultureInfo.InvariantCulture);
            if (addedPosDeleteRows > 0) summary["added-position-deletes"] = addedPosDeleteRows.ToString(CultureInfo.InvariantCulture);
            if (addedEqDeleteRows > 0) summary["added-equality-deletes"] = addedEqDeleteRows.ToString(CultureInfo.InvariantCulture);
        }
        if (removedDeleteFiles > 0)
        {
            summary["removed-delete-files"] = removedDeleteFiles.ToString(CultureInfo.InvariantCulture);
            if (removedDvFiles > 0) summary["removed-dvs"] = removedDvFiles.ToString(CultureInfo.InvariantCulture);
            if (removedPosDeletes > 0) summary["removed-position-deletes"] = removedPosDeletes.ToString(CultureInfo.InvariantCulture);
            if (removedEqDeletes > 0) summary["removed-equality-deletes"] = removedEqDeletes.ToString(CultureInfo.InvariantCulture);
        }
        epoch?.AddSummary(summary);
        if (fingerprint is not null) summary["qengine.input-sha256"] = fingerprint;
        var previous = mode == IcebergWriteMode.Append ? parentSnapshot : null;
        void Total(string key, long increase)
        {
            long count = 0;
            if (previous is not null && (!previous.Summary.TryGetValue(key, out var value) ||
                !long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out count))) return;
            summary[key] = Math.Max(0, checked(count + increase)).ToString(CultureInfo.InvariantCulture);
        }
        Total("total-data-files", checked(added.Count + (inventory is null ? 0 : inventory.Count - removedFiles)));
        Total("total-records", checked(addedRowCount + (inventory is null ? 0 : inventory.Rows - removedRows)));
        Total("total-files-size", checked(added.Sum(f => f.FileSizeInBytes) + (inventory is null ? 0 : inventory.Bytes - removedBytes)));
        if (previous is not null)
        {
            Total("total-delete-files", checked(totalAddedDeletes - removedDeleteFiles));
            Total("total-position-deletes", checked(addedPosDeleteRows - removedPosDeletes));
            Total("total-equality-deletes", checked(addedEqDeleteRows - removedEqDeletes));
        }
        else
        {
            summary["total-delete-files"] = Math.Max(0, checked(retainedDeleteFiles + totalAddedDeletes)).ToString(CultureInfo.InvariantCulture);
            summary["total-position-deletes"] = Math.Max(0, checked(retainedPosDeletes + addedPosDeleteRows)).ToString(CultureInfo.InvariantCulture);
            summary["total-equality-deletes"] = Math.Max(0, checked(retainedEqDeletes + addedEqDeleteRows)).ToString(CultureInfo.InvariantCulture);
        }
        var snapshot = new JsonObject
        {
            ["snapshot-id"] = id, ["sequence-number"] = seq, ["timestamp-ms"] = now, ["manifest-list"] = listPath,
            ["schema-id"] = metadata.CurrentSchemaId, ["summary"] = summary
        };
        if (metadata.FormatVersion >= 3 && snapshotFirstRowId.HasValue)
        {
            snapshot["first-row-id"] = snapshotFirstRowId.Value;
            snapshot["added-rows"] = assignedRowIds;
            root["next-row-id"] = checked(metadata.NextRowId + assignedRowIds);
        }
        if (parentSnapshot is not null) snapshot["parent-snapshot-id"] = parentSnapshot.SnapshotId;
        if (prior is not null)
            (root["metadata-log"] ??= new JsonArray()).AsArray().Add(new JsonObject
            {
                ["timestamp-ms"] = metadata.LastUpdatedMs, ["metadata-file"] = prior.MetadataLocation
            });
        root["last-sequence-number"] = seq;
        root["last-updated-ms"] = now;
        (root["snapshots"] ??= new JsonArray()).AsArray().Add(snapshot);
        var refs = (root["refs"] ??= new JsonObject()).AsObject();
        if (branchName == "main")
        {
            root["current-snapshot-id"] = id;
            (root["snapshot-log"] ??= new JsonArray()).AsArray().Add(new JsonObject { ["timestamp-ms"] = now, ["snapshot-id"] = id });
            (refs["main"] ??= new JsonObject { ["type"] = "branch" }).AsObject()["snapshot-id"] = id;
        }
        else
        {
            (refs[branchName] ??= new JsonObject { ["type"] = "branch" }).AsObject()["snapshot-id"] = id;
        }
        return JsonSerializer.SerializeToUtf8Bytes(root);
    }
}
