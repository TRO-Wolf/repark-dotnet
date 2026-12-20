using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using Encoding = System.Text.Encoding;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

/// <summary>Writers for Iceberg v2 Parquet position/equality delete files and v3 Puffin deletion vectors.</summary>
public static class IcebergDeleteWriter
{
    public const int FilePathFieldId = 2147483546;
    public const int PositionFieldId = 2147483545;
    private static readonly System.Text.UTF8Encoding StrictUtf8 = new(false, true);

    public static IcebergStagedDeletes WritePositionDeletes(
        IReadOnlyList<(string FilePath, long Pos)> positions,
        string directory,
        IReadOnlyDictionary<int, object?>? partition = null,
        IReadOnlyDictionary<int, string>? partitionFieldNames = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(positions);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        cancellationToken.ThrowIfCancellationRequested();
        if (positions.Count == 0)
            return new IcebergStagedDeletes([], EmptySha256("pos-delete-empty"));

        var sorted = SortAndValidatePositions(positions);
        string digest = ComputePositionsDigest(sorted, cancellationToken);
        var dataFile = WritePositionDeleteParquet(sorted, directory, partition, partitionFieldNames, cancellationToken);
        return new IcebergStagedDeletes([dataFile], digest);
    }

    public static async Task<IcebergStagedDeletes> WritePositionDeletesAsync(
        IcebergTable table,
        IReadOnlyList<(string FilePath, long Pos)> positions,
        string directory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(positions);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        cancellationToken.ThrowIfCancellationRequested();
        if (positions.Count == 0)
            return new IcebergStagedDeletes([], EmptySha256("pos-delete-empty"));

        var sorted = SortAndValidatePositions(positions);
        string digest = ComputePositionsDigest(sorted, cancellationToken);
        var targetPaths = sorted.Select(s => s.FilePath).ToHashSet(StringComparer.Ordinal);
        var targetInfo = await ResolveTargetDataFilesAsync(table, targetPaths, cancellationToken).ConfigureAwait(false);

        int defaultSpecId = table.Metadata.DefaultSpecId;
        var emptyPart = new Dictionary<int, object?>().AsReadOnly();
        var emptyNames = new Dictionary<int, string>().AsReadOnly();
        var groups = new Dictionary<PartitionKey, (TargetFileInfo Info, List<(string FilePath, long Pos)> Rows)>();
        var groupOrder = new List<PartitionKey>();

        foreach (var entry in sorted)
        {
            var info = targetInfo.TryGetValue(entry.FilePath, out var resolved)
                ? resolved
                : new TargetFileInfo(defaultSpecId, emptyPart, emptyNames, 0);
            var key = new PartitionKey(info.SpecId, info.Partition);
            if (!groups.TryGetValue(key, out var group))
            {
                groups[key] = group = (info, []);
                groupOrder.Add(key);
            }
            group.Rows.Add(entry);
        }

        groupOrder.Sort((a, b) =>
        {
            int cmp = a.SpecId.CompareTo(b.SpecId);
            if (cmp != 0) return cmp;
            return string.CompareOrdinal(groups[a].Rows[0].FilePath, groups[b].Rows[0].FilePath);
        });

        var deleteFiles = new List<IcebergDataFile>(groupOrder.Count);
        var specIds = new List<int>(groupOrder.Count);
        foreach (var key in groupOrder)
        {
            var (info, rows) = groups[key];
            deleteFiles.Add(WritePositionDeleteParquet(rows, directory, info.Partition, info.PartitionFieldNames, cancellationToken));
            specIds.Add(info.SpecId);
        }

        return new IcebergStagedDeletes(deleteFiles, digest, DeleteFileSpecIds: specIds);
    }

    public static async Task<IcebergStagedDeletes> WritePositionDeletesAsync(
        IcebergTable table,
        IReadOnlyDictionary<string, Roaring64Bitmap> positionsByFile,
        string directory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(positionsByFile);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        cancellationToken.ThrowIfCancellationRequested();

        var orderedFiles = new List<(string FilePath, Roaring64Bitmap Positions)>(positionsByFile.Count);
        foreach (var (fp, bm) in positionsByFile)
        {
            if (bm.IsEmpty) continue;
            if (string.IsNullOrWhiteSpace(fp))
                throw new ArgumentException("Position delete file_path must be non-empty.");
            orderedFiles.Add((fp, bm));
        }
        if (orderedFiles.Count == 0)
            return new IcebergStagedDeletes([], EmptySha256("pos-delete-empty"));

        orderedFiles.Sort((a, b) => string.CompareOrdinal(a.FilePath, b.FilePath));
        string digest = ComputePositionsDigest(orderedFiles, cancellationToken);
        var targetPaths = orderedFiles.Select(f => f.FilePath).ToHashSet(StringComparer.Ordinal);
        var targetInfo = await ResolveTargetDataFilesAsync(table, targetPaths, cancellationToken).ConfigureAwait(false);

        int defaultSpecId = table.Metadata.DefaultSpecId;
        var emptyPart = new Dictionary<int, object?>().AsReadOnly();
        var emptyNames = new Dictionary<int, string>().AsReadOnly();
        var groups = new Dictionary<PartitionKey, (TargetFileInfo Info, List<(string FilePath, Roaring64Bitmap Positions)> Files)>();
        var groupOrder = new List<PartitionKey>();

        foreach (var entry in orderedFiles)
        {
            var info = targetInfo.TryGetValue(entry.FilePath, out var resolved)
                ? resolved
                : new TargetFileInfo(defaultSpecId, emptyPart, emptyNames, 0);
            var key = new PartitionKey(info.SpecId, info.Partition);
            if (!groups.TryGetValue(key, out var group))
            {
                groups[key] = group = (info, []);
                groupOrder.Add(key);
            }
            group.Files.Add(entry);
        }

        groupOrder.Sort((a, b) =>
        {
            int cmp = a.SpecId.CompareTo(b.SpecId);
            if (cmp != 0) return cmp;
            return string.CompareOrdinal(groups[a].Files[0].FilePath, groups[b].Files[0].FilePath);
        });

        var deleteFiles = new List<IcebergDataFile>(groupOrder.Count);
        var specIds = new List<int>(groupOrder.Count);
        foreach (var key in groupOrder)
        {
            var (info, files) = groups[key];
            deleteFiles.Add(WritePositionDeleteParquetStreaming(files, directory, info.Partition, info.PartitionFieldNames, cancellationToken));
            specIds.Add(info.SpecId);
        }

        return new IcebergStagedDeletes(deleteFiles, digest, DeleteFileSpecIds: specIds);
    }

    public static IcebergStagedDeletes WriteEqualityDeletes(
        Relation keys,
        IcebergSchema tableSchema,
        IcebergPartitionSpec spec,
        IReadOnlyList<int> equalityFieldIds,
        string directory,
        CancellationToken cancellationToken = default,
        IcebergDataWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(tableSchema);
        ArgumentNullException.ThrowIfNull(spec);
        ArgumentNullException.ThrowIfNull(equalityFieldIds);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        if (spec.Fields.Count == 0)
            return WriteEqualityDeletes(keys, tableSchema, equalityFieldIds, directory,
                cancellationToken: cancellationToken, options: options);

        var (eqSchema, eqIds) = BuildEqualitySchema(tableSchema, equalityFieldIds);
        var activeFields = spec.Fields.Where(f => !string.Equals(f.Transform, "void", StringComparison.Ordinal)).ToList();
        var voidFields = spec.Fields.Where(f => string.Equals(f.Transform, "void", StringComparison.Ordinal)).ToList();
        foreach (var pf in activeFields)
        {
            if (!eqIds.Contains(pf.SourceId))
                throw new NotSupportedException(
                    $"Partitioned equality deletes require equalityFieldIds to include active partition source field ID {pf.SourceId} ('{pf.Name}').");
        }

        IcebergDataWriteResult written;
        if (activeFields.Count == 0)
        {
            written = IcebergDataWriter.WriteWithDigest(keys, eqSchema, directory, cancellationToken, options);
        }
        else
        {
            var activeSpec = BuildEqualityPartitionSpec(eqSchema, spec.SpecId, activeFields);
            written = IcebergDataWriter.WriteWithDigest(keys, eqSchema, activeSpec, directory, cancellationToken, options);
        }

        var idsCopy = equalityFieldIds.ToArray();
        var deleteFiles = written.Files.Select(f =>
        {
            var part = f.Partition;
            var names = f.PartitionFieldNames;
            if (voidFields.Count > 0)
            {
                var mergedPart = new Dictionary<int, object?>(part);
                var mergedNames = new Dictionary<int, string>(names);
                foreach (var vf in voidFields)
                {
                    mergedPart[vf.FieldId] = null;
                    mergedNames[vf.FieldId] = vf.Name;
                }
                part = mergedPart.AsReadOnly();
                names = mergedNames.AsReadOnly();
            }
            return f with
            {
                Content = IcebergFileContent.EqualityDeletes,
                EqualityIds = idsCopy,
                Partition = part,
                PartitionFieldNames = names
            };
        }).ToArray();

        int[] specIds = Enumerable.Repeat(spec.SpecId, deleteFiles.Length).ToArray();
        return new IcebergStagedDeletes(deleteFiles, written.InputSha256, DeleteFileSpecIds: specIds);
    }

    public static IcebergStagedDeletes WriteEqualityDeletes(
        Relation keys,
        IcebergSchema tableSchema,
        IReadOnlyList<int> equalityFieldIds,
        string directory,
        IReadOnlyDictionary<int, object?>? partition = null,
        IReadOnlyDictionary<int, string>? partitionFieldNames = null,
        CancellationToken cancellationToken = default,
        IcebergDataWriteOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(tableSchema);
        ArgumentNullException.ThrowIfNull(equalityFieldIds);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        var (eqSchema, _) = BuildEqualitySchema(tableSchema, equalityFieldIds);
        var written = IcebergDataWriter.WriteWithDigest(keys, eqSchema, directory, cancellationToken, options);
        var idsCopy = equalityFieldIds.ToArray();
        var deleteFiles = written.Files.Select(f => f with
        {
            Content = IcebergFileContent.EqualityDeletes,
            EqualityIds = idsCopy,
            Partition = partition ?? f.Partition,
            PartitionFieldNames = partitionFieldNames ?? f.PartitionFieldNames
        }).ToArray();

        return new IcebergStagedDeletes(deleteFiles, written.InputSha256);
    }

    private static (IcebergSchema Schema, HashSet<int> FieldIds) BuildEqualitySchema(
        IcebergSchema tableSchema, IReadOnlyList<int> equalityFieldIds)
    {
        if (equalityFieldIds.Count == 0)
            throw new ArgumentException("Equality deletes require at least one equality field ID.", nameof(equalityFieldIds));
        if (equalityFieldIds.Distinct().Count() != equalityFieldIds.Count)
            throw new ArgumentException("Duplicate equality field IDs.", nameof(equalityFieldIds));

        var topLevelById = tableSchema.Fields.ToDictionary(f => f.Id);
        var eqFields = new List<IcebergNestedField>(equalityFieldIds.Count);
        foreach (int id in equalityFieldIds)
        {
            if (!topLevelById.TryGetValue(id, out var field))
            {
                if (tableSchema.FindField(id) is not null)
                    throw new NotSupportedException($"Equality delete field ID {id} must be a top-level field.");
                throw new ArgumentException($"Unknown Iceberg field ID {id}.", nameof(equalityFieldIds));
            }
            if (field.Type is not IcebergPrimitiveType)
                throw new NotSupportedException($"Equality delete field '{field.Name}' must have a primitive type.");
            eqFields.Add(field);
        }

        bool needsV3 = eqFields.Any(f => f.Type is IcebergPrimitiveType p &&
            (p.Name is "timestamp_ns" or "timestamptz_ns" or "unknown" or "variant" || p.IsGeospatial));

        var eqJson = new System.Text.Json.Nodes.JsonObject
        {
            ["format-version"] = needsV3 ? 3 : 2,
            ["table-uuid"] = "00000000-0000-4000-8000-000000000002",
            ["location"] = "file:///eq-delete-schema",
            ["last-sequence-number"] = 0,
            ["last-updated-ms"] = 0,
            ["last-column-id"] = eqFields.Max(f => f.Id),
            ["current-schema-id"] = 0,
            ["schemas"] = new System.Text.Json.Nodes.JsonArray(new System.Text.Json.Nodes.JsonObject
            {
                ["type"] = "struct",
                ["schema-id"] = 0,
                ["fields"] = new System.Text.Json.Nodes.JsonArray(eqFields.Select(f =>
                    new System.Text.Json.Nodes.JsonObject
                    {
                        ["id"] = f.Id,
                        ["name"] = f.Name,
                        ["required"] = f.Required,
                        ["type"] = f.Type.Name
                    }).ToArray<System.Text.Json.Nodes.JsonNode>())
            }),
            ["default-spec-id"] = 0,
            ["last-partition-id"] = 999,
            ["partition-specs"] = new System.Text.Json.Nodes.JsonArray(new System.Text.Json.Nodes.JsonObject
            {
                ["spec-id"] = 0,
                ["fields"] = new System.Text.Json.Nodes.JsonArray()
            }),
            ["default-sort-order-id"] = 0,
            ["sort-orders"] = new System.Text.Json.Nodes.JsonArray(new System.Text.Json.Nodes.JsonObject
            {
                ["order-id"] = 0,
                ["fields"] = new System.Text.Json.Nodes.JsonArray()
            })
        };
        if (needsV3) eqJson["next-row-id"] = 0L;
        var eqSchema = IcebergTableMetadata.Parse(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(eqJson)).CurrentSchema;
        return (eqSchema, [.. equalityFieldIds]);
    }

    private static IcebergPartitionSpec BuildEqualityPartitionSpec(
        IcebergSchema eqSchema, int specId, IReadOnlyList<IcebergPartitionField> fields)
    {
        bool needsV3 = eqSchema.Fields.Any(f => f.Type is IcebergPrimitiveType p &&
            (p.Name is "timestamp_ns" or "timestamptz_ns" or "unknown" or "variant" || p.IsGeospatial));
        var metaJson = new System.Text.Json.Nodes.JsonObject
        {
            ["format-version"] = needsV3 ? 3 : 2,
            ["table-uuid"] = "00000000-0000-4000-8000-000000000002",
            ["location"] = "file:///eq-delete-schema",
            ["last-sequence-number"] = 0,
            ["last-updated-ms"] = 0,
            ["last-column-id"] = eqSchema.Fields.Max(f => f.Id),
            ["current-schema-id"] = 0,
            ["schemas"] = new System.Text.Json.Nodes.JsonArray(new System.Text.Json.Nodes.JsonObject
            {
                ["type"] = "struct",
                ["schema-id"] = 0,
                ["fields"] = new System.Text.Json.Nodes.JsonArray(eqSchema.Fields.Select(f =>
                    new System.Text.Json.Nodes.JsonObject
                    {
                        ["id"] = f.Id,
                        ["name"] = f.Name,
                        ["required"] = f.Required,
                        ["type"] = f.Type.Name
                    }).ToArray<System.Text.Json.Nodes.JsonNode>())
            }),
            ["default-spec-id"] = specId,
            ["last-partition-id"] = Math.Max(999, fields.Max(f => f.FieldId)),
            ["partition-specs"] = new System.Text.Json.Nodes.JsonArray(new System.Text.Json.Nodes.JsonObject
            {
                ["spec-id"] = specId,
                ["fields"] = new System.Text.Json.Nodes.JsonArray(fields.Select(pf =>
                    new System.Text.Json.Nodes.JsonObject
                    {
                        ["source-id"] = pf.SourceId,
                        ["field-id"] = pf.FieldId,
                        ["name"] = pf.Name,
                        ["transform"] = pf.Transform
                    }).ToArray<System.Text.Json.Nodes.JsonNode>())
            }),
            ["default-sort-order-id"] = 0,
            ["sort-orders"] = new System.Text.Json.Nodes.JsonArray(new System.Text.Json.Nodes.JsonObject
            {
                ["order-id"] = 0,
                ["fields"] = new System.Text.Json.Nodes.JsonArray()
            })
        };
        if (needsV3) metaJson["next-row-id"] = 0L;
        var parsed = IcebergTableMetadata.Parse(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(metaJson));
        return parsed.PartitionSpecs.Single(s => s.SpecId == specId);
    }

    /// <summary>Merge new deleted row positions with existing live DVs and v2 position deletes into one v3 Puffin DV file.</summary>
    public static Task<IcebergStagedDeletes> WriteDeletionVectorsAsync(
        IcebergTable table,
        IReadOnlyDictionary<string, IReadOnlyList<long>> deletedPositionsByDataFile,
        string directory,
        long snapshotId,
        long sequenceNumber,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(deletedPositionsByDataFile);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        if (table.Metadata.FormatVersion < 3)
            throw new NotSupportedException("Puffin deletion vectors require an Iceberg v3 table.");
        if (deletedPositionsByDataFile.Count == 0)
            return Task.FromResult(new IcebergStagedDeletes([], EmptySha256("dv-empty")));

        var targets = new Dictionary<string, Roaring64Bitmap>(StringComparer.Ordinal);
        foreach (var (filePath, positions) in deletedPositionsByDataFile)
        {
            if (positions.Count == 0) continue;
            var bm = new Roaring64Bitmap();
            foreach (long pos in positions)
            {
                if (pos < 0) throw new ArgumentOutOfRangeException(nameof(deletedPositionsByDataFile), "Row position must be non-negative.");
                bm.Add(pos);
            }
            targets[filePath] = bm;
        }
        return WriteDeletionVectorsCoreAsync(table, targets, directory, snapshotId, sequenceNumber, cancellationToken);
    }

    /// <summary>Merge new deleted row position bitmaps with existing live DVs and v2 position deletes into one v3 Puffin DV file.</summary>
    public static Task<IcebergStagedDeletes> WriteDeletionVectorsAsync(
        IcebergTable table,
        IReadOnlyDictionary<string, Roaring64Bitmap> deletedPositionsByDataFile,
        string directory,
        long snapshotId,
        long sequenceNumber,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(deletedPositionsByDataFile);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        if (table.Metadata.FormatVersion < 3)
            throw new NotSupportedException("Puffin deletion vectors require an Iceberg v3 table.");
        if (deletedPositionsByDataFile.Count == 0)
            return Task.FromResult(new IcebergStagedDeletes([], EmptySha256("dv-empty")));

        var targets = new Dictionary<string, Roaring64Bitmap>(StringComparer.Ordinal);
        foreach (var (filePath, bm) in deletedPositionsByDataFile)
        {
            if (bm.IsEmpty) continue;
            targets[filePath] = bm.Clone();
        }
        return WriteDeletionVectorsCoreAsync(table, targets, directory, snapshotId, sequenceNumber, cancellationToken);
    }

    private static async Task<IcebergStagedDeletes> WriteDeletionVectorsCoreAsync(
        IcebergTable table,
        Dictionary<string, Roaring64Bitmap> targets,
        string directory,
        long snapshotId,
        long sequenceNumber,
        CancellationToken cancellationToken)
    {
        if (targets.Count == 0)
            return new IcebergStagedDeletes([], EmptySha256("dv-empty"));

        var targetInfo = new Dictionary<string, TargetFileInfo>(StringComparer.Ordinal);
        var existingByFile = new Dictionary<string, Roaring64Bitmap>(StringComparer.Ordinal);
        var replacedByTarget = new Dictionary<string, List<IcebergReplacedDeleteEntry>>(StringComparer.Ordinal);
        var multiTargetCandidates = new List<(IcebergReplacedDeleteEntry Entry, HashSet<string> ReferencedFiles)>();

        void RecordReplaced(string dataFile, IcebergReplacedDeleteEntry entry)
        {
            if (!replacedByTarget.TryGetValue(dataFile, out var list))
                replacedByTarget[dataFile] = list = [];
            list.Add(entry);
        }

        Roaring64Bitmap ExistingBitmap(string dataFile)
        {
            if (!existingByFile.TryGetValue(dataFile, out var bm))
                existingByFile[dataFile] = bm = new Roaring64Bitmap();
            return bm;
        }

        if (table.Metadata.SelectSnapshot() is { } current)
        {
            var reader = new IcebergManifestReader();
            var manifests = new List<IcebergManifest>();
            await using (var list = await table.Files.OpenReadAsync(current.ManifestList, cancellationToken).ConfigureAwait(false))
            {
                await foreach (var m in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
                    manifests.Add(m);
            }

            foreach (var m in manifests)
            {
                if (m.Content != IcebergManifestContent.Data) continue;
                await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, cancellationToken).ConfigureAwait(false);
                await foreach (var e in reader.ReadLiveEntriesAsync(ms, m, cancellationToken).ConfigureAwait(false))
                {
                    if (targets.ContainsKey(e.DataFile.FilePath))
                    {
                        targetInfo[e.DataFile.FilePath] = new TargetFileInfo(
                            m.PartitionSpecId, e.DataFile.Partition, e.DataFile.PartitionFieldNames, e.SequenceNumber);
                    }
                }
            }

            bool IsApplicable(string dataFilePath, int deleteSpecId, IReadOnlyDictionary<int, object?> deletePartition, long deleteSeq)
            {
                if (!targetInfo.TryGetValue(dataFilePath, out var info))
                    return deletePartition.Count == 0;
                return info.SpecId == deleteSpecId &&
                    info.SequenceNumber <= deleteSeq &&
                    new PartitionKey(info.SpecId, info.Partition).Equals(new PartitionKey(deleteSpecId, deletePartition));
            }

            IIcebergLocalReadSession? session = null;
            try
            {
                foreach (var m in manifests)
                {
                    if (m.Content != IcebergManifestContent.Deletes) continue;
                    await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, cancellationToken).ConfigureAwait(false);
                    await foreach (var e in reader.ReadLiveEntriesAsync(ms, m, cancellationToken).ConfigureAwait(false))
                    {
                        var df = e.DataFile;
                        if (df.Content != IcebergFileContent.PositionDeletes) continue;

                        if (df.IsDeletionVector)
                        {
                            if (df.ReferencedDataFile is null || !targets.TryGetValue(df.ReferencedDataFile, out var merged))
                                continue;
                            if (!IsApplicable(df.ReferencedDataFile, m.PartitionSpecId, df.Partition, e.SequenceNumber))
                                continue;
                            var existing = await IcebergDeletionVector.ReadSliceAsync(table.Files, df.FilePath,
                                df.ContentOffset!.Value, df.ContentSizeInBytes!.Value, maxPositions: long.MaxValue, cancellationToken: cancellationToken).ConfigureAwait(false);
                            var prior = ExistingBitmap(df.ReferencedDataFile);
                            prior.UnionWith(existing);
                            merged.UnionWith(existing);
                            RecordReplaced(df.ReferencedDataFile, new IcebergReplacedDeleteEntry(df.FilePath, df.ContentOffset, df.ContentSizeInBytes));
                            continue;
                        }

                        if (!string.Equals(df.FileFormat, "PARQUET", StringComparison.OrdinalIgnoreCase))
                            throw new NotSupportedException($"Unsupported v2 position delete format '{df.FileFormat}' during DV merge.");

                        if (df.ReferencedDataFile is { } singleTarget)
                        {
                            if (!targets.TryGetValue(singleTarget, out _) ||
                                !IsApplicable(singleTarget, m.PartitionSpecId, df.Partition, e.SequenceNumber))
                                continue;
                            session ??= IcebergReadSession.Create(table.Files);
                            await ReadParquetPositionDeletesIntoTargetsAsync(
                                session, df, targets, existingByFile,
                                fp => string.Equals(fp, singleTarget, StringComparison.Ordinal),
                                cancellationToken).ConfigureAwait(false);
                            RecordReplaced(singleTarget, new IcebergReplacedDeleteEntry(df.FilePath, null, null));
                        }
                        else
                        {
                            bool anyMatch = targets.Keys.Any(fp => IsApplicable(fp, m.PartitionSpecId, df.Partition, e.SequenceNumber));
                            if (!anyMatch) continue;
                            session ??= IcebergReadSession.Create(table.Files);
                            var (allInTargets, seenPaths) = await ReadParquetPositionDeletesIntoTargetsAsync(
                                session, df, targets, existingByFile,
                                fp => IsApplicable(fp, m.PartitionSpecId, df.Partition, e.SequenceNumber),
                                cancellationToken).ConfigureAwait(false);
                            if (allInTargets && seenPaths.Count > 0)
                                multiTargetCandidates.Add((new IcebergReplacedDeleteEntry(df.FilePath, null, null), seenPaths));
                        }
                    }
                }
            }
            finally
            {
                session?.Dispose();
            }
        }

        long netNewlyDeleted = 0;
        var changedTargets = new Dictionary<string, Roaring64Bitmap>(StringComparer.Ordinal);
        foreach (var (fp, merged) in targets)
        {
            long priorCount = existingByFile.TryGetValue(fp, out var prior) ? prior.Count : 0L;
            long delta = merged.Count - priorCount;
            if (delta > 0)
            {
                netNewlyDeleted = checked(netNewlyDeleted + delta);
                changedTargets[fp] = merged;
            }
        }
        if (netNewlyDeleted == 0)
            return new IcebergStagedDeletes([], EmptySha256("dv-noop"), NewlyDeletedRows: 0);

        var replacedTargets = new HashSet<string>(StringComparer.Ordinal);
        var replacedEntries = new List<IcebergReplacedDeleteEntry>();
        foreach (var fp in changedTargets.Keys)
        {
            if (replacedByTarget.TryGetValue(fp, out var list))
            {
                replacedTargets.Add(fp);
                replacedEntries.AddRange(list);
            }
        }

        foreach (var (entry, seenPaths) in multiTargetCandidates)
        {
            if (seenPaths.All(changedTargets.ContainsKey))
                replacedEntries.Add(entry);
        }

        Directory.CreateDirectory(directory);
        string puffinPath = Path.Combine(Path.GetFullPath(directory), $"dv-{Guid.NewGuid():N}.puffin");
        string puffinUri = new Uri(puffinPath).AbsoluteUri;
        int defaultSpec = table.Metadata.DefaultSpecId;
        var entries = changedTargets.OrderBy(kv => kv.Key, StringComparer.Ordinal)
            .Select(kv => targetInfo.TryGetValue(kv.Key, out var info)
                ? new IcebergDeletionVectorInput(kv.Key, kv.Value, info.Partition, info.PartitionFieldNames, info.SpecId)
                : new IcebergDeletionVectorInput(kv.Key, kv.Value, SpecId: defaultSpec))
            .ToArray();

        IReadOnlyList<IcebergDataFile> dvFiles;
        await using (var fs = new FileStream(puffinPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous))
        {
            dvFiles = await IcebergDeletionVector.WritePuffinAsync(fs, puffinUri, entries, snapshotId, sequenceNumber, cancellationToken)
                .ConfigureAwait(false);
            fs.Flush(flushToDisk: true);
        }

        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] buf = new byte[8];
        foreach (var entry in entries)
        {
            byte[] fpBytes = Encoding.UTF8.GetBytes(entry.ReferencedDataFile);
            BinaryPrimitives.WriteInt32LittleEndian(buf, fpBytes.Length);
            digest.AppendData(buf.AsSpan(0, 4));
            digest.AppendData(fpBytes);
            foreach (long pos in entry.Positions.EnumeratePositions())
            {
                BinaryPrimitives.WriteInt64LittleEndian(buf, pos);
                digest.AppendData(buf);
            }
        }
        int[] specIds = entries.Select(e => e.SpecId ?? defaultSpec).ToArray();
        return new IcebergStagedDeletes(dvFiles, Convert.ToHexStringLower(digest.GetHashAndReset()),
            replacedTargets.Count > 0 ? replacedTargets : null, specIds, replacedEntries, NewlyDeletedRows: netNewlyDeleted);
    }

    private static (string FilePath, long Pos)[] SortAndValidatePositions(IReadOnlyList<(string FilePath, long Pos)> positions)
    {
        var sorted = positions
            .OrderBy(p => p.FilePath, StringComparer.Ordinal)
            .ThenBy(p => p.Pos)
            .Distinct()
            .ToArray();

        foreach (var (fp, pos) in sorted)
        {
            if (string.IsNullOrWhiteSpace(fp)) throw new ArgumentException("Position delete file_path must be non-empty.");
            if (pos < 0) throw new ArgumentOutOfRangeException(nameof(positions), "Position delete pos must be non-negative.");
        }
        return sorted;
    }

    private static string ComputePositionsDigest(IReadOnlyList<(string FilePath, long Pos)> sorted, CancellationToken cancellationToken)
    {
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] lenBuf = new byte[8];
        foreach (var (fp, pos) in sorted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            byte[] utf8 = Encoding.UTF8.GetBytes(fp);
            BinaryPrimitives.WriteInt32LittleEndian(lenBuf, utf8.Length);
            digest.AppendData(lenBuf.AsSpan(0, 4));
            digest.AppendData(utf8);
            BinaryPrimitives.WriteInt64LittleEndian(lenBuf, pos);
            digest.AppendData(lenBuf);
        }
        return Convert.ToHexStringLower(digest.GetHashAndReset());
    }

    private static string ComputePositionsDigest(IReadOnlyList<(string FilePath, Roaring64Bitmap Positions)> orderedFiles, CancellationToken cancellationToken)
    {
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] lenBuf = new byte[8];
        foreach (var (fp, bm) in orderedFiles)
        {
            byte[] utf8 = Encoding.UTF8.GetBytes(fp);
            BinaryPrimitives.WriteInt32LittleEndian(lenBuf, utf8.Length);
            long count = 0;
            foreach (long pos in bm.EnumeratePositions())
            {
                if ((count++ & 1023) == 0) cancellationToken.ThrowIfCancellationRequested();
                digest.AppendData(lenBuf.AsSpan(0, 4));
                digest.AppendData(utf8);
                BinaryPrimitives.WriteInt64LittleEndian(lenBuf, pos);
                digest.AppendData(lenBuf);
            }
        }
        return Convert.ToHexStringLower(digest.GetHashAndReset());
    }

    private static IcebergDataFile WritePositionDeleteParquetStreaming(
        IReadOnlyList<(string FilePath, Roaring64Bitmap Positions)> orderedFiles,
        string directory,
        IReadOnlyDictionary<int, object?>? partition,
        IReadOnlyDictionary<int, string>? partitionFieldNames,
        CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(directory);
        string path = Path.Combine(Path.GetFullPath(directory), $"pos-delete-{Guid.NewGuid():N}.parquet");
        var schema = new Schema([
            new Field("file_path", StringType.Default, nullable: false,
                new Dictionary<string, string> { ["PARQUET:field_id"] = FilePathFieldId.ToString(CultureInfo.InvariantCulture) }),
            new Field("pos", Int64Type.Default, nullable: false,
                new Dictionary<string, string> { ["PARQUET:field_id"] = PositionFieldId.ToString(CultureInfo.InvariantCulture) })
        ], null);

        const int ChunkRows = 65_536;
        using var propsBuilder = new WriterPropertiesBuilder();
        using var props = propsBuilder.DisableDictionary().Compression(Compression.Snappy).Build();
        using var arrowBuilder = new ArrowWriterPropertiesBuilder();
        using var arrowProps = arrowBuilder.StoreSchema().UseThreads(false).Build();

        long totalRows = 0;
        long minPosVal = long.MaxValue;
        long maxPosVal = long.MinValue;
        using (var fs = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None))
        {
            using var writer = new FileWriter(fs, schema, props, arrowProps, leaveOpen: true);
            var fpBuilder = new StringArray.Builder();
            var posBuilder = new Int64Array.Builder();
            int buffered = 0;

            void FlushChunk()
            {
                if (buffered == 0) return;
                using var batch = new RecordBatch(schema, [fpBuilder.Build(), posBuilder.Build()], buffered);
                writer.WriteRecordBatch(batch, batch.Length);
                fpBuilder = new StringArray.Builder();
                posBuilder = new Int64Array.Builder();
                buffered = 0;
            }

            foreach (var (fp, bm) in orderedFiles)
            {
                if (bm.TryGetMinMax(out long fMin, out long fMax))
                {
                    if (fMin < minPosVal) minPosVal = fMin;
                    if (fMax > maxPosVal) maxPosVal = fMax;
                }
                foreach (long pos in bm.EnumeratePositions())
                {
                    if ((buffered & 1023) == 0) cancellationToken.ThrowIfCancellationRequested();
                    fpBuilder.Append(fp);
                    posBuilder.Append(pos);
                    buffered++;
                    totalRows++;
                    if (buffered >= ChunkRows) FlushChunk();
                }
            }
            FlushChunk();
            writer.Close();
            fs.Flush(flushToDisk: true);
        }

        long fileSize = new FileInfo(path).Length;
        string? singleTarget = orderedFiles.Count == 1 ? orderedFiles[0].FilePath : null;
        byte[] minPath = Encoding.UTF8.GetBytes(orderedFiles[0].FilePath);
        byte[] maxPath = Encoding.UTF8.GetBytes(orderedFiles[^1].FilePath);
        byte[] minPos = new byte[8];
        byte[] maxPos = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(minPos, minPosVal);
        BinaryPrimitives.WriteInt64LittleEndian(maxPos, maxPosVal);

        return new IcebergDataFile
        {
            Content = IcebergFileContent.PositionDeletes,
            FileFormat = "PARQUET",
            FilePath = new Uri(path).AbsoluteUri,
            Partition = partition ?? new Dictionary<int, object?>().AsReadOnly(),
            PartitionFieldNames = partitionFieldNames ?? new Dictionary<int, string>().AsReadOnly(),
            RecordCount = totalRows,
            FileSizeInBytes = fileSize,
            ValueCounts = new Dictionary<int, long> { [FilePathFieldId] = totalRows, [PositionFieldId] = totalRows }.AsReadOnly(),
            NullValueCounts = new Dictionary<int, long> { [FilePathFieldId] = 0, [PositionFieldId] = 0 }.AsReadOnly(),
            LowerBounds = new Dictionary<int, byte[]> { [FilePathFieldId] = minPath, [PositionFieldId] = minPos }.AsReadOnly(),
            UpperBounds = new Dictionary<int, byte[]> { [FilePathFieldId] = maxPath, [PositionFieldId] = maxPos }.AsReadOnly(),
            ReferencedDataFile = singleTarget
        };
    }

    private static IcebergDataFile WritePositionDeleteParquet(
        IReadOnlyList<(string FilePath, long Pos)> sorted,
        string directory,
        IReadOnlyDictionary<int, object?>? partition,
        IReadOnlyDictionary<int, string>? partitionFieldNames,
        CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(directory);
        string path = Path.Combine(Path.GetFullPath(directory), $"pos-delete-{Guid.NewGuid():N}.parquet");
        var schema = new Schema([
            new Field("file_path", StringType.Default, nullable: false,
                new Dictionary<string, string> { ["PARQUET:field_id"] = FilePathFieldId.ToString(CultureInfo.InvariantCulture) }),
            new Field("pos", Int64Type.Default, nullable: false,
                new Dictionary<string, string> { ["PARQUET:field_id"] = PositionFieldId.ToString(CultureInfo.InvariantCulture) })
        ], null);

        var fpBuilder = new StringArray.Builder();
        var posBuilder = new Int64Array.Builder();
        posBuilder.Reserve(sorted.Count);
        foreach (var (fp, pos) in sorted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            fpBuilder.Append(fp);
            posBuilder.Append(pos);
        }

        using var batch = new RecordBatch(schema, [fpBuilder.Build(), posBuilder.Build()], sorted.Count);
        using var propsBuilder = new WriterPropertiesBuilder();
        using var props = propsBuilder.DisableDictionary().Compression(Compression.Snappy).Build();
        using var arrowBuilder = new ArrowWriterPropertiesBuilder();
        using var arrowProps = arrowBuilder.StoreSchema().UseThreads(false).Build();

        using (var fs = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None))
        {
            using var writer = new FileWriter(fs, schema, props, arrowProps, leaveOpen: true);
            writer.WriteRecordBatch(batch, batch.Length);
            writer.Close();
            fs.Flush(flushToDisk: true);
        }

        long fileSize = new FileInfo(path).Length;
        string? singleTarget = sorted.Select(s => s.FilePath).Distinct(StringComparer.Ordinal).Count() == 1
            ? sorted[0].FilePath : null;
        byte[] minPath = Encoding.UTF8.GetBytes(sorted[0].FilePath);
        byte[] maxPath = Encoding.UTF8.GetBytes(sorted[^1].FilePath);
        byte[] minPos = new byte[8];
        byte[] maxPos = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(minPos, sorted.Min(s => s.Pos));
        BinaryPrimitives.WriteInt64LittleEndian(maxPos, sorted.Max(s => s.Pos));

        return new IcebergDataFile
        {
            Content = IcebergFileContent.PositionDeletes,
            FileFormat = "PARQUET",
            FilePath = new Uri(path).AbsoluteUri,
            Partition = partition ?? new Dictionary<int, object?>().AsReadOnly(),
            PartitionFieldNames = partitionFieldNames ?? new Dictionary<int, string>().AsReadOnly(),
            RecordCount = sorted.Count,
            FileSizeInBytes = fileSize,
            ValueCounts = new Dictionary<int, long> { [FilePathFieldId] = sorted.Count, [PositionFieldId] = sorted.Count }.AsReadOnly(),
            NullValueCounts = new Dictionary<int, long> { [FilePathFieldId] = 0, [PositionFieldId] = 0 }.AsReadOnly(),
            LowerBounds = new Dictionary<int, byte[]> { [FilePathFieldId] = minPath, [PositionFieldId] = minPos }.AsReadOnly(),
            UpperBounds = new Dictionary<int, byte[]> { [FilePathFieldId] = maxPath, [PositionFieldId] = maxPos }.AsReadOnly(),
            ReferencedDataFile = singleTarget
        };
    }

    private static async Task<Dictionary<string, TargetFileInfo>> ResolveTargetDataFilesAsync(
        IcebergTable table, HashSet<string> targetPaths, CancellationToken cancellationToken)
    {
        var result = new Dictionary<string, TargetFileInfo>(StringComparer.Ordinal);
        if (table.Metadata.SelectSnapshot() is not { } current) return result;
        var reader = new IcebergManifestReader();
        await using var list = await table.Files.OpenReadAsync(current.ManifestList, cancellationToken).ConfigureAwait(false);
        await foreach (var m in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
        {
            if (m.Content != IcebergManifestContent.Data) continue;
            await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, cancellationToken).ConfigureAwait(false);
            await foreach (var e in reader.ReadLiveEntriesAsync(ms, m, cancellationToken).ConfigureAwait(false))
            {
                if (targetPaths.Contains(e.DataFile.FilePath))
                {
                    result[e.DataFile.FilePath] = new TargetFileInfo(
                        m.PartitionSpecId, e.DataFile.Partition, e.DataFile.PartitionFieldNames, e.SequenceNumber);
                }
            }
        }
        return result;
    }

    private static async Task<(bool AllPathsInTargets, HashSet<string> SeenPaths)> ReadParquetPositionDeletesIntoTargetsAsync(
        IIcebergLocalReadSession session,
        IcebergDataFile deleteFile,
        Dictionary<string, Roaring64Bitmap> targets,
        Dictionary<string, Roaring64Bitmap> existingByFile,
        Func<string, bool> acceptPath,
        CancellationToken cancellationToken)
    {
        string localPath = session.Resolve(deleteFile.FilePath, deleteFile.FileSizeInBytes, cancellationToken);
        try
        {
            using var readOptions = ArrowReaderProperties.GetDefault();
            readOptions.BatchSize = 65_536;
            readOptions.PreBuffer = false;
            using var pqReader = new FileReader(localPath, arrowProperties: readOptions);
            var identity = new IcebergFileIdentity(localPath, deleteFile.FileSizeInBytes, deleteFile.RecordCount);
            identity.Validate(pqReader);
            var pathField = pqReader.Schema.GetFieldByName("file_path");
            var posField = pqReader.Schema.GetFieldByName("pos");
            if (pathField is not { DataType: StringType or LargeStringType, IsNullable: false } ||
                posField is not { DataType: Int64Type, IsNullable: false })
                throw new InvalidDataException("Invalid Iceberg position delete schema. Expected required file_path (string) and pos (long).");
            int pathIndex = IcebergParquetFile.PhysicalColumn(pqReader, "file_path", FilePathFieldId);
            int posIndex = IcebergParquetFile.PhysicalColumn(pqReader, "pos", PositionFieldId);
            using var batches = pqReader.GetRecordBatchReader(Enumerable.Range(0, pqReader.NumRowGroups).ToArray(), [pathIndex, posIndex]);
            long records = 0;
            bool allInTargets = true;
            var seenPaths = new HashSet<string>(StringComparer.Ordinal);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                using var batch = await batches.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false);
                if (batch is null) break;
                var paths = batch.Column(0);
                var positions = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                {
                    var bytes = paths is StringArray strings ? strings.GetBytes(i) : ((LargeStringArray)paths).GetBytes(i);
                    if (paths.IsNull(i) || bytes.IsEmpty || positions.GetValue(i) is not long row || row < 0)
                        throw new InvalidDataException("Invalid Iceberg position delete path or position.");
                    string refPath = StrictUtf8.GetString(bytes);
                    seenPaths.Add(refPath);
                    if (targets.TryGetValue(refPath, out var bm) && acceptPath(refPath))
                    {
                        if (!existingByFile.TryGetValue(refPath, out var prior))
                            existingByFile[refPath] = prior = new Roaring64Bitmap();
                        prior.Add(row);
                        bm.Add(row);
                    }
                    else
                    {
                        allInTargets = false;
                    }
                }
                records = checked(records + batch.Length);
            }
            if (records != deleteFile.RecordCount)
                throw new InvalidDataException("Iceberg position delete record count differs from the manifest.");
            return (allInTargets, seenPaths);
        }
        finally { session.Release(deleteFile.FilePath); }
    }

    private sealed record TargetFileInfo(
        int SpecId,
        IReadOnlyDictionary<int, object?> Partition,
        IReadOnlyDictionary<int, string> PartitionFieldNames,
        long SequenceNumber);

    private readonly struct PartitionKey(int specId, IReadOnlyDictionary<int, object?> values) : IEquatable<PartitionKey>
    {
        public int SpecId { get; } = specId;
        private readonly IReadOnlyDictionary<int, object?> fields = values;

        public bool Equals(PartitionKey other)
        {
            if (SpecId != other.SpecId || fields.Count != other.fields.Count) return false;
            foreach (var (id, value) in fields)
                if (!other.fields.TryGetValue(id, out object? right) || !ValueEqual(value, right)) return false;
            return true;
        }

        private static bool ValueEqual(object? left, object? right) => (left, right) switch
        {
            (byte[] a, byte[] b) => a.AsSpan().SequenceEqual(b),
            (float a, float b) when a == 0 && b == 0 => float.IsNegative(a) == float.IsNegative(b),
            (double a, double b) when a == 0 && b == 0 => double.IsNegative(a) == double.IsNegative(b),
            _ => Equals(left, right)
        };

        public override bool Equals(object? obj) => obj is PartitionKey other && Equals(other);

        public override int GetHashCode()
        {
            int hash = SpecId;
            foreach (var (id, value) in fields)
            {
                var part = new HashCode();
                part.Add(id);
                if (value is byte[] bytes) part.AddBytes(bytes);
                else part.Add(value);
                hash ^= part.ToHashCode();
            }
            return hash;
        }
    }

    private static string EmptySha256(string tag) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(tag)));
}
