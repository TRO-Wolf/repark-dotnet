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
        posBuilder.Reserve(sorted.Length);
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] lenBuf = new byte[8];
        foreach (var (fp, pos) in sorted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            fpBuilder.Append(fp);
            posBuilder.Append(pos);
            byte[] utf8 = Encoding.UTF8.GetBytes(fp);
            BinaryPrimitives.WriteInt32LittleEndian(lenBuf, utf8.Length);
            digest.AppendData(lenBuf.AsSpan(0, 4));
            digest.AppendData(utf8);
            BinaryPrimitives.WriteInt64LittleEndian(lenBuf, pos);
            digest.AppendData(lenBuf);
        }

        using var batch = new RecordBatch(schema, [fpBuilder.Build(), posBuilder.Build()], sorted.Length);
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

        var dataFile = new IcebergDataFile
        {
            Content = IcebergFileContent.PositionDeletes,
            FileFormat = "PARQUET",
            FilePath = new Uri(path).AbsoluteUri,
            Partition = partition ?? new Dictionary<int, object?>().AsReadOnly(),
            PartitionFieldNames = partitionFieldNames ?? new Dictionary<int, string>().AsReadOnly(),
            RecordCount = sorted.Length,
            FileSizeInBytes = fileSize,
            ValueCounts = new Dictionary<int, long> { [FilePathFieldId] = sorted.Length, [PositionFieldId] = sorted.Length }.AsReadOnly(),
            NullValueCounts = new Dictionary<int, long> { [FilePathFieldId] = 0, [PositionFieldId] = 0 }.AsReadOnly(),
            LowerBounds = new Dictionary<int, byte[]> { [FilePathFieldId] = minPath, [PositionFieldId] = minPos }.AsReadOnly(),
            UpperBounds = new Dictionary<int, byte[]> { [FilePathFieldId] = maxPath, [PositionFieldId] = maxPos }.AsReadOnly(),
            ReferencedDataFile = singleTarget
        };

        return new IcebergStagedDeletes([dataFile], Convert.ToHexStringLower(digest.GetHashAndReset()));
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
        if (equalityFieldIds.Count == 0)
            throw new ArgumentException("Equality deletes require at least one equality field ID.", nameof(equalityFieldIds));
        if (equalityFieldIds.Distinct().Count() != equalityFieldIds.Count)
            throw new ArgumentException("Duplicate equality field IDs.", nameof(equalityFieldIds));

        var eqFields = new List<IcebergNestedField>(equalityFieldIds.Count);
        foreach (int id in equalityFieldIds)
        {
            var field = tableSchema.FindField(id) ?? throw new ArgumentException($"Unknown Iceberg field ID {id}.", nameof(equalityFieldIds));
            if (field.Type is not IcebergPrimitiveType)
                throw new NotSupportedException($"Equality delete field '{field.Name}' must have a primitive type.");
            eqFields.Add(field);
        }

        // Build a synthetic IcebergSchema containing only the equality columns so IcebergDataWriter writes exact field IDs and metrics.
        var eqJson = new System.Text.Json.Nodes.JsonObject
        {
            ["format-version"] = 2,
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
        var eqSchema = IcebergTableMetadata.Parse(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(eqJson)).CurrentSchema;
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

    /// <summary>Merge new deleted row positions with any existing live DVs and write a single v3 Puffin DV file.</summary>
    public static async Task<IcebergStagedDeletes> WriteDeletionVectorsAsync(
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
            return new IcebergStagedDeletes([], EmptySha256("dv-empty"));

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
        if (targets.Count == 0)
            return new IcebergStagedDeletes([], EmptySha256("dv-empty"));

        // Merge with existing live DVs for the same data files to preserve v3 single-DV-per-data-file invariant.
        var replaced = new HashSet<string>(StringComparer.Ordinal);
        if (table.Metadata.SelectSnapshot() is { } current)
        {
            var reader = new IcebergManifestReader();
            await using var list = await table.Files.OpenReadAsync(current.ManifestList, cancellationToken).ConfigureAwait(false);
            await foreach (var m in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
            {
                if (m.Content != IcebergManifestContent.Deletes) continue;
                await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, cancellationToken).ConfigureAwait(false);
                await foreach (var e in reader.ReadLiveEntriesAsync(ms, m, cancellationToken).ConfigureAwait(false))
                {
                    var df = e.DataFile;
                    if (!df.IsDeletionVector || df.ReferencedDataFile is null || !targets.TryGetValue(df.ReferencedDataFile, out var merged))
                        continue;
                    var existing = await IcebergDeletionVector.ReadSliceAsync(table.Files, df.FilePath,
                        df.ContentOffset!.Value, df.ContentSizeInBytes!.Value, cancellationToken: cancellationToken).ConfigureAwait(false);
                    foreach (long pos in existing.EnumeratePositions()) merged.Add(pos);
                    replaced.Add(df.ReferencedDataFile);
                }
            }
        }

        Directory.CreateDirectory(directory);
        string puffinPath = Path.Combine(Path.GetFullPath(directory), $"dv-{Guid.NewGuid():N}.puffin");
        string puffinUri = new Uri(puffinPath).AbsoluteUri;
        var entries = targets.OrderBy(kv => kv.Key, StringComparer.Ordinal)
            .Select(kv => new IcebergDeletionVectorInput(kv.Key, kv.Value))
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
        return new IcebergStagedDeletes(dvFiles, Convert.ToHexStringLower(digest.GetHashAndReset()),
            replaced.Count > 0 ? replaced : null);
    }

    private static string EmptySha256(string tag) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(tag)));
}
