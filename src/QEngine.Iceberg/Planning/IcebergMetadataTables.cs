using System.Net.Http;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed record IcebergSnapshotRow(
    long CommittedAtMs,
    long SnapshotId,
    long? ParentId,
    string? Operation,
    string ManifestList,
    string SummaryJson,
    int? SchemaId,
    long SequenceNumber,
    long? FirstRowId,
    long? AddedRows);

public sealed record IcebergHistoryRow(
    long MadeCurrentAtMs,
    long SnapshotId,
    long? ParentId,
    bool IsCurrentAncestor);

public sealed record IcebergRefRow(
    string Name,
    string Type,
    long SnapshotId,
    long? MaxReferenceAgeInMs,
    int? MinSnapshotsToKeep,
    long? MaxSnapshotAgeInMs);

public sealed record IcebergFileRow(
    int Content,
    string FilePath,
    string FileFormat,
    int SpecId,
    string PartitionJson,
    long RecordCount,
    long FileSizeInBytes,
    string? ReferencedDataFile,
    long? ContentOffset,
    long? ContentSizeInBytes,
    long? FirstRowId);

public sealed record IcebergManifestRow(
    int Content,
    string Path,
    long Length,
    int PartitionSpecId,
    long AddedSnapshotId,
    int AddedDataFilesCount,
    int ExistingDataFilesCount,
    int DeletedDataFilesCount,
    int AddedDeleteFilesCount,
    int ExistingDeleteFilesCount,
    int DeletedDeleteFilesCount,
    long SequenceNumber,
    long MinSequenceNumber,
    long? FirstRowId);

public sealed record IcebergEntryRow(
    int Status,
    long SnapshotId,
    long SequenceNumber,
    long FileSequenceNumber,
    int Content,
    string FilePath,
    string FileFormat,
    int SpecId,
    long RecordCount,
    long FileSizeInBytes,
    long? FirstRowId);

public sealed record IcebergPartitionRow(
    int SpecId,
    string PartitionJson,
    long RecordCount,
    int FileCount,
    long TotalDataFileSizeInBytes,
    long PositionDeleteRecordCount,
    int PositionDeleteFileCount,
    long EqualityDeleteRecordCount,
    int EqualityDeleteFileCount,
    long? LastUpdatedAtMs,
    long? LastUpdatedSnapshotId);

public sealed record IcebergMetadataLogRow(
    long TimestampMs,
    string File,
    long? LatestSnapshotId,
    int? LatestSchemaId,
    long? LatestSequenceNumber);

public static class IcebergMetadataTables
{
    public static IReadOnlyList<IcebergSnapshotRow> Snapshots(IcebergTableMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        return metadata.Snapshots.Select(s => new IcebergSnapshotRow(
            s.TimestampMs, s.SnapshotId, s.ParentSnapshotId,
            s.Summary.TryGetValue("operation", out var op) ? op : null,
            s.ManifestList, JsonSerializer.Serialize(s.Summary),
            s.SchemaId, s.SequenceNumber, s.FirstRowId, s.AddedRows)).ToArray();
    }

    public static IReadOnlyList<IcebergHistoryRow> History(IcebergTableMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        var byId = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        var ancestors = new HashSet<long>();
        long? cursor = metadata.CurrentSnapshotId;
        while (cursor.HasValue && ancestors.Add(cursor.Value) && byId.TryGetValue(cursor.Value, out var s))
            cursor = s.ParentSnapshotId;

        return metadata.SnapshotLog.Select(entry =>
        {
            long? parentId = byId.TryGetValue(entry.SnapshotId, out var snap) ? snap.ParentSnapshotId : null;
            return new IcebergHistoryRow(entry.TimestampMs, entry.SnapshotId, parentId, ancestors.Contains(entry.SnapshotId));
        }).ToArray();
    }

    public static IReadOnlyList<IcebergRefRow> Refs(IcebergTableMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        var rows = new List<IcebergRefRow>(metadata.References.Count + 1);
        foreach (var (name, r) in metadata.References.OrderBy(p => p.Key, StringComparer.Ordinal))
            rows.Add(new IcebergRefRow(name, r.Type, r.SnapshotId, r.MaxRefAgeMs, r.MinSnapshotsToKeep, r.MaxSnapshotAgeMs));
        if (!metadata.References.ContainsKey("main") && metadata.CurrentSnapshotId is long currentId)
            rows.Add(new IcebergRefRow("main", "branch", currentId, null, null, null));
        return rows;
    }

    public static async Task<IReadOnlyList<IcebergManifestRow>> ManifestsAsync(IcebergTable table,
        long? snapshotId = null, string? reference = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        var snapshot = table.Metadata.SelectSnapshot(snapshotId, reference);
        if (snapshot is null) return [];
        var reader = new IcebergManifestReader();
        var rows = new List<IcebergManifestRow>();
        await using var stream = await table.Files.OpenReadAsync(snapshot.ManifestList, cancellationToken).ConfigureAwait(false);
        await foreach (var m in reader.ReadManifestListAsync(stream, cancellationToken).ConfigureAwait(false))
        {
            bool isData = m.Content == IcebergManifestContent.Data;
            rows.Add(new IcebergManifestRow(
                (int)m.Content, m.ManifestPath, m.ManifestLength, m.PartitionSpecId, m.AddedSnapshotId,
                isData ? m.AddedFilesCount ?? 0 : 0, isData ? m.ExistingFilesCount ?? 0 : 0, isData ? m.DeletedFilesCount ?? 0 : 0,
                isData ? 0 : m.AddedFilesCount ?? 0, isData ? 0 : m.ExistingFilesCount ?? 0, isData ? 0 : m.DeletedFilesCount ?? 0,
                m.SequenceNumber, m.MinSequenceNumber, m.FirstRowId));
        }
        return rows;
    }

    public static async Task<IReadOnlyList<IcebergEntryRow>> EntriesAsync(IcebergTable table,
        long? snapshotId = null, string? reference = null, bool liveOnly = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        var snapshot = table.Metadata.SelectSnapshot(snapshotId, reference);
        if (snapshot is null) return [];
        var reader = new IcebergManifestReader();
        var rows = new List<IcebergEntryRow>();
        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, cancellationToken).ConfigureAwait(false);
        await foreach (var m in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
        {
            await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, cancellationToken).ConfigureAwait(false);
            var stream = liveOnly
                ? reader.ReadLiveEntriesAsync(ms, m, cancellationToken)
                : reader.ReadManifestAsync(ms, m, cancellationToken);
            await foreach (var e in stream.ConfigureAwait(false))
            {
                rows.Add(new IcebergEntryRow(
                    (int)e.Status, e.SnapshotId, e.SequenceNumber, e.FileSequenceNumber,
                    (int)e.DataFile.Content, e.DataFile.FilePath, e.DataFile.FileFormat, m.PartitionSpecId,
                    e.DataFile.RecordCount, e.DataFile.FileSizeInBytes, e.FirstRowId ?? e.DataFile.FirstRowId));
            }
        }
        return rows;
    }

    public static Task<IReadOnlyList<IcebergFileRow>> FilesAsync(IcebergTable table,
        long? snapshotId = null, string? reference = null, IcebergFileContent? contentFilter = null,
        CancellationToken cancellationToken = default)
    {
        IcebergManifestContent? manifestFilter = contentFilter switch
        {
            IcebergFileContent.Data => IcebergManifestContent.Data,
            IcebergFileContent.PositionDeletes or IcebergFileContent.EqualityDeletes => IcebergManifestContent.Deletes,
            _ => null
        };
        return FilesCoreAsync(table, snapshotId, reference, manifestFilter, contentFilter, cancellationToken);
    }

    public static Task<IReadOnlyList<IcebergFileRow>> FilesAsync(IcebergTable table,
        long? snapshotId, string? reference, IcebergManifestContent contentFilter,
        CancellationToken cancellationToken = default) =>
        FilesCoreAsync(table, snapshotId, reference, contentFilter, null, cancellationToken);

    private static async Task<IReadOnlyList<IcebergFileRow>> FilesCoreAsync(IcebergTable table,
        long? snapshotId, string? reference, IcebergManifestContent? manifestFilter, IcebergFileContent? fileFilter,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(table);
        var snapshot = table.Metadata.SelectSnapshot(snapshotId, reference);
        if (snapshot is null) return [];
        var reader = new IcebergManifestReader();
        var rows = new List<IcebergFileRow>();
        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, cancellationToken).ConfigureAwait(false);
        await foreach (var m in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
        {
            if (manifestFilter.HasValue && m.Content != manifestFilter.Value) continue;
            await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, cancellationToken).ConfigureAwait(false);
            await foreach (var e in reader.ReadLiveEntriesAsync(ms, m, cancellationToken).ConfigureAwait(false))
            {
                if (fileFilter.HasValue && e.DataFile.Content != fileFilter.Value) continue;
                var f = e.DataFile;
                rows.Add(new IcebergFileRow(
                    (int)f.Content, f.FilePath, f.FileFormat, m.PartitionSpecId,
                    SerializePartition(f), f.RecordCount, f.FileSizeInBytes,
                    f.ReferencedDataFile, f.ContentOffset, f.ContentSizeInBytes, e.FirstRowId ?? f.FirstRowId));
            }
        }
        return rows;
    }

    public static async Task<IReadOnlyList<IcebergPartitionRow>> PartitionsAsync(IcebergTable table,
        long? snapshotId = null, string? reference = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        var snapshot = table.Metadata.SelectSnapshot(snapshotId, reference);
        if (snapshot is null) return [];
        var snapTimes = table.Metadata.Snapshots.ToDictionary(s => s.SnapshotId, s => s.TimestampMs);
        var groups = new Dictionary<(int SpecId, string Partition), PartitionAccumulator>();
        var reader = new IcebergManifestReader();
        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, cancellationToken).ConfigureAwait(false);
        await foreach (var m in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
        {
            await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, cancellationToken).ConfigureAwait(false);
            await foreach (var e in reader.ReadLiveEntriesAsync(ms, m, cancellationToken).ConfigureAwait(false))
            {
                string partJson = SerializePartition(e.DataFile);
                var key = (m.PartitionSpecId, partJson);
                if (!groups.TryGetValue(key, out var acc))
                    groups[key] = acc = new PartitionAccumulator();
                long? ts = snapTimes.TryGetValue(e.SnapshotId, out var t) ? t : null;
                acc.Observe(e.DataFile, e.SnapshotId, ts);
            }
        }
        return groups.OrderBy(g => g.Key.SpecId).ThenBy(g => g.Key.Partition, StringComparer.Ordinal)
            .Select(g => g.Value.Freeze(g.Key.SpecId, g.Key.Partition)).ToArray();
    }

    public static async Task<IReadOnlyList<IcebergMetadataLogRow>> MetadataLogEntriesAsync(IcebergTable table,
        CancellationToken cancellationToken = default, int maxLogEntries = 1000)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLogEntries);
        var log = table.Metadata.MetadataLog;
        int firstLoaded = Math.Max(0, log.Count - maxLogEntries);
        var rows = new List<IcebergMetadataLogRow>(log.Count + 1);
        for (int i = 0; i < log.Count; i++)
        {
            var entry = log[i];
            long? snapId = null;
            int? schemaId = null;
            long? seq = null;
            if (i >= firstLoaded)
            {
                try
                {
                    var prior = await IcebergTable.LoadAsync(table.Files, entry.MetadataFile, cancellationToken: cancellationToken).ConfigureAwait(false);
                    snapId = prior.Metadata.CurrentSnapshotId;
                    schemaId = prior.Metadata.CurrentSchemaId;
                    seq = prior.Metadata.LastSequenceNumber;
                }
                catch (Exception ex) when (ex is IOException or InvalidDataException or UnauthorizedAccessException or HttpRequestException)
                {
                }
            }
            rows.Add(new IcebergMetadataLogRow(entry.TimestampMs, entry.MetadataFile, snapId, schemaId, seq));
        }
        rows.Add(new IcebergMetadataLogRow(table.Metadata.LastUpdatedMs, table.MetadataLocation,
            table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, table.Metadata.LastSequenceNumber));
        return rows;
    }

    private static string SerializePartition(IcebergDataFile file)
    {
        if (file.Partition.Count == 0) return "{}";
        var dict = new SortedDictionary<string, object?>(StringComparer.Ordinal);
        foreach (var (id, value) in file.Partition)
        {
            string key = file.PartitionFieldNames.TryGetValue(id, out var name) ? name : id.ToString(System.Globalization.CultureInfo.InvariantCulture);
            dict[key] = value is byte[] bytes ? Convert.ToBase64String(bytes) : value is IcebergDecimal dec ? dec.ToString() : value;
        }
        return JsonSerializer.Serialize(dict);
    }

    private sealed class PartitionAccumulator
    {
        private long recordCount, dataBytes, posDelRecords, eqDelRecords;
        private int fileCount, posDelFiles, eqDelFiles;
        private long? lastUpdatedAtMs, lastUpdatedSnapshotId;

        public void Observe(IcebergDataFile file, long snapshotId, long? timestampMs)
        {
            checked
            {
                switch (file.Content)
                {
                    case IcebergFileContent.Data:
                        fileCount++;
                        recordCount += file.RecordCount;
                        dataBytes += file.FileSizeInBytes;
                        break;
                    case IcebergFileContent.PositionDeletes:
                        posDelFiles++;
                        posDelRecords += file.RecordCount;
                        break;
                    case IcebergFileContent.EqualityDeletes:
                        eqDelFiles++;
                        eqDelRecords += file.RecordCount;
                        break;
                }
            }
            if (timestampMs.HasValue && (!lastUpdatedAtMs.HasValue || timestampMs.Value >= lastUpdatedAtMs.Value))
            {
                lastUpdatedAtMs = timestampMs;
                lastUpdatedSnapshotId = snapshotId;
            }
        }

        public IcebergPartitionRow Freeze(int specId, string partitionJson) =>
            new(specId, partitionJson, recordCount, fileCount, dataBytes,
                posDelRecords, posDelFiles, eqDelRecords, eqDelFiles, lastUpdatedAtMs, lastUpdatedSnapshotId);
    }
}
