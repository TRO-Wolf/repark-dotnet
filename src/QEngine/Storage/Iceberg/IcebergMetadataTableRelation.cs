using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class QueryEngine
{
    public static Relation BindIcebergMetadataTable(IcebergTable table, string metadataTable,
        long? snapshotId = null, string? reference = null) =>
        IcebergMetadataTableRelation.Bind(table, metadataTable, snapshotId, reference);
}

internal static class IcebergMetadataTableRelation
{
    internal static Relation Bind(IcebergTable table, string metadataTable, long? snapshotId = null, string? reference = null)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadataTable);
        string kind = metadataTable.Trim().TrimStart('$').ToLowerInvariant();
        return kind switch
        {
            "snapshots" => BuildSnapshots(table.Metadata),
            "history" => BuildHistory(table.Metadata),
            "refs" => BuildRefs(table.Metadata),
            "files" => BuildFiles(table, snapshotId, reference, null),
            "data_files" => BuildFiles(table, snapshotId, reference, IcebergFileContent.Data),
            "delete_files" => BuildDeleteFiles(table, snapshotId, reference),
            "manifests" => BuildManifests(table, snapshotId, reference),
            "entries" => BuildEntries(table, snapshotId, reference, liveOnly: true),
            "all_entries" => BuildEntries(table, snapshotId, reference, liveOnly: false),
            "partitions" => BuildPartitions(table, snapshotId, reference),
            "metadata_log_entries" => BuildMetadataLog(table),
            _ => throw new ArgumentException($"Unknown Iceberg metadata table '{metadataTable}'.", nameof(metadataTable))
        };
    }

    private static Relation BuildSnapshots(IcebergTableMetadata metadata)
    {
        var schema = new Schema([
            new Field("committed_at", Int64Type.Default, false),
            new Field("snapshot_id", Int64Type.Default, false),
            new Field("parent_id", Int64Type.Default, true),
            new Field("operation", StringType.Default, true),
            new Field("manifest_list", StringType.Default, false),
            new Field("summary", StringType.Default, false),
            new Field("schema_id", Int32Type.Default, true),
            new Field("sequence_number", Int64Type.Default, false),
            new Field("first_row_id", Int64Type.Default, true),
            new Field("added_rows", Int64Type.Default, true)
        ], null);
        return SingleBatch(schema, ct =>
        {
            var rows = IcebergMetadataTables.Snapshots(metadata);
            if (rows.Count == 0) return null;
            return new RecordBatch(schema, [
                Int64Col(rows.Select(r => (long?)r.CommittedAtMs)),
                Int64Col(rows.Select(r => (long?)r.SnapshotId)),
                Int64Col(rows.Select(r => r.ParentId)),
                StrCol(rows.Select(r => r.Operation)),
                StrCol(rows.Select(r => (string?)r.ManifestList)),
                StrCol(rows.Select(r => (string?)r.SummaryJson)),
                Int32Col(rows.Select(r => r.SchemaId)),
                Int64Col(rows.Select(r => (long?)r.SequenceNumber)),
                Int64Col(rows.Select(r => r.FirstRowId)),
                Int64Col(rows.Select(r => r.AddedRows))
            ], rows.Count);
        });
    }

    private static Relation BuildHistory(IcebergTableMetadata metadata)
    {
        var schema = new Schema([
            new Field("made_current_at", Int64Type.Default, false),
            new Field("snapshot_id", Int64Type.Default, false),
            new Field("parent_id", Int64Type.Default, true),
            new Field("is_current_ancestor", BooleanType.Default, false)
        ], null);
        return SingleBatch(schema, ct =>
        {
            var rows = IcebergMetadataTables.History(metadata);
            if (rows.Count == 0) return null;
            return new RecordBatch(schema, [
                Int64Col(rows.Select(r => (long?)r.MadeCurrentAtMs)),
                Int64Col(rows.Select(r => (long?)r.SnapshotId)),
                Int64Col(rows.Select(r => r.ParentId)),
                BoolCol(rows.Select(r => r.IsCurrentAncestor))
            ], rows.Count);
        });
    }

    private static Relation BuildRefs(IcebergTableMetadata metadata)
    {
        var schema = new Schema([
            new Field("name", StringType.Default, false),
            new Field("type", StringType.Default, false),
            new Field("snapshot_id", Int64Type.Default, false),
            new Field("max_reference_age_in_ms", Int64Type.Default, true),
            new Field("min_snapshots_to_keep", Int32Type.Default, true),
            new Field("max_snapshot_age_in_ms", Int64Type.Default, true)
        ], null);
        return SingleBatch(schema, ct =>
        {
            var rows = IcebergMetadataTables.Refs(metadata);
            if (rows.Count == 0) return null;
            return new RecordBatch(schema, [
                StrCol(rows.Select(r => (string?)r.Name)),
                StrCol(rows.Select(r => (string?)r.Type)),
                Int64Col(rows.Select(r => (long?)r.SnapshotId)),
                Int64Col(rows.Select(r => r.MaxReferenceAgeInMs)),
                Int32Col(rows.Select(r => r.MinSnapshotsToKeep)),
                Int64Col(rows.Select(r => r.MaxSnapshotAgeInMs))
            ], rows.Count);
        });
    }

    private static readonly Schema FilesSchema = new([
        new Field("content", Int32Type.Default, false),
        new Field("file_path", StringType.Default, false),
        new Field("file_format", StringType.Default, false),
        new Field("spec_id", Int32Type.Default, false),
        new Field("partition", StringType.Default, false),
        new Field("record_count", Int64Type.Default, false),
        new Field("file_size_in_bytes", Int64Type.Default, false),
        new Field("referenced_data_file", StringType.Default, true),
        new Field("content_offset", Int64Type.Default, true),
        new Field("content_size_in_bytes", Int64Type.Default, true),
        new Field("first_row_id", Int64Type.Default, true)
    ], null);

    private static Relation BuildFiles(IcebergTable table, long? snapshotId, string? reference, IcebergFileContent? filter) =>
        SingleBatch(FilesSchema, ct =>
        {
            var rows = IcebergMetadataTables.FilesAsync(table, snapshotId, reference, filter, ct).GetAwaiter().GetResult();
            return PackFileRows(rows);
        });

    private static Relation BuildDeleteFiles(IcebergTable table, long? snapshotId, string? reference) =>
        SingleBatch(FilesSchema, ct =>
        {
            var all = IcebergMetadataTables.FilesAsync(table, snapshotId, reference, null, ct).GetAwaiter().GetResult();
            var rows = all.Where(r => r.Content != (int)IcebergFileContent.Data).ToArray();
            return PackFileRows(rows);
        });

    private static RecordBatch? PackFileRows(IReadOnlyList<IcebergFileRow> rows)
    {
        if (rows.Count == 0) return null;
        return new RecordBatch(FilesSchema, [
            Int32Col(rows.Select(r => (int?)r.Content)),
            StrCol(rows.Select(r => (string?)r.FilePath)),
            StrCol(rows.Select(r => (string?)r.FileFormat)),
            Int32Col(rows.Select(r => (int?)r.SpecId)),
            StrCol(rows.Select(r => (string?)r.PartitionJson)),
            Int64Col(rows.Select(r => (long?)r.RecordCount)),
            Int64Col(rows.Select(r => (long?)r.FileSizeInBytes)),
            StrCol(rows.Select(r => r.ReferencedDataFile)),
            Int64Col(rows.Select(r => r.ContentOffset)),
            Int64Col(rows.Select(r => r.ContentSizeInBytes)),
            Int64Col(rows.Select(r => r.FirstRowId))
        ], rows.Count);
    }

    private static Relation BuildManifests(IcebergTable table, long? snapshotId, string? reference)
    {
        var schema = new Schema([
            new Field("content", Int32Type.Default, false),
            new Field("path", StringType.Default, false),
            new Field("length", Int64Type.Default, false),
            new Field("partition_spec_id", Int32Type.Default, false),
            new Field("added_snapshot_id", Int64Type.Default, false),
            new Field("added_data_files_count", Int32Type.Default, false),
            new Field("existing_data_files_count", Int32Type.Default, false),
            new Field("deleted_data_files_count", Int32Type.Default, false),
            new Field("added_delete_files_count", Int32Type.Default, false),
            new Field("existing_delete_files_count", Int32Type.Default, false),
            new Field("deleted_delete_files_count", Int32Type.Default, false),
            new Field("sequence_number", Int64Type.Default, false),
            new Field("min_sequence_number", Int64Type.Default, false),
            new Field("first_row_id", Int64Type.Default, true)
        ], null);
        return SingleBatch(schema, ct =>
        {
            var rows = IcebergMetadataTables.ManifestsAsync(table, snapshotId, reference, ct).GetAwaiter().GetResult();
            if (rows.Count == 0) return null;
            return new RecordBatch(schema, [
                Int32Col(rows.Select(r => (int?)r.Content)),
                StrCol(rows.Select(r => (string?)r.Path)),
                Int64Col(rows.Select(r => (long?)r.Length)),
                Int32Col(rows.Select(r => (int?)r.PartitionSpecId)),
                Int64Col(rows.Select(r => (long?)r.AddedSnapshotId)),
                Int32Col(rows.Select(r => (int?)r.AddedDataFilesCount)),
                Int32Col(rows.Select(r => (int?)r.ExistingDataFilesCount)),
                Int32Col(rows.Select(r => (int?)r.DeletedDataFilesCount)),
                Int32Col(rows.Select(r => (int?)r.AddedDeleteFilesCount)),
                Int32Col(rows.Select(r => (int?)r.ExistingDeleteFilesCount)),
                Int32Col(rows.Select(r => (int?)r.DeletedDeleteFilesCount)),
                Int64Col(rows.Select(r => (long?)r.SequenceNumber)),
                Int64Col(rows.Select(r => (long?)r.MinSequenceNumber)),
                Int64Col(rows.Select(r => r.FirstRowId))
            ], rows.Count);
        });
    }

    private static Relation BuildEntries(IcebergTable table, long? snapshotId, string? reference, bool liveOnly)
    {
        var schema = new Schema([
            new Field("status", Int32Type.Default, false),
            new Field("snapshot_id", Int64Type.Default, false),
            new Field("sequence_number", Int64Type.Default, false),
            new Field("file_sequence_number", Int64Type.Default, false),
            new Field("content", Int32Type.Default, false),
            new Field("file_path", StringType.Default, false),
            new Field("file_format", StringType.Default, false),
            new Field("spec_id", Int32Type.Default, false),
            new Field("record_count", Int64Type.Default, false),
            new Field("file_size_in_bytes", Int64Type.Default, false),
            new Field("first_row_id", Int64Type.Default, true)
        ], null);
        return SingleBatch(schema, ct =>
        {
            var rows = IcebergMetadataTables.EntriesAsync(table, snapshotId, reference, liveOnly, ct).GetAwaiter().GetResult();
            if (rows.Count == 0) return null;
            return new RecordBatch(schema, [
                Int32Col(rows.Select(r => (int?)r.Status)),
                Int64Col(rows.Select(r => (long?)r.SnapshotId)),
                Int64Col(rows.Select(r => (long?)r.SequenceNumber)),
                Int64Col(rows.Select(r => (long?)r.FileSequenceNumber)),
                Int32Col(rows.Select(r => (int?)r.Content)),
                StrCol(rows.Select(r => (string?)r.FilePath)),
                StrCol(rows.Select(r => (string?)r.FileFormat)),
                Int32Col(rows.Select(r => (int?)r.SpecId)),
                Int64Col(rows.Select(r => (long?)r.RecordCount)),
                Int64Col(rows.Select(r => (long?)r.FileSizeInBytes)),
                Int64Col(rows.Select(r => r.FirstRowId))
            ], rows.Count);
        });
    }

    private static Relation BuildPartitions(IcebergTable table, long? snapshotId, string? reference)
    {
        var schema = new Schema([
            new Field("spec_id", Int32Type.Default, false),
            new Field("partition", StringType.Default, false),
            new Field("record_count", Int64Type.Default, false),
            new Field("file_count", Int32Type.Default, false),
            new Field("total_data_file_size_in_bytes", Int64Type.Default, false),
            new Field("position_delete_record_count", Int64Type.Default, false),
            new Field("position_delete_file_count", Int32Type.Default, false),
            new Field("equality_delete_record_count", Int64Type.Default, false),
            new Field("equality_delete_file_count", Int32Type.Default, false),
            new Field("last_updated_at", Int64Type.Default, true),
            new Field("last_updated_snapshot_id", Int64Type.Default, true)
        ], null);
        return SingleBatch(schema, ct =>
        {
            var rows = IcebergMetadataTables.PartitionsAsync(table, snapshotId, reference, ct).GetAwaiter().GetResult();
            if (rows.Count == 0) return null;
            return new RecordBatch(schema, [
                Int32Col(rows.Select(r => (int?)r.SpecId)),
                StrCol(rows.Select(r => (string?)r.PartitionJson)),
                Int64Col(rows.Select(r => (long?)r.RecordCount)),
                Int32Col(rows.Select(r => (int?)r.FileCount)),
                Int64Col(rows.Select(r => (long?)r.TotalDataFileSizeInBytes)),
                Int64Col(rows.Select(r => (long?)r.PositionDeleteRecordCount)),
                Int32Col(rows.Select(r => (int?)r.PositionDeleteFileCount)),
                Int64Col(rows.Select(r => (long?)r.EqualityDeleteRecordCount)),
                Int32Col(rows.Select(r => (int?)r.EqualityDeleteFileCount)),
                Int64Col(rows.Select(r => r.LastUpdatedAtMs)),
                Int64Col(rows.Select(r => r.LastUpdatedSnapshotId))
            ], rows.Count);
        });
    }

    private static Relation BuildMetadataLog(IcebergTable table)
    {
        var schema = new Schema([
            new Field("timestamp", Int64Type.Default, false),
            new Field("file", StringType.Default, false),
            new Field("latest_snapshot_id", Int64Type.Default, true),
            new Field("latest_schema_id", Int32Type.Default, true),
            new Field("latest_sequence_number", Int64Type.Default, true)
        ], null);
        return SingleBatch(schema, ct =>
        {
            var rows = IcebergMetadataTables.MetadataLogEntriesAsync(table, ct).GetAwaiter().GetResult();
            if (rows.Count == 0) return null;
            return new RecordBatch(schema, [
                Int64Col(rows.Select(r => (long?)r.TimestampMs)),
                StrCol(rows.Select(r => (string?)r.File)),
                Int64Col(rows.Select(r => r.LatestSnapshotId)),
                Int32Col(rows.Select(r => r.LatestSchemaId)),
                Int64Col(rows.Select(r => r.LatestSequenceNumber))
            ], rows.Count);
        });
    }

    private static Relation SingleBatch(Schema schema, Func<CancellationToken, RecordBatch?> build) =>
        new(schema, ct =>
        {
            ct.ThrowIfCancellationRequested();
            var batch = build(ct);
            return batch is null ? [] : [batch];
        });

    private static Int64Array Int64Col(IEnumerable<long?> values)
    {
        var b = new Int64Array.Builder();
        foreach (var v in values) if (v.HasValue) b.Append(v.Value); else b.AppendNull();
        return b.Build();
    }

    private static Int32Array Int32Col(IEnumerable<int?> values)
    {
        var b = new Int32Array.Builder();
        foreach (var v in values) if (v.HasValue) b.Append(v.Value); else b.AppendNull();
        return b.Build();
    }

    private static BooleanArray BoolCol(IEnumerable<bool> values)
    {
        var b = new BooleanArray.Builder();
        foreach (var v in values) b.Append(v);
        return b.Build();
    }

    private static StringArray StrCol(IEnumerable<string?> values)
    {
        var b = new StringArray.Builder();
        foreach (var v in values) if (v is not null) b.Append(v); else b.AppendNull();
        return b.Build();
    }
}
