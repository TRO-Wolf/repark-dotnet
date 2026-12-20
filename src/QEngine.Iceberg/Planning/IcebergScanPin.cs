namespace QEngine.Iceberg;

/// <summary>Compact immutable input to a scan. The caller provides the authorized FileIO separately.</summary>
public sealed record IcebergScanPin(string MetadataLocation, string MetadataSha256, string TableUuid,
    long? SnapshotId, int SchemaId)
{
    public static IcebergScanPin Create(IcebergTable table, long? snapshotId = null, string? reference = null,
        long? asOfTimestampMs = null, string? referenceType = null)
    {
        var metadata = table.Metadata;
        var snapshot = metadata.SelectSnapshot(snapshotId, reference, asOfTimestampMs);
        var resolvedType = reference is null ? null : metadata.References[reference].Type;
        if (referenceType is not null && (reference is null || referenceType != resolvedType))
            throw new ArgumentException("Requested reference kind does not match the Iceberg reference.");
        bool historicalSchema = snapshotId.HasValue || asOfTimestampMs.HasValue || resolvedType == "tag";
        int schema = historicalSchema && snapshot?.SchemaId is int id ? id : metadata.CurrentSchemaId;
        return new(table.MetadataLocation, table.MetadataSha256, metadata.TableUuid, snapshot?.SnapshotId, schema);
    }

    public async ValueTask<IcebergTable> ReopenAsync(IIcebergFileIO files, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(MetadataSha256);
        var table = await IcebergTable.LoadAsync(files, MetadataLocation, MetadataSha256, cancellationToken).ConfigureAwait(false);
        VerifyTable(table);
        return table;
    }

    internal void VerifyTable(IcebergTable table)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentException.ThrowIfNullOrWhiteSpace(MetadataSha256);
        if (!string.Equals(table.MetadataLocation, MetadataLocation, StringComparison.Ordinal) ||
            !string.Equals(table.MetadataSha256, MetadataSha256, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("Iceberg metadata changed after the table was pinned.");
        var meta = table.Metadata;
        if (meta.TableUuid != TableUuid || meta.SelectSnapshot(SnapshotId)?.SnapshotId != SnapshotId ||
            (SchemaId != meta.CurrentSchemaId && SchemaId != meta.SelectSnapshot(SnapshotId)?.SchemaId))
            throw new InvalidDataException("Iceberg scan pin does not match the table revision.");
    }
}
