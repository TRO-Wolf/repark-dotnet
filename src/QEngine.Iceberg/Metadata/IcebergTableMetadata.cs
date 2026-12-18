using System.Text.Json;

namespace QEngine.Iceberg;

/// <summary>A validated, immutable v2/v3 table metadata document. Parsing never accesses table storage.</summary>
public sealed partial class IcebergTableMetadata
{
    /// <summary>Maximum uncompressed JSON document size accepted by <see cref="Parse"/>.</summary>
    public const int MaxJsonBytes = 16 * 1024 * 1024;
    public const int MaxJsonDepth = 64;
    public const int MaxCollectionItems = 100_000;

    private readonly Dictionary<long, IcebergSnapshot> _snapshotsById;

    public int FormatVersion { get; }
    public string TableUuid { get; }
    public string Location { get; }
    public long LastSequenceNumber { get; }
    public long NextRowId { get; }
    public long LastUpdatedMs { get; }
    public int LastColumnId { get; }
    public int CurrentSchemaId { get; }
    public IcebergSchema CurrentSchema { get; }
    public IReadOnlyList<IcebergSchema> Schemas { get; }
    public int DefaultSpecId { get; }
    public int LastPartitionId { get; }
    public IReadOnlyList<IcebergPartitionSpec> PartitionSpecs { get; }
    public int DefaultSortOrderId { get; }
    public IReadOnlyList<IcebergSortOrder> SortOrders { get; }
    public IReadOnlyDictionary<string, string> Properties { get; }
    public long? CurrentSnapshotId { get; }
    public IReadOnlyList<IcebergSnapshot> Snapshots { get; }
    public IReadOnlyDictionary<string, IcebergSnapshotReference> References { get; }
    public IReadOnlyList<IcebergSnapshotLogEntry> SnapshotLog { get; }
    public IReadOnlyList<IcebergMetadataLogEntry> MetadataLog { get; }
    public IReadOnlyList<IcebergStatisticsFile> Statistics { get; }
    public IReadOnlyList<IcebergPartitionStatisticsFile> PartitionStatistics { get; }
    public IReadOnlyList<IcebergNameMapping> NameMapping { get; }
    public IReadOnlyList<IcebergEncryptionKey> EncryptionKeys { get; }

    /// <summary>
    /// An owned JSON tree including every extension field at every level. Future metadata writers must
    /// preserve unknown fields when updating supported metadata. It remains valid after Parse returns.
    /// </summary>
    public JsonElement RawJson { get; }

    /// <summary>Parse uncompressed metadata JSON, rejecting malformed data and unsupported format versions.</summary>
    /// <exception cref="InvalidDataException">The document is malformed or inconsistent.</exception>
    /// <exception cref="NotSupportedException">The document requires an unsupported format or type.</exception>
    public static IcebergTableMetadata Parse(ReadOnlyMemory<byte> json) => Parse(json, inspectionOnly: false);

    internal static IcebergTableMetadata Parse(ReadOnlyMemory<byte> json, bool inspectionOnly)
    {
        if (json.Length > MaxJsonBytes)
            throw new InvalidDataException($"Iceberg metadata exceeds the {MaxJsonBytes} byte limit.");
        try
        {
            using var document = JsonDocument.Parse(json, new JsonDocumentOptions { MaxDepth = MaxJsonDepth });
            MetadataJson.ValidateTree(document.RootElement);
            return new IcebergTableMetadata(document.RootElement.Clone(), inspectionOnly);
        }
        catch (JsonException ex)
        {
            throw new InvalidDataException("Invalid Iceberg metadata JSON.", ex);
        }
    }

    /// <summary>
    /// Select the current snapshot, an exact retained ID, an exact branch/tag name, or a point in the
    /// main branch's snapshot log. A timestamp follows rollback history and excludes staged snapshots.
    /// Missing or expired selections fail explicitly; only an empty current table returns null.
    /// </summary>
    public IcebergSnapshot? SelectSnapshot(long? snapshotId = null, string? reference = null, long? asOfTimestampMs = null)
    {
        if ((snapshotId.HasValue ? 1 : 0) + (reference is not null ? 1 : 0) + (asOfTimestampMs.HasValue ? 1 : 0) > 1)
            throw new ArgumentException("Specify only one snapshot ID, reference, or as-of timestamp.");

        if (reference is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(reference);
            if (!References.TryGetValue(reference, out var snapshotReference))
                throw new KeyNotFoundException("Iceberg snapshot reference does not exist.");
            return RequireSnapshot(snapshotReference.SnapshotId);
        }
        if (snapshotId.HasValue)
            return RequireSnapshot(snapshotId.Value);
        if (asOfTimestampMs.HasValue)
        {
            // Log order matters when multiple commits have the same timestamp or a table rolls back.
            for (var i = SnapshotLog.Count - 1; i >= 0; i--)
                if (SnapshotLog[i].TimestampMs <= asOfTimestampMs.Value)
                    return RequireSnapshot(SnapshotLog[i].SnapshotId);
            throw new InvalidOperationException("No retained Iceberg history exists at the requested timestamp.");
        }
        return CurrentSnapshotId.HasValue ? RequireSnapshot(CurrentSnapshotId.Value) : null;
    }

    private IcebergSnapshot RequireSnapshot(long id) => _snapshotsById.TryGetValue(id, out var snapshot)
        ? snapshot : throw new KeyNotFoundException($"Iceberg snapshot {id} does not exist or has expired.");
}
