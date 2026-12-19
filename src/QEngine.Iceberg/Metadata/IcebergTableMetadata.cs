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

    internal bool SemanticallyMatches(IcebergTableMetadata other)
    {
        if (FormatVersion != other.FormatVersion ||
            !string.Equals(TableUuid, other.TableUuid, StringComparison.Ordinal) ||
            !string.Equals(Location.TrimEnd('/'), other.Location.TrimEnd('/'), StringComparison.Ordinal) ||
            LastSequenceNumber != other.LastSequenceNumber ||
            NextRowId != other.NextRowId ||
            LastUpdatedMs != other.LastUpdatedMs ||
            LastColumnId != other.LastColumnId ||
            CurrentSchemaId != other.CurrentSchemaId ||
            DefaultSpecId != other.DefaultSpecId ||
            LastPartitionId != other.LastPartitionId ||
            DefaultSortOrderId != other.DefaultSortOrderId ||
            CurrentSnapshotId != other.CurrentSnapshotId)
            return false;
        if (!MapsEqual(Properties, other.Properties)) return false;
        if (References.Count != other.References.Count ||
            !References.All(kv => other.References.TryGetValue(kv.Key, out var r) && kv.Value.Equals(r)))
            return false;
        if (Schemas.Count != other.Schemas.Count) return false;
        for (int i = 0; i < Schemas.Count; i++)
            if (!SchemasEqual(Schemas[i], other.Schemas[i])) return false;
        if (PartitionSpecs.Count != other.PartitionSpecs.Count) return false;
        for (int i = 0; i < PartitionSpecs.Count; i++)
            if (!SpecsEqual(PartitionSpecs[i], other.PartitionSpecs[i])) return false;
        if (SortOrders.Count != other.SortOrders.Count) return false;
        for (int i = 0; i < SortOrders.Count; i++)
            if (!SortOrdersEqual(SortOrders[i], other.SortOrders[i])) return false;
        if (Snapshots.Count != other.Snapshots.Count) return false;
        for (int i = 0; i < Snapshots.Count; i++)
            if (!SnapshotsEqual(Snapshots[i], other.Snapshots[i])) return false;
        if (!SnapshotLog.SequenceEqual(other.SnapshotLog) ||
            !MetadataLog.SequenceEqual(other.MetadataLog) ||
            !PartitionStatistics.SequenceEqual(other.PartitionStatistics))
            return false;
        if (EncryptionKeys.Count != other.EncryptionKeys.Count) return false;
        for (int i = 0; i < EncryptionKeys.Count; i++)
        {
            var x = EncryptionKeys[i]; var y = other.EncryptionKeys[i];
            if (!string.Equals(x.KeyId, y.KeyId, StringComparison.Ordinal) ||
                !string.Equals(x.EncryptedKeyMetadata, y.EncryptedKeyMetadata, StringComparison.Ordinal) ||
                !string.Equals(x.EncryptedById, y.EncryptedById, StringComparison.Ordinal) ||
                !MapsEqual(x.Properties, y.Properties))
                return false;
        }
        if (Statistics.Count != other.Statistics.Count) return false;
        for (int i = 0; i < Statistics.Count; i++)
            if (!StatsEqual(Statistics[i], other.Statistics[i])) return false;
        return true;
    }

    private static bool MapsEqual(IReadOnlyDictionary<string, string> left, IReadOnlyDictionary<string, string> right) =>
        left.Count == right.Count &&
        left.All(kv => right.TryGetValue(kv.Key, out var val) && string.Equals(kv.Value, val, StringComparison.Ordinal));

    private static bool SchemasEqual(IcebergSchema a, IcebergSchema b) =>
        a.SchemaId == b.SchemaId &&
        a.IdentifierFieldIds.SequenceEqual(b.IdentifierFieldIds) &&
        FieldsEqual(a.Fields, b.Fields);

    private static bool FieldsEqual(IReadOnlyList<IcebergNestedField> a, IReadOnlyList<IcebergNestedField> b)
    {
        if (a.Count != b.Count) return false;
        for (int i = 0; i < a.Count; i++)
        {
            var x = a[i]; var y = b[i];
            if (x.Id != y.Id || !string.Equals(x.Name, y.Name, StringComparison.Ordinal) ||
                x.Required != y.Required || !string.Equals(x.Doc, y.Doc, StringComparison.Ordinal) ||
                !TypesEqual(x.Type, y.Type) ||
                !JsonEquals(x.InitialDefault, y.InitialDefault) ||
                !JsonEquals(x.WriteDefault, y.WriteDefault))
                return false;
        }
        return true;
    }

    private static bool TypesEqual(IcebergType a, IcebergType b) => (a, b) switch
    {
        (IcebergPrimitiveType x, IcebergPrimitiveType y) =>
            string.Equals(x.Name, y.Name, StringComparison.Ordinal) &&
            x.Precision == y.Precision && x.Scale == y.Scale && x.Length == y.Length &&
            string.Equals(x.Crs, y.Crs, StringComparison.Ordinal) &&
            string.Equals(x.Algorithm, y.Algorithm, StringComparison.Ordinal),
        (IcebergStructType x, IcebergStructType y) => FieldsEqual(x.Fields, y.Fields),
        (IcebergListType x, IcebergListType y) =>
            x.ElementId == y.ElementId && x.ElementRequired == y.ElementRequired && TypesEqual(x.ElementType, y.ElementType),
        (IcebergMapType x, IcebergMapType y) =>
            x.KeyId == y.KeyId && x.ValueId == y.ValueId && x.ValueRequired == y.ValueRequired &&
            TypesEqual(x.KeyType, y.KeyType) && TypesEqual(x.ValueType, y.ValueType),
        _ => false
    };

    private static bool JsonEquals(JsonElement? a, JsonElement? b) =>
        (a, b) switch
        {
            (null, null) => true,
            (JsonElement x, JsonElement y) => JsonElement.DeepEquals(x, y),
            _ => false
        };

    private static bool SpecsEqual(IcebergPartitionSpec a, IcebergPartitionSpec b)
    {
        if (a.SpecId != b.SpecId || a.Fields.Count != b.Fields.Count) return false;
        for (int i = 0; i < a.Fields.Count; i++)
        {
            var x = a.Fields[i]; var y = b.Fields[i];
            if (x.FieldId != y.FieldId || !string.Equals(x.Name, y.Name, StringComparison.Ordinal) ||
                !string.Equals(x.Transform, y.Transform, StringComparison.Ordinal) ||
                !x.EffectiveSourceIds.SequenceEqual(y.EffectiveSourceIds))
                return false;
        }
        return true;
    }

    private static bool SortOrdersEqual(IcebergSortOrder a, IcebergSortOrder b)
    {
        if (a.OrderId != b.OrderId || a.Fields.Count != b.Fields.Count) return false;
        for (int i = 0; i < a.Fields.Count; i++)
        {
            var x = a.Fields[i]; var y = b.Fields[i];
            if (!string.Equals(x.Transform, y.Transform, StringComparison.Ordinal) ||
                !string.Equals(x.Direction, y.Direction, StringComparison.Ordinal) ||
                !string.Equals(x.NullOrder, y.NullOrder, StringComparison.Ordinal) ||
                !x.EffectiveSourceIds.SequenceEqual(y.EffectiveSourceIds))
                return false;
        }
        return true;
    }

    private static bool SnapshotsEqual(IcebergSnapshot a, IcebergSnapshot b) =>
        a.SnapshotId == b.SnapshotId &&
        a.ParentSnapshotId == b.ParentSnapshotId &&
        a.SequenceNumber == b.SequenceNumber &&
        a.TimestampMs == b.TimestampMs &&
        string.Equals(a.ManifestList, b.ManifestList, StringComparison.Ordinal) &&
        a.SchemaId == b.SchemaId &&
        a.FirstRowId == b.FirstRowId &&
        a.AddedRows == b.AddedRows &&
        MapsEqual(a.Summary, b.Summary);

    private static bool StatsEqual(IcebergStatisticsFile a, IcebergStatisticsFile b) =>
        a.SnapshotId == b.SnapshotId &&
        string.Equals(a.StatisticsPath, b.StatisticsPath, StringComparison.Ordinal) &&
        a.FileSizeInBytes == b.FileSizeInBytes &&
        a.FileFooterSizeInBytes == b.FileFooterSizeInBytes &&
        string.Equals(a.KeyMetadata, b.KeyMetadata, StringComparison.Ordinal) &&
        a.BlobMetadata.Count == b.BlobMetadata.Count &&
        a.BlobMetadata.Zip(b.BlobMetadata).All(p =>
            string.Equals(p.First.Type, p.Second.Type, StringComparison.Ordinal) &&
            p.First.SnapshotId == p.Second.SnapshotId &&
            p.First.SequenceNumber == p.Second.SequenceNumber &&
            p.First.Fields.SequenceEqual(p.Second.Fields) &&
            MapsEqual(p.First.Properties, p.Second.Properties));
}
