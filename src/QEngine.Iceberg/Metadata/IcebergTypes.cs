using System.Collections.ObjectModel;
using System.Text.Json;

namespace QEngine.Iceberg;

/// <summary>An immutable Iceberg type. Field IDs, rather than names or positions, identify values.</summary>
public abstract class IcebergType
{
    private protected IcebergType(string name) => Name = name;
    public string Name { get; }
    public override string ToString() => Name;
}

public sealed class IcebergPrimitiveType : IcebergType
{
    internal IcebergPrimitiveType(string name, int? precision = null, int? scale = null, int? length = null,
        string? crs = null, string? algorithm = null)
        : base(name) => (Precision, Scale, Length, Crs, Algorithm) = (precision, scale, length, crs, algorithm);

    public int? Precision { get; }
    public int? Scale { get; }
    public int? Length { get; }
    public string? Crs { get; }
    public string? Algorithm { get; }
    public bool IsGeospatial => Name is "geometry" or "geography" ||
        Name.StartsWith("geometry(", StringComparison.Ordinal) ||
        Name.StartsWith("geography(", StringComparison.Ordinal);

    public static IcebergPrimitiveType Parse(string type, int formatVersion = 3)
    {
        ArgumentNullException.ThrowIfNull(type);
        return IcebergSchemaReader.ReadPrimitive(type, formatVersion);
    }
}

public sealed class IcebergStructType : IcebergType
{
    internal IcebergStructType(IReadOnlyList<IcebergNestedField> fields) : base("struct") => Fields = fields;
    public IReadOnlyList<IcebergNestedField> Fields { get; }
}

public sealed class IcebergListType : IcebergType
{
    internal IcebergListType(int elementId, bool elementRequired, IcebergType elementType) : base("list") =>
        (ElementId, ElementRequired, ElementType) = (elementId, elementRequired, elementType);

    public int ElementId { get; }
    public bool ElementRequired { get; }
    public IcebergType ElementType { get; }
}

public sealed class IcebergMapType : IcebergType
{
    internal IcebergMapType(int keyId, IcebergType keyType, int valueId, bool valueRequired, IcebergType valueType)
        : base("map") => (KeyId, KeyType, ValueId, ValueRequired, ValueType) =
            (keyId, keyType, valueId, valueRequired, valueType);

    public int KeyId { get; }
    public IcebergType KeyType { get; }
    public int ValueId { get; }
    public bool ValueRequired { get; }
    public IcebergType ValueType { get; }
}

public sealed class IcebergNestedField
{
    internal IcebergNestedField(int id, string name, bool required, IcebergType type, string? doc = null,
        IReadOnlyList<string>? aliases = null, JsonElement? initialDefault = null, JsonElement? writeDefault = null) =>
        (Id, Name, Required, Type, Doc, Aliases, InitialDefault, WriteDefault) =
            (id, name, required, type, doc, aliases ?? Array.Empty<string>(), initialDefault, writeDefault);

    public int Id { get; }
    public string Name { get; }
    public bool Required { get; }
    public IcebergType Type { get; }
    public string? Doc { get; }
    public IReadOnlyList<string> Aliases { get; }
    public JsonElement? InitialDefault { get; }
    public JsonElement? WriteDefault { get; }
}

public sealed class IcebergSchema
{
    private readonly IReadOnlyDictionary<int, IcebergNestedField> _fieldsById;

    internal IcebergSchema(int schemaId, IReadOnlyList<IcebergNestedField> fields,
        IReadOnlyList<int> identifierFieldIds, Dictionary<int, IcebergNestedField> fieldsById)
    {
        SchemaId = schemaId;
        Fields = fields;
        IdentifierFieldIds = identifierFieldIds;
        _fieldsById = new ReadOnlyDictionary<int, IcebergNestedField>(fieldsById);
    }

    public int SchemaId { get; }
    public IReadOnlyList<IcebergNestedField> Fields { get; }
    public IReadOnlyList<int> IdentifierFieldIds { get; }
    internal int HighestFieldId => _fieldsById.Keys.DefaultIfEmpty().Max();
    public IcebergNestedField? FindField(int fieldId) => _fieldsById.GetValueOrDefault(fieldId);

    internal IcebergSchema WithRowLineageFields()
    {
        var rowId = new IcebergNestedField(2147483540, "_row_id", required: false, new IcebergPrimitiveType("long"), null, []);
        var lastSeq = new IcebergNestedField(2147483539, "_last_updated_sequence_number", required: false, new IcebergPrimitiveType("long"), null, []);
        var list = Fields.Concat([rowId, lastSeq]).ToArray();
        var byId = new Dictionary<int, IcebergNestedField>(_fieldsById)
        {
            [rowId.Id] = rowId,
            [lastSeq.Id] = lastSeq
        };
        return new IcebergSchema(SchemaId, list, IdentifierFieldIds, byId);
    }

    internal bool IsTransformSource(int fieldId)
    {
        static bool Find(IReadOnlyList<IcebergNestedField> fields, int id)
        {
            foreach (var field in fields)
            {
                if (field.Id == id) return field.Type is IcebergPrimitiveType;
                if (field.Type is IcebergStructType structure && Find(structure.Fields, id)) return true;
            }
            return false;
        }
        return Find(Fields, fieldId);
    }
}

public sealed class IcebergNameMapping
{
    internal IcebergNameMapping(int? fieldId, IReadOnlyList<string> names, IReadOnlyList<IcebergNameMapping> fields) =>
        (FieldId, Names, Fields) = (fieldId, names, fields);

    public int? FieldId { get; }
    public IReadOnlyList<string> Names { get; }
    public IReadOnlyList<IcebergNameMapping> Fields { get; }
}

public sealed record IcebergPartitionField(int SourceId, int FieldId, string Name, string Transform,
    IReadOnlyList<int>? SourceIds = null)
{
    public IReadOnlyList<int> EffectiveSourceIds => SourceIds is { Count: > 0 } ? SourceIds : [SourceId];
}

public sealed class IcebergPartitionSpec
{
    internal IcebergPartitionSpec(int specId, IReadOnlyList<IcebergPartitionField> fields) =>
        (SpecId, Fields) = (specId, fields);
    public int SpecId { get; }
    public IReadOnlyList<IcebergPartitionField> Fields { get; }
}

public sealed record IcebergSortField(int SourceId, string Transform, string Direction, string NullOrder,
    IReadOnlyList<int>? SourceIds = null)
{
    public IReadOnlyList<int> EffectiveSourceIds => SourceIds is { Count: > 0 } ? SourceIds : [SourceId];
}

public sealed class IcebergSortOrder
{
    internal IcebergSortOrder(int orderId, IReadOnlyList<IcebergSortField> fields) => (OrderId, Fields) = (orderId, fields);
    public int OrderId { get; }
    public IReadOnlyList<IcebergSortField> Fields { get; }
}

public sealed class IcebergSnapshot
{
    internal IcebergSnapshot(long snapshotId, long? parentSnapshotId, long sequenceNumber, long timestampMs,
        string manifestList, int? schemaId, IReadOnlyDictionary<string, string> summary,
        long? firstRowId = null, long? addedRows = null) =>
        (SnapshotId, ParentSnapshotId, SequenceNumber, TimestampMs, ManifestList, SchemaId, Summary, FirstRowId, AddedRows) =
        (snapshotId, parentSnapshotId, sequenceNumber, timestampMs, manifestList, schemaId, summary, firstRowId, addedRows);

    public long SnapshotId { get; }
    public long? ParentSnapshotId { get; }
    public long SequenceNumber { get; }
    public long TimestampMs { get; }
    public string ManifestList { get; }
    public int? SchemaId { get; }
    public IReadOnlyDictionary<string, string> Summary { get; }
    public long? FirstRowId { get; }
    public long? AddedRows { get; }
}

public sealed record IcebergSnapshotReference(long SnapshotId, string Type, int? MinSnapshotsToKeep,
    long? MaxSnapshotAgeMs, long? MaxRefAgeMs);

public sealed record IcebergSnapshotLogEntry(long TimestampMs, long SnapshotId);
public sealed record IcebergMetadataLogEntry(long TimestampMs, string MetadataFile);

public sealed record IcebergEncryptionKey(
    string KeyId,
    string EncryptedKeyMetadata,
    string? EncryptedById,
    IReadOnlyDictionary<string, string> Properties);

public sealed class IcebergStatisticsBlob
{
    internal IcebergStatisticsBlob(string type, long snapshotId, long sequenceNumber, IReadOnlyList<int> fields,
        IReadOnlyDictionary<string, string> properties) => (Type, SnapshotId, SequenceNumber, Fields, Properties) =
        (type, snapshotId, sequenceNumber, fields, properties);
    public string Type { get; }
    public long SnapshotId { get; }
    public long SequenceNumber { get; }
    public IReadOnlyList<int> Fields { get; }
    public IReadOnlyDictionary<string, string> Properties { get; }
}

public sealed class IcebergStatisticsFile
{
    internal IcebergStatisticsFile(long snapshotId, string statisticsPath, long fileSizeInBytes,
        long fileFooterSizeInBytes, string? keyMetadata, IReadOnlyList<IcebergStatisticsBlob> blobMetadata) =>
        (SnapshotId, StatisticsPath, FileSizeInBytes, FileFooterSizeInBytes, KeyMetadata, BlobMetadata) =
        (snapshotId, statisticsPath, fileSizeInBytes, fileFooterSizeInBytes, keyMetadata, blobMetadata);
    public long SnapshotId { get; }
    public string StatisticsPath { get; }
    public long FileSizeInBytes { get; }
    public long FileFooterSizeInBytes { get; }
    public string? KeyMetadata { get; }
    public IReadOnlyList<IcebergStatisticsBlob> BlobMetadata { get; }
}

public sealed record IcebergPartitionStatisticsFile(long SnapshotId, string StatisticsPath, long FileSizeInBytes);
