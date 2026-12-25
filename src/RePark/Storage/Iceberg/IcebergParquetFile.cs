using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

internal sealed record IcebergFileIdentity(string Path, long Size, long Rows, bool IsStreamed = false)
{
    internal static IcebergFileIdentity Parse(string path, JsonElement attributes)
    {
        long size = attributes.GetProperty("fileSizeBytes").GetInt64();
        long rows = attributes.GetProperty("rowCount").GetInt64();
        if (size <= 0 || rows < 0) throw new ArgumentException("Invalid Iceberg manifest file size or record count.");
        return new(System.IO.Path.GetFullPath(path), size, rows);
    }

    internal void Validate(FileReader reader)
    {
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        if ((!IsStreamed && new FileInfo(Path).Length != Size) || metadata.NumRows != Rows)
            throw new InvalidDataException("Iceberg file size or record count differs from the manifest.");
    }
}

internal sealed class IcebergParquetFile(IcebergFileIdentity identity,
    IReadOnlyDictionary<string, IcebergParquetFile.Column> fields)
{
    private Dictionary<string, Field>? physicalFields;
    private Dictionary<string, IcebergParquetFieldMap.Root>? selectedFields;
    internal sealed record Column(int Id, bool Nullable);
    internal long Rows => identity.Rows;
    internal IcebergRowDeletes? TaskDeletes { get; set; }
    internal bool TrackRowPositions { get; init; }
    internal long[]? LastBatchPositions { get; set; }
    internal IReadOnlyList<IcebergNameMapping>? NameMapping { get; init; }
    internal Schema? BoundSchema { get; set; }
    internal Schema? LogicalSchema { get; init; }
    internal IReadOnlySet<int>? SelectedFieldIds { get; init; }

    internal int KeyOrdinal(int id, IArrowType type)
    {
        var schema = BoundSchema ?? throw new InvalidDataException("Unbound Iceberg equality target.");
        string? name = fields.SingleOrDefault(kv => kv.Value.Id == id).Key;
        int ordinal = name is null ? -1 : schema.GetFieldIndex(name, StringComparer.Ordinal);
        if (type is LargeStringType) type = StringType.Default;
        if (ordinal < 0 || !CompatibleEqualityKeyType(schema.GetFieldByIndex(ordinal).DataType, type))
            throw new InvalidDataException("Missing or incompatible Iceberg equality key field.");
        return ordinal;
    }

    private static bool CompatibleEqualityKeyType(IArrowType dataType, IArrowType deleteType) =>
        ArrowValues.SameType(dataType, deleteType) ||
        (dataType is Int32Type && deleteType is Int64Type) ||
        (dataType is Int64Type && deleteType is Int32Type) ||
        (dataType is FloatType && deleteType is DoubleType) ||
        (dataType is DoubleType && deleteType is FloatType) ||
        (dataType is Decimal128Type a && deleteType is Decimal128Type b && a.Scale == b.Scale);
    internal HashSet<int>? OmittedGroups { get; init; }

    internal void Validate(FileReader reader)
    {
        identity.Validate(reader);
        var map = IcebergParquetFieldMap.Read(reader, NameMapping);
        map.ValidateSelection(fields.Values.Select(field => field.Id));
        var selected = new Dictionary<string, Field>(StringComparer.Ordinal);
        foreach (var (name, field) in fields)
        {
            if (!map.Roots.TryGetValue(field.Id, out var root) || root.Field.Name != name)
                throw new InvalidDataException($"Iceberg Parquet field '{name}' has an unexpected field ID.");
            selected.Add(name, root.Field);
        }
        if (physicalFields is not null && selected.Any(pair => !SameIdentity(physicalFields[pair.Key], pair.Value)))
            throw new InvalidDataException("Iceberg Parquet nested field identities changed after binding.");
        physicalFields ??= selected;
        selectedFields = fields.ToDictionary(pair => pair.Key,
            pair => map.SelectRoot(pair.Value.Id, SelectedFieldIds), StringComparer.Ordinal);

        static bool SameIdentity(Field expected, Field actual)
        {
            if (expected.Name != actual.Name || expected.IsNullable != actual.IsNullable ||
                expected.Metadata?.GetValueOrDefault("PARQUET:field_id") != actual.Metadata?.GetValueOrDefault("PARQUET:field_id"))
                return false;
            return (expected.DataType, actual.DataType) switch
            {
                (StructType left, StructType right) => left.Fields.Count == right.Fields.Count &&
                    left.Fields.Zip(right.Fields).All(pair => SameIdentity(pair.First, pair.Second)),
                (MapType left, MapType right) => left.KeySorted == right.KeySorted &&
                    SameIdentity(left.KeyField, right.KeyField) && SameIdentity(left.ValueField, right.ValueField),
                (ListType left, ListType right) => SameIdentity(left.ValueField, right.ValueField),
                (LargeListType left, LargeListType right) => SameIdentity(left.ValueField, right.ValueField),
                (FixedSizeListType left, FixedSizeListType right) => left.ListSize == right.ListSize &&
                    SameIdentity(left.ValueField, right.ValueField),
                _ => ArrowValues.SameType(expected.DataType, actual.DataType)
            };
        }
    }

    internal Field Normalize(Field field)
    {
        if (!fields.TryGetValue(field.Name, out var expected))
            throw new InvalidDataException($"Iceberg Parquet field '{field.Name}' has no pinned field ID.");
        field = selectedFields?.GetValueOrDefault(field.Name)?.Field ?? throw new InvalidDataException("Unbound Iceberg physical schema.");
        if (!expected.Nullable && field.IsNullable)
            throw new InvalidDataException($"Iceberg Parquet field '{field.Name}' is nullable.");
        var type = NormalizeType(field.DataType);
        return new Field(field.Name, type, expected.Nullable, field.Metadata);
    }

    internal int[] SelectedColumns(Schema schema) => schema.FieldsList.SelectMany(field =>
        selectedFields?.GetValueOrDefault(field.Name)?.Columns ?? throw new InvalidDataException("Unbound Iceberg physical columns.")).ToArray();

    private static IArrowType NormalizeType(IArrowType type) => type switch
    {
        LargeStringType => StringType.Default,
        StructType structure => new StructType(structure.Fields.Select(field => new Field(field.Name,
            NormalizeType(field.DataType), field.IsNullable, field.Metadata)).ToArray()),
        ListType list => new ListType(NormalizeField(list.ValueField)),
        LargeListType list => new ListType(NormalizeField(list.ValueField)),
        FixedSizeListType list => new ListType(NormalizeField(list.ValueField)),
        MapType map => new MapType(NormalizeField(map.KeyField), NormalizeField(map.ValueField), map.KeySorted),
        _ => type
    };

    private static Field NormalizeField(Field field) => new(field.Name, NormalizeType(field.DataType),
        field.IsNullable, field.Metadata);

    internal static int PhysicalColumn(FileReader reader, string name, int id)
    {
        int ordinal = reader.Schema.GetFieldIndex(name, StringComparer.Ordinal);
        if (ordinal < 0) throw new InvalidDataException($"Iceberg Parquet field '{name}' is missing.");
        var manifest = reader.SchemaManifest;
        var field = manifest.SchemaField(ordinal);
        int index = field.ColumnIndex;
        if (index < 0) throw new InvalidDataException($"Iceberg Parquet field '{name}' must be primitive.");
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        using var node = metadata.Schema.Column(index).SchemaNode;
        if (node.FieldId != id) throw new InvalidDataException($"Iceberg Parquet field '{name}' has an unexpected field ID.");
        return index;
    }
}
