using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    /// <summary>Create a local table from an Arrow schema without staging rows or publishing a snapshot.</summary>
    public static Task<IcebergWriteReceipt> CreateEmptyAsync(IcebergLocalCatalog catalog,
        IReadOnlyList<string> identifier, Schema schema, Guid operationId, CancellationToken cancellationToken = default,
        int formatVersion = 2, IReadOnlyList<IcebergPartitionChange>? initialPartition = null,
        IReadOnlyDictionary<string, string>? tableProperties = null)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(identifier);
        cancellationToken.ThrowIfCancellationRequested();
        var request = new IcebergWriteRequest(identifier, IcebergWriteMode.CreateEmpty, operationId,
            SchemaJson(schema, formatVersion), InitialPartition: initialPartition)
        {
            FormatVersion = formatVersion,
            TableProperties = tableProperties
        };
        return catalog.WriteAsync(request, static (target, _, _, token) =>
            new IcebergStagedData([], EmptyDigest(target, token)), cancellationToken,
            static (target, _, token) => EmptyDigest(target, token));

        static string EmptyDigest(IcebergSchema target, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            using var digest = StartDigest(target, legacyCreateEmpty: true);
            return FinishDigest(digest, 0);
        }
    }

    /// <summary>Create complete Iceberg struct JSON with schema ID 0 and sequential positive field IDs.</summary>
    public static string SchemaJson(Schema schema, int formatVersion = 2)
    {
        ArgumentNullException.ThrowIfNull(schema);
        if (formatVersion is not (2 or 3))
            throw new NotSupportedException($"Unsupported Iceberg format version {formatVersion}.");
        var nextId = 0;
        JsonArray Fields(IReadOnlyList<Field> fields, int depth)
        {
            if (depth > 32) throw new NotSupportedException("Iceberg create schema exceeds the supported nesting limit.");
            if (fields.Select(field => field.Name).Distinct(StringComparer.Ordinal).Count() != fields.Count)
                throw new ArgumentException("Duplicate Arrow field names are not valid Iceberg fields.", nameof(schema));
            var result = new JsonArray();
            foreach (var field in fields)
            {
                if (string.IsNullOrWhiteSpace(field.Name) || field.Name.Any(char.IsControl))
                    throw new ArgumentException("Invalid Iceberg field name.", nameof(schema));
                var id = checked(++nextId);
                string? explicitIcebergType = field.Metadata?.GetValueOrDefault("ICEBERG:type");
                JsonNode fieldType = explicitIcebergType is "uuid" or "variant" or "unknown" ||
                    (explicitIcebergType is not null &&
                        (explicitIcebergType.StartsWith("geometry", StringComparison.Ordinal) ||
                         explicitIcebergType.StartsWith("geography", StringComparison.Ordinal)))
                    ? JsonValue.Create(explicitIcebergType)!
                    : TypeJson(field.DataType, depth + 1);
                var fieldObj = new JsonObject
                {
                    ["id"] = id, ["name"] = field.Name, ["required"] = !field.IsNullable,
                    ["type"] = fieldType
                };
                string? doc = field.Metadata?.GetValueOrDefault("ICEBERG:doc")
                    ?? field.Metadata?.GetValueOrDefault("comment");
                if (!string.IsNullOrEmpty(doc))
                    fieldObj["doc"] = doc;
                result.Add(fieldObj);
            }
            return result;
        }
        JsonNode TypeJson(IArrowType type, int depth)
        {
            if (depth > 32) throw new NotSupportedException("Iceberg create schema exceeds the supported nesting limit.");
            switch (type)
            {
                case StructType structure: return new JsonObject { ["type"] = "struct", ["fields"] = Fields(structure.Fields, depth) };
                case MapType map:
                    if (map.KeyField.IsNullable) throw new ArgumentException("Iceberg map keys must be required.", nameof(schema));
                    var keyId = checked(++nextId);
                    var keyType = TypeJson(map.KeyField.DataType, depth + 1);
                    var valueId = checked(++nextId);
                    return new JsonObject { ["type"] = "map", ["key-id"] = keyId, ["key"] = keyType,
                        ["value-id"] = valueId, ["value-required"] = !map.ValueField.IsNullable,
                        ["value"] = TypeJson(map.ValueField.DataType, depth + 1) };
                case ListType list:
                    var elementId = checked(++nextId);
                    return new JsonObject { ["type"] = "list", ["element-id"] = elementId,
                        ["element-required"] = !list.ValueField.IsNullable, ["element"] = TypeJson(list.ValueDataType, depth + 1) };
                default: return JsonValue.Create(PrimitiveName(type, formatVersion));
            }
        }
        return new JsonObject { ["type"] = "struct", ["schema-id"] = 0, ["fields"] = Fields(schema.FieldsList, 0) }.ToJsonString();
    }

    private static string PrimitiveName(IArrowType type, int formatVersion) => type switch
    {
        BooleanType => "boolean", Int32Type => "int", Int64Type => "long", FloatType => "float", DoubleType => "double",
        StringType or LargeStringType => "string", BinaryType or LargeBinaryType => "binary",
        Decimal128Type number when DecimalMath.Supported(number) => $"decimal({number.Precision},{number.Scale})",
        Decimal128Type => throw new NotSupportedException("Unsupported Iceberg decimal precision or scale."),
        FixedSizeBinaryType binary => $"fixed[{binary.ByteWidth}]", Date32Type => "date",
        Time64Type { Unit: TimeUnit.Microsecond } => "time",
        TimestampType { Unit: TimeUnit.Microsecond } time => string.IsNullOrEmpty(time.Timezone) ? "timestamp" : "timestamptz",
        TimestampType { Unit: TimeUnit.Nanosecond } time when formatVersion >= 3 => string.IsNullOrEmpty(time.Timezone) ? "timestamp_ns" : "timestamptz_ns",
        NullType when formatVersion >= 3 => "unknown",
        _ => throw new NotSupportedException($"Arrow type '{type.Name}' cannot be represented by this Iceberg v{formatVersion} writer.")
    };

    private sealed record Binding(IcebergNestedField Iceberg, Field Arrow, int Ordinal, Binding[]? Children = null);

    private static (Schema Schema, Binding[] Bindings) Bind(Schema input, IcebergSchema target)
    {
        var bindings = BindFields(input.FieldsList, target.Fields, target, root: true, depth: 0);
        if (bindings.Length == 0) throw new NotSupportedException("Writing zero-column Iceberg schemas is not supported.");
        return (new Schema(bindings.Select(binding => binding.Arrow), null), bindings);
    }

    private static IArrowType ToArrowType(IcebergType type) => type.Name switch
    {
        "boolean" => BooleanType.Default, "int" => Int32Type.Default, "long" => Int64Type.Default,
        "float" => FloatType.Default, "double" => DoubleType.Default, "string" => StringType.Default,
        "binary" => BinaryType.Default,
        "variant" => NativeIcebergScan.VariantStructType,
        "uuid" => new FixedSizeBinaryType(16),
        "time" => new Time64Type(TimeUnit.Microsecond),
        "date" => Date32Type.Default,
        "timestamp" => new TimestampType(TimeUnit.Microsecond, (string?)null),
        "timestamptz" => new TimestampType(TimeUnit.Microsecond, "UTC"),
        "timestamp_ns" => new TimestampType(TimeUnit.Nanosecond, (string?)null),
        "timestamptz_ns" => new TimestampType(TimeUnit.Nanosecond, "UTC"),
        "unknown" => NullType.Default,
        _ when type is IcebergPrimitiveType p && p.IsGeospatial => BinaryType.Default,
        _ when type is IcebergPrimitiveType { Length: int len } => new FixedSizeBinaryType(len),
        _ when type is IcebergPrimitiveType { Precision: int p, Scale: int s } => new Decimal128Type(p, s),
        _ => throw new NotSupportedException($"Iceberg data writer does not support type '{type}'.")
    };

    private static bool Compatible(IArrowType source, IArrowType target, bool required, string? icebergTypeName = null) =>
        source is NullType ? !required : (source, target) switch
        {
            (Int32Type, Int64Type) => true,
            (FloatType, DoubleType) => true,
            (Decimal128Type a, Decimal128Type b) => DecimalMath.Supported(a) && DecimalMath.Supported(b) &&
                a.Scale == b.Scale && a.Precision <= b.Precision,
            (TimestampType a, TimestampType b) => a.Unit == b.Unit && string.IsNullOrEmpty(a.Timezone) == string.IsNullOrEmpty(b.Timezone),
            (BinaryType, StructType) when icebergTypeName == "variant" => true,
            (StructType s, StructType) when icebergTypeName == "variant" =>
                s.Fields.Count == 2 &&
                s.Fields.Any(f => f.Name == "metadata" && f.DataType is BinaryType) &&
                s.Fields.Any(f => f.Name == "value" && f.DataType is BinaryType),
            _ => ArrowValues.SameType(source, target)
        };

    private static void ValidateBatch(RecordBatch batch, Schema input)
    {
        if (batch.ColumnCount != input.FieldsList.Count || batch.Schema.FieldsList.Count != input.FieldsList.Count)
            throw new InvalidDataException("Input batch schema changed while writing Iceberg data.");
        for (int column = 0; column < batch.ColumnCount; column++)
        {
            var expected = input.GetFieldByIndex(column);
            var actual = batch.Schema.GetFieldByIndex(column);
            if (actual.Name != expected.Name || actual.IsNullable != expected.IsNullable ||
                !ArrowValues.SameType(expected.DataType, actual.DataType) ||
                !ArrowValues.SameType(expected.DataType, batch.Column(column).Data.DataType) || batch.Column(column).Length != batch.Length)
                throw new InvalidDataException("Input batch columns do not match the relation's declared schema.");
        }
    }

    private static RecordBatch Normalize(BatchOwner source, Schema schema, Binding[] bindings, int offset, int length,
        CancellationToken token = default) => BatchViews.Build(schema, length, column =>
        {
            var binding = bindings[column];
            var array = binding.Ordinal < 0 ? null : source.Batch.Column(binding.Ordinal);
            return binding.Children is null
                ? NormalizePrimitive(array, binding.Arrow.DataType, offset, length, binding.Iceberg)
                : NormalizeNested(binding, array, offset, length, null, token);
        }, source);

    private static IArrowArray NormalizePrimitive(IArrowArray? array, IArrowType type, int offset, int length,
        IcebergNestedField? field = null)
    {
        if (field?.Type.Name == "variant" && type is StructType variantOut)
        {
            if (array is StructArray varStruct)
            {
                var srcType = (StructType)varStruct.Data.DataType;
                int metaIdx = srcType.GetFieldIndex("metadata", StringComparer.Ordinal);
                int valIdx = srcType.GetFieldIndex("value", StringComparer.Ordinal);
                var metaCol = ArrowArrayFactory.SliceShared(varStruct.Fields[metaIdx], offset, length);
                var valCol = ArrowArrayFactory.SliceShared(varStruct.Fields[valIdx], offset, length);
                var validity = ArrowValidity.Intersect([varStruct], length, offset, CancellationToken.None, out int nulls);
                return new StructArray(variantOut, length, [metaCol, valCol], validity, nulls);
            }
            if (array is BinaryArray rawBin)
            {
                var metaBuilder = new BinaryArray.Builder();
                var valBuilder = new BinaryArray.Builder();
                var validity = new ArrowBuffer.BitmapBuilder();
                validity.Reserve(length);
                int nulls = 0;
                ReadOnlySpan<byte> emptyMeta = [0x01, 0x00, 0x00];
                for (int r = 0; r < length; r++)
                {
                    int srcRow = offset + r;
                    if (rawBin.IsNull(srcRow))
                    {
                        nulls++;
                        validity.Append(false);
                        metaBuilder.Append(emptyMeta);
                        valBuilder.Append(ReadOnlySpan<byte>.Empty);
                    }
                    else
                    {
                        validity.Append(true);
                        metaBuilder.Append(emptyMeta);
                        valBuilder.Append(rawBin.GetBytes(srcRow));
                    }
                }
                return new StructArray(variantOut, length, [metaBuilder.Build(), valBuilder.Build()],
                    nulls == 0 ? ArrowBuffer.Empty : validity.Build(), nulls);
            }
        }
        if (array is null && field?.WriteDefault is { } wd)
        {
            object? defaultValue = NativeIcebergScan.ToArrowDefault(field.Type, IcebergDefaultValues.Decode(field.Type, wd), type);
            return ArrowValues.Build(type, Enumerable.Repeat(defaultValue, length));
        }
        if (array is null or NullArray)
            return ArrowValues.Build(type, Enumerable.Repeat<object?>(null, length));
        if (array is Int32Array ints && type is Int64Type)
            return ArrowValues.Build(type, Enumerable.Range(offset, length).Select(row => ints.GetValue(row) is int value ? (object?)(long)value : null));
        if (array is FloatArray floats && type is DoubleType)
            return ArrowValues.Build(type, Enumerable.Range(offset, length).Select(row => floats.GetValue(row) is float value ? (object?)(double)value : null));
        if (array is Decimal128Array decimals && !ArrowValues.SameType(array.Data.DataType, type))
            return ArrowValues.Build(type, Enumerable.Range(offset, length).Select(row => (object?)DecimalMath.Read(decimals, row)));
        // Zoned Arrow timestamps store UTC epoch values regardless of their display timezone.
        if (array is TimestampArray timestamps && !ArrowValues.SameType(array.Data.DataType, type))
            return ArrowValues.Build(type, Enumerable.Range(offset, length).Select(row => (object?)timestamps.GetValue(row)));
        return ArrowArrayFactory.SliceShared(array, offset, length);
    }

    internal static IcebergSchema SourceSchema(Schema schema, int formatVersion = 3)
    {
        string rowLineage = formatVersion >= 3 ? "\"next-row-id\":0," : "";
        var json = $$"""
            {"format-version":{{formatVersion}},"table-uuid":"00000000-0000-4000-8000-000000000001","location":"file:///merge-input",
             "last-sequence-number":0,{{rowLineage}}"last-updated-ms":0,"last-column-id":2147483447,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(schema, formatVersion) + """
            ],"default-spec-id":0,"last-partition-id":999,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json)).CurrentSchema;
    }
}
