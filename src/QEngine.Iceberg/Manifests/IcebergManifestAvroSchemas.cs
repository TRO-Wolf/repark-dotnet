using System.Numerics;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

internal static class IcebergManifestAvroSchemas
{
    public static JsonObject Manifest(IcebergSchema schema, IcebergPartitionSpec spec, int formatVersion = 2)
    {
        var partition = Record("r102", spec.Fields.Select(field =>
        {
            ValidateName(field.Name);
            var primitive = PartitionType(schema, field);
            return Field(field.Name, field.FieldId, Optional(Primitive(primitive, field.FieldId)));
        }).ToArray());
        var dataFields = new List<JsonObject>
        {
            Field("content", 134, Text("int")), Field("file_path", 100, Text("string")),
            Field("file_format", 101, Text("string")), Field("partition", 102, partition),
            Field("record_count", 103, Text("long")), Field("file_size_in_bytes", 104, Text("long")),
            Field("column_sizes", 108, Optional(Map(117, 118, "long"))),
            Field("value_counts", 109, Optional(Map(119, 120, "long"))),
            Field("null_value_counts", 110, Optional(Map(121, 122, "long"))),
            Field("nan_value_counts", 137, Optional(Map(138, 139, "long"))),
            Field("lower_bounds", 125, Optional(Map(126, 127, "bytes"))),
            Field("upper_bounds", 128, Optional(Map(129, 130, "bytes"))),
            Field("key_metadata", 131, Optional(Text("bytes"))),
            Field("split_offsets", 132, Optional(Array(Text("long"), 133))),
            Field("equality_ids", 135, Optional(Array(Text("int"), 136))),
            Field("sort_order_id", 140, Optional(Text("int"))),
            Field("referenced_data_file", 143, Optional(Text("string")))
        };
        if (formatVersion >= 3)
        {
            dataFields.Add(Field("first_row_id", 142, Optional(Text("long"))));
            dataFields.Add(Field("content_offset", 144, Optional(Text("long"))));
            dataFields.Add(Field("content_size_in_bytes", 145, Optional(Text("long"))));
        }
        var dataFile = Record("r2", dataFields.ToArray());
        return Record("manifest_entry", Field("status", 0, Text("int")),
            Field("snapshot_id", 1, Optional(Text("long"))),
            Field("sequence_number", 3, Optional(Text("long"))),
            Field("file_sequence_number", 4, Optional(Text("long"))), Field("data_file", 2, dataFile));
    }

    public static JsonObject ManifestList(int formatVersion = 2)
    {
        var fields = new List<JsonObject>
        {
            Field("manifest_path", 500, Text("string")), Field("manifest_length", 501, Text("long")),
            Field("partition_spec_id", 502, Text("int")), Field("content", 517, Text("int")),
            Field("sequence_number", 515, Text("long")), Field("min_sequence_number", 516, Text("long")),
            Field("added_snapshot_id", 503, Text("long")), Field("added_files_count", 504, Text("int")),
            Field("existing_files_count", 505, Text("int")), Field("deleted_files_count", 506, Text("int")),
            Field("added_rows_count", 512, Text("long")), Field("existing_rows_count", 513, Text("long")),
            Field("deleted_rows_count", 514, Text("long")),
            Field("partitions", 507, Optional(Array(Record("r508",
                Field("contains_null", 509, Text("boolean")), Field("contains_nan", 518, Optional(Text("boolean"))),
                Field("lower_bound", 510, Optional(Text("bytes"))), Field("upper_bound", 511, Optional(Text("bytes")))), 508))),
            Field("key_metadata", 519, Optional(Text("bytes")))
        };
        if (formatVersion >= 3) fields.Add(Field("first_row_id", 520, Optional(Text("long"))));
        return Record("manifest_file", fields.ToArray());
    }

    public static JsonObject TableSchema(IcebergSchema schema)
    {
        var result = (JsonObject)IcebergType(schema.Fields);
        result["schema-id"] = schema.SchemaId;
        if (schema.IdentifierFieldIds.Count > 0) result["identifier-field-ids"] = new JsonArray(schema.IdentifierFieldIds.Select(id => (JsonNode?)JsonValue.Create(id)).ToArray());
        return result;
    }

    public static JsonArray PartitionSpec(IcebergPartitionSpec spec) => new(spec.Fields.Select(field =>
    {
        var obj = new JsonObject
        {
            ["field-id"] = field.FieldId,
            ["name"] = field.Name,
            ["transform"] = field.Transform
        };
        if (field.SourceIds is { Count: > 1 } ids)
            obj["source-ids"] = new JsonArray(ids.Select(id => (JsonNode?)JsonValue.Create(id)).ToArray());
        else
            obj["source-id"] = field.SourceId;
        return (JsonNode?)obj;
    }).ToArray());

    public static IcebergPrimitiveType PartitionType(IcebergSchema schema, IcebergPartitionField field)
    {
        if (field.Transform == "void")
            return schema.FindField(field.SourceId)?.Type as IcebergPrimitiveType ?? new IcebergPrimitiveType("int");
        if (schema.FindField(field.SourceId)?.Type is not IcebergPrimitiveType source)
            throw new InvalidDataException("Partition transform source must be an existing primitive field.");
        string transform = field.Transform;
        if (transform == "identity") return source;
        if (transform is "year" or "month" or "day" or "hour")
        {
            if (source.Name is not ("date" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns") || transform == "hour" && source.Name == "date")
                throw new InvalidDataException("Temporal partition transform has an invalid source type.");
            return new IcebergPrimitiveType("int");
        }
        if (TryParameter(transform, "bucket", out _))
        {
            if (source.Name is "boolean" or "float" or "double") throw new InvalidDataException("Bucket transform has an invalid source type.");
            return new IcebergPrimitiveType("int");
        }
        if (TryParameter(transform, "truncate", out _))
        {
            if (source.Name is not ("int" or "long" or "string" or "binary") && source.Precision is null)
                throw new InvalidDataException("Truncate transform has an invalid source type.");
            return source;
        }
        throw new NotSupportedException($"Unsupported partition transform '{transform}'.");
    }

    public static int DecimalSize(int precision) => checked((int)((BigInteger.Pow(10, precision) - 1).GetBitLength() + 8) / 8);

    private static JsonNode Primitive(IcebergPrimitiveType type, int id)
    {
        if (type.Precision is { } precision) return new JsonObject
        {
            ["type"] = "fixed", ["name"] = "decimal_" + id, ["size"] = DecimalSize(precision),
            ["logicalType"] = "decimal", ["precision"] = precision, ["scale"] = type.Scale
        };
        if (type.Length is { } length) return new JsonObject { ["type"] = "fixed", ["name"] = "fixed_" + id, ["size"] = length };
        return type.Name switch
        {
            "date" => new JsonObject { ["type"] = "int", ["logicalType"] = "date" },
            "time" => new JsonObject { ["type"] = "long", ["logicalType"] = "time-micros" },
            "timestamp" or "timestamptz" => new JsonObject { ["type"] = "long", ["logicalType"] = "timestamp-micros", ["adjust-to-utc"] = type.Name == "timestamptz" },
            "timestamp_ns" or "timestamptz_ns" => new JsonObject { ["type"] = "long", ["logicalType"] = "timestamp-nanos", ["adjust-to-utc"] = type.Name == "timestamptz_ns" },
            "uuid" => new JsonObject { ["type"] = "fixed", ["name"] = "uuid_" + id, ["size"] = 16, ["logicalType"] = "uuid" },
            "binary" => Text("bytes"),
            "boolean" or "int" or "long" or "float" or "double" or "string" => Text(type.Name),
            _ => throw new NotSupportedException($"Unsupported partition type '{type.Name}'.")
        };
    }

    private static JsonNode IcebergType(IcebergType type) => type switch
    {
        IcebergPrimitiveType primitive => Text(primitive.Name),
        IcebergStructType structure => IcebergType(structure.Fields),
        IcebergListType list => new JsonObject { ["type"] = "list", ["element-id"] = list.ElementId, ["element-required"] = list.ElementRequired, ["element"] = IcebergType(list.ElementType) },
        IcebergMapType map => new JsonObject { ["type"] = "map", ["key-id"] = map.KeyId, ["key"] = IcebergType(map.KeyType), ["value-id"] = map.ValueId, ["value-required"] = map.ValueRequired, ["value"] = IcebergType(map.ValueType) },
        _ => throw new NotSupportedException("Unsupported Iceberg schema type.")
    };

    private static JsonNode IcebergType(IReadOnlyList<IcebergNestedField> fields) => new JsonObject
    {
        ["type"] = "struct", ["fields"] = new JsonArray(fields.Select(field =>
        {
            var json = new JsonObject { ["id"] = field.Id, ["name"] = field.Name, ["required"] = field.Required, ["type"] = IcebergType(field.Type) };
            if (field.Doc is not null) json["doc"] = field.Doc;
            if (field.InitialDefault.HasValue) json["initial-default"] = JsonNode.Parse(field.InitialDefault.Value.GetRawText());
            if (field.WriteDefault.HasValue) json["write-default"] = JsonNode.Parse(field.WriteDefault.Value.GetRawText());
            return (JsonNode?)json;
        }).ToArray())
    };

    private static bool TryParameter(string transform, string name, out int parameter)
    {
        parameter = 0;
        return transform.StartsWith(name + "[", StringComparison.Ordinal) && transform.EndsWith(']') &&
            int.TryParse(transform.AsSpan(name.Length + 1, transform.Length - name.Length - 2),
                System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out parameter) && parameter > 0;
    }

    private static void ValidateName(string name)
    {
        if (name.Length == 0 || !(char.IsAsciiLetter(name[0]) || name[0] == '_') || name.Any(c => !(char.IsAsciiLetterOrDigit(c) || c == '_')))
            throw new NotSupportedException($"Partition field '{name}' is not an Avro-compatible name.");
    }

    private static JsonObject Record(string name, params JsonObject[] fields) => new() { ["type"] = "record", ["name"] = name, ["fields"] = new JsonArray(fields.Cast<JsonNode?>().ToArray()) };
    private static JsonObject Field(string name, int id, JsonNode type)
    {
        var field = new JsonObject { ["name"] = name, ["type"] = type, ["field-id"] = id };
        if (type is JsonArray) field["default"] = null;
        return field;
    }
    private static JsonObject Map(int keyId, int valueId, string valueType) => new()
    {
        ["type"] = "array", ["logicalType"] = "map", ["items"] = Record($"k{keyId}_v{valueId}", Field("key", keyId, Text("int")), Field("value", valueId, Text(valueType)))
    };
    private static JsonObject Array(JsonNode type, int elementId) => new() { ["type"] = "array", ["items"] = type, ["element-id"] = elementId };
    private static JsonArray Optional(JsonNode type) => new(Text("null"), type);
    private static JsonNode Text(string value) => JsonValue.Create(value)!;
}
