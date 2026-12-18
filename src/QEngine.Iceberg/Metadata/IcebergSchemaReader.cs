using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using static QEngine.Iceberg.MetadataJson;

namespace QEngine.Iceberg;

internal sealed class IcebergSchemaReader(bool inspectionOnly = false, int formatVersion = 2)
{
    // Iceberg reserves the highest 200 field IDs for metadata columns.
    private const int MaxFieldId = int.MaxValue - 200;
    private readonly Dictionary<int, IcebergNestedField> _fields = new();
    private readonly HashSet<string> _paths = new(StringComparer.Ordinal);
    private readonly HashSet<int> _identifierEligible = new();

    internal IcebergSchema Read(JsonElement value)
    {
        if (Text(value, "type") != "struct") throw Error("A schema must be a struct.");
        var id = Int(value, "schema-id");
        var fields = ReadFields(Required(value, "fields"), "", true);
        var identifiers = Array(value, "identifier-field-ids", FieldId);
        if (identifiers.Distinct().Count() != identifiers.Count) throw Error("Duplicate identifier field IDs.");
        foreach (var identifier in identifiers)
            if (!_identifierEligible.Contains(identifier))
                throw Error($"Identifier field {identifier} must be a required primitive other than float/double, under required structs.");
        return new IcebergSchema(id, fields, identifiers, _fields);
    }

    private IReadOnlyList<IcebergNestedField> ReadFields(JsonElement values, string prefix, bool identifierEligible)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        return Array(values, value =>
        {
            var id = FieldId(Required(value, "id"));
            var name = Text(value, "name");
            var required = Bool(value, "required");
            var aliases = Array(value, "aliases", String);
            foreach (var alias in aliases.Prepend(name))
            {
                if (string.IsNullOrWhiteSpace(alias) || alias.Any(char.IsControl) || !names.Add(alias))
                    throw Error($"Conflicting field name or alias '{alias}'.");
            }
            var path = prefix + name;
            var type = ReadType(Required(value, "type"), path + ".", identifierEligible && required);
            if (required && type is IcebergPrimitiveType { Name: "unknown" })
                throw Error("Iceberg 'unknown' fields must be optional.");
            var initialDefault = Optional(value, "initial-default");
            var writeDefault = Optional(value, "write-default");
            if (!inspectionOnly && formatVersion < 3 && (initialDefault.HasValue || writeDefault.HasValue))
                throw new NotSupportedException("Iceberg v3 column defaults are not supported by the v2 reader.");
            if (initialDefault.HasValue && formatVersion >= 3)
                IcebergDefaultValues.Validate(type, initialDefault.Value, required);
            if (writeDefault.HasValue && formatVersion >= 3)
                IcebergDefaultValues.Validate(type, writeDefault.Value, required);
            var doc = Optional(value, "doc");
            var field = new IcebergNestedField(id, name, required, type, doc.HasValue ? String(doc.Value) : null, aliases,
                initialDefault?.Clone(), writeDefault?.Clone());
            Register(field, path);
            if (identifierEligible && required && type is IcebergPrimitiveType &&
                type.Name is not ("float" or "double" or "unknown" or "variant") &&
                !type.Name.StartsWith("geometry", StringComparison.Ordinal) &&
                !type.Name.StartsWith("geography", StringComparison.Ordinal))
                _identifierEligible.Add(id);
            return field;
        });
    }

    private IcebergType ReadType(JsonElement value, string prefix, bool identifierEligible)
    {
        if (value.ValueKind == JsonValueKind.String) return ReadPrimitive(String(value), formatVersion);
        var kind = Text(value, "type");
        switch (kind)
        {
            case "struct":
                return new IcebergStructType(ReadFields(Required(value, "fields"), prefix, identifierEligible));
            case "list":
            {
                var id = FieldId(Required(value, "element-id"));
                var required = Bool(value, "element-required");
                var type = ReadType(Required(value, "element"), prefix + "element.", false);
                if (required && type is IcebergPrimitiveType { Name: "unknown" })
                    throw Error("Iceberg list elements of type 'unknown' must be optional.");
                Register(new IcebergNestedField(id, "element", required, type), prefix + "element");
                return new IcebergListType(id, required, type);
            }
            case "map":
            {
                var keyId = FieldId(Required(value, "key-id"));
                var keyType = ReadType(Required(value, "key"), prefix + "key.", false);
                if (keyType is IcebergPrimitiveType { Name: "unknown" })
                    throw Error("Iceberg map keys cannot have type 'unknown'.");
                var valueId = FieldId(Required(value, "value-id"));
                var valueRequired = Bool(value, "value-required");
                var valueType = ReadType(Required(value, "value"), prefix + "value.", false);
                if (valueRequired && valueType is IcebergPrimitiveType { Name: "unknown" })
                    throw Error("Iceberg map values of type 'unknown' must be optional.");
                Register(new IcebergNestedField(keyId, "key", true, keyType), prefix + "key");
                Register(new IcebergNestedField(valueId, "value", valueRequired, valueType), prefix + "value");
                return new IcebergMapType(keyId, keyType, valueId, valueRequired, valueType);
            }
            default:
                return ReadPrimitive(kind, formatVersion);
        }
    }

    private void Register(IcebergNestedField field, string path)
    {
        if (!_fields.TryAdd(field.Id, field)) throw Error($"Duplicate schema field ID {field.Id}.");
        if (!_paths.Add(path)) throw Error($"Conflicting schema field path '{path}'.");
    }

    internal static int FieldId(JsonElement value)
    {
        var id = Long(value);
        if (id is <= 0 or > MaxFieldId) throw Error($"Field ID must be between 1 and {MaxFieldId}.");
        return (int)id;
    }

    internal static IcebergPrimitiveType ReadPrimitive(string text, int formatVersion = 3)
    {
        if (text is "boolean" or "int" or "long" or "float" or "double" or "date" or "time" or
            "timestamp" or "timestamptz" or "string" or "uuid" or "binary")
            return new IcebergPrimitiveType(text);

        if (text is "timestamp_ns" or "timestamptz_ns" or "unknown" or "variant")
        {
            if (formatVersion < 3) throw new NotSupportedException($"Iceberg type '{text}' requires format version 3.");
            return new IcebergPrimitiveType(text);
        }

        if (text == "geometry")
        {
            if (formatVersion < 3) throw new NotSupportedException("Iceberg 'geometry' type requires format version 3.");
            return new IcebergPrimitiveType("geometry", crs: "OGC:CRS84");
        }
        if (text.StartsWith("geometry(", StringComparison.Ordinal) && text.EndsWith(')'))
        {
            if (formatVersion < 3) throw new NotSupportedException("Iceberg 'geometry' type requires format version 3.");
            string crs = text["geometry(".Length..^1].Trim();
            if (crs.Length == 0) throw Error("Iceberg geometry CRS parameter cannot be empty.");
            ValidateBalancedGeospatial(crs);
            return new IcebergPrimitiveType($"geometry({crs})", crs: crs);
        }

        if (text == "geography")
        {
            if (formatVersion < 3) throw new NotSupportedException("Iceberg 'geography' type requires format version 3.");
            return new IcebergPrimitiveType("geography", crs: "OGC:CRS84", algorithm: "spherical");
        }
        if (text.StartsWith("geography(", StringComparison.Ordinal) && text.EndsWith(')'))
        {
            if (formatVersion < 3) throw new NotSupportedException("Iceberg 'geography' type requires format version 3.");
            string inner = text["geography(".Length..^1].Trim();
            if (inner.Length == 0) throw Error("Iceberg geography parameters cannot be empty.");
            var parts = SplitTopLevelArgs(inner);
            if (parts.Count is 0 or > 2 || parts[0].Length == 0 || (parts.Count == 2 && parts[1].Length == 0))
                throw Error($"Invalid Iceberg geography parameters in '{text}'.");
            string crs = parts[0];
            string algo = parts.Count == 2 ? parts[1].ToLowerInvariant() : "spherical";
            if (algo is not ("spherical" or "vincenty" or "thomas" or "andoyer" or "karney"))
                throw Error($"Unsupported Iceberg geography edge algorithm '{algo}'.");
            string canonical = parts.Count == 2 ? $"geography({crs}, {algo})" : $"geography({crs})";
            return new IcebergPrimitiveType(canonical, crs: crs, algorithm: algo);
        }

        var decimalMatch = Regex.Match(text, @"^decimal\(\s*([0-9]+)\s*,\s*([0-9]+)\s*\)$", RegexOptions.CultureInvariant);
        if (decimalMatch.Success && int.TryParse(decimalMatch.Groups[1].Value, CultureInfo.InvariantCulture, out var precision) &&
            int.TryParse(decimalMatch.Groups[2].Value, CultureInfo.InvariantCulture, out var scale))
        {
            if (precision is < 1 or > 38 || scale > precision) throw Error("Invalid decimal precision or scale.");
            return new IcebergPrimitiveType($"decimal({precision},{scale})", precision, scale);
        }
        var fixedMatch = Regex.Match(text, @"^fixed\[\s*([0-9]+)\s*\]$", RegexOptions.CultureInvariant);
        if (fixedMatch.Success && int.TryParse(fixedMatch.Groups[1].Value, CultureInfo.InvariantCulture, out var length))
        {
            if (length < 1) throw Error("Fixed length must be positive.");
            return new IcebergPrimitiveType($"fixed[{length}]", length: length);
        }
        if (text.StartsWith("decimal(", StringComparison.Ordinal) || text.StartsWith("fixed[", StringComparison.Ordinal))
            throw Error($"Invalid Iceberg primitive type parameters in '{text}'.");
        throw new NotSupportedException($"Unsupported Iceberg type '{text}'.");
    }

    private static void ValidateBalancedGeospatial(string text) => _ = SplitTopLevelArgs(text);

    private static List<string> SplitTopLevelArgs(string text)
    {
        var parts = new List<string>();
        int depthParen = 0, depthBracket = 0, depthBrace = 0;
        bool inQuotes = false;
        int start = 0;
        for (int i = 0; i < text.Length; i++)
        {
            char c = text[i];
            if (inQuotes)
            {
                if (c == '\\' && i + 1 < text.Length) { i++; continue; }
                if (c == '"') inQuotes = false;
                continue;
            }
            switch (c)
            {
                case '"': inQuotes = true; break;
                case '(': depthParen++; break;
                case ')': if (--depthParen < 0) throw Error("Unbalanced parentheses in geospatial type."); break;
                case '[': depthBracket++; break;
                case ']': if (--depthBracket < 0) throw Error("Unbalanced brackets in geospatial type."); break;
                case '{': depthBrace++; break;
                case '}': if (--depthBrace < 0) throw Error("Unbalanced braces in geospatial type."); break;
                case ',' when depthParen == 0 && depthBracket == 0 && depthBrace == 0:
                    parts.Add(text[start..i].Trim());
                    start = i + 1;
                    break;
            }
        }
        if (inQuotes || depthParen != 0 || depthBracket != 0 || depthBrace != 0)
            throw Error("Unbalanced delimiters in geospatial type.");
        parts.Add(text[start..].Trim());
        return parts;
    }
}
