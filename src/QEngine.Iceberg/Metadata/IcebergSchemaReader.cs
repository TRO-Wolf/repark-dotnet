using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using static QEngine.Iceberg.MetadataJson;

namespace QEngine.Iceberg;

internal sealed class IcebergSchemaReader(bool inspectionOnly = false)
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
            // Column defaults have v3 semantics. Silently ignoring them would return incorrect values for old files.
            if (!inspectionOnly && (Optional(value, "initial-default").HasValue || Optional(value, "write-default").HasValue))
                throw new NotSupportedException("Iceberg v3 column defaults are not supported by the v2 reader.");
            var doc = Optional(value, "doc");
            var field = new IcebergNestedField(id, name, required, type, doc.HasValue ? String(doc.Value) : null, aliases);
            Register(field, path);
            if (identifierEligible && required && type is IcebergPrimitiveType && type.Name is not ("float" or "double"))
                _identifierEligible.Add(id);
            return field;
        });
    }

    private IcebergType ReadType(JsonElement value, string prefix, bool identifierEligible)
    {
        if (value.ValueKind == JsonValueKind.String) return ReadPrimitive(String(value));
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
                Register(new IcebergNestedField(id, "element", required, type), prefix + "element");
                return new IcebergListType(id, required, type);
            }
            case "map":
            {
                var keyId = FieldId(Required(value, "key-id"));
                var keyType = ReadType(Required(value, "key"), prefix + "key.", false);
                var valueId = FieldId(Required(value, "value-id"));
                var valueRequired = Bool(value, "value-required");
                var valueType = ReadType(Required(value, "value"), prefix + "value.", false);
                Register(new IcebergNestedField(keyId, "key", true, keyType), prefix + "key");
                Register(new IcebergNestedField(valueId, "value", valueRequired, valueType), prefix + "value");
                return new IcebergMapType(keyId, keyType, valueId, valueRequired, valueType);
            }
            default:
                // Java accepts primitive types in the object form as well as their canonical string form.
                return ReadPrimitive(kind);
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

    internal static IcebergPrimitiveType ReadPrimitive(string text)
    {
        if (text is "boolean" or "int" or "long" or "float" or "double" or "date" or "time" or
            "timestamp" or "timestamptz" or "string" or "uuid" or "binary")
            return new IcebergPrimitiveType(text);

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
            throw Error($"Malformed parameterized type '{text}'.");
        throw new NotSupportedException($"Unsupported Iceberg v2 type '{text}'.");
    }
}
