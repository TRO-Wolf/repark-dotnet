using System.Text.Json;

namespace QEngine.Iceberg;

// Writer-schema decoding deliberately retains field IDs. A renamed field resolves by ID;
// field order, optional unions and additional writer fields do not affect projection.
internal sealed class AvroSchema
{
    public required string Kind { get; init; }
    public List<AvroField> Fields { get; } = [];
    public List<AvroSchema> Branches { get; } = [];
    public AvroSchema? Items { get; set; }
    public int Size { get; set; }
    public string[] Symbols { get; set; } = [];

    public AvroField? FindField(string name, int id) => Fields.Find(field => field.Id == id)
        ?? Fields.Find(field => field.Id is null && field.Name == name);

    public static AvroSchema Parse(byte[] json, int maxDepth)
    {
        try
        {
            using var doc = JsonDocument.Parse(json, new JsonDocumentOptions { MaxDepth = maxDepth });
            return new Parser(maxDepth).Parse(doc.RootElement, "", 0);
        }
        catch (Exception error) when (error is JsonException or InvalidOperationException or FormatException or OverflowException)
        { throw new InvalidDataException("Invalid Avro writer schema.", error); }
    }

    private sealed class Parser(int maxDepth)
    {
        private readonly Dictionary<string, AvroSchema> names = new(StringComparer.Ordinal);

        public AvroSchema Parse(JsonElement json, string ns, int depth)
        {
            if (depth >= maxDepth) throw new InvalidDataException("Avro schema nesting exceeds its limit.");
            if (json.ValueKind == JsonValueKind.String)
            {
                var name = json.GetString()!;
                if (name is "null" or "boolean" or "int" or "long" or "float" or "double" or "bytes" or "string")
                    return new AvroSchema { Kind = name };
                if (names.TryGetValue(FullName(name, ns), out var named)) return named;
                throw new InvalidDataException($"Unknown Avro schema name '{name}'.");
            }
            if (json.ValueKind == JsonValueKind.Array)
            {
                var union = new AvroSchema { Kind = "union" };
                foreach (var branch in json.EnumerateArray()) union.Branches.Add(Parse(branch, ns, depth + 1));
                if (union.Branches.Count == 0) throw new InvalidDataException("Empty Avro union.");
                return union;
            }
            if (json.ValueKind != JsonValueKind.Object || !json.TryGetProperty("type", out var type))
                throw new InvalidDataException("Avro schema must contain a type.");
            if (type.ValueKind != JsonValueKind.String) return Parse(type, ns, depth + 1);
            string kind = type.GetString()!;
            if (kind is not ("record" or "enum" or "fixed" or "array" or "map")) return Parse(type, ns, depth + 1);
            var schema = new AvroSchema { Kind = kind };
            if (kind is "record" or "enum" or "fixed")
            {
                var name = RequiredString(json, "name");
                if (json.TryGetProperty("namespace", out var namespaceJson)) ns = namespaceJson.GetString() ?? "";
                var fullName = FullName(name, ns);
                if (!names.TryAdd(fullName, schema)) throw new InvalidDataException($"Duplicate Avro type '{fullName}'.");
                int dot = fullName.LastIndexOf('.');
                ns = dot < 0 ? "" : fullName[..dot];
                if (json.TryGetProperty("aliases", out var aliases))
                    foreach (var alias in aliases.EnumerateArray())
                        if (!names.TryAdd(FullName(alias.GetString()!, ns), schema))
                            throw new InvalidDataException("Duplicate Avro type alias.");
            }
            if (kind == "record")
            {
                if (!json.TryGetProperty("fields", out var fields) || fields.ValueKind != JsonValueKind.Array)
                    throw new InvalidDataException("Avro record requires fields.");
                HashSet<string> seenNames = new(StringComparer.Ordinal);
                HashSet<int> seenIds = [];
                foreach (var field in fields.EnumerateArray())
                {
                    string name = RequiredString(field, "name");
                    int? id = null;
                    if (field.TryGetProperty("field-id", out var fieldId))
                    {
                        if (!fieldId.TryGetInt32(out int parsed) || parsed < 0) throw new InvalidDataException("Invalid Avro field ID.");
                        id = parsed;
                        if (!seenIds.Add(parsed)) throw new InvalidDataException("Duplicate Avro field ID.");
                    }
                    if (!seenNames.Add(name)) throw new InvalidDataException("Duplicate Avro field name.");
                    if (!field.TryGetProperty("type", out var fieldType)) throw new InvalidDataException("Avro field requires type.");
                    schema.Fields.Add(new AvroField(name, id, Parse(fieldType, ns, depth + 1)));
                }
            }
            else if (kind == "fixed")
            {
                if (!json.TryGetProperty("size", out var size) || !size.TryGetInt32(out int parsed) || parsed <= 0)
                    throw new InvalidDataException("Invalid Avro fixed size.");
                schema.Size = parsed;
            }
            else if (kind == "enum")
            {
                if (!json.TryGetProperty("symbols", out var symbols) || symbols.ValueKind != JsonValueKind.Array)
                    throw new InvalidDataException("Avro enum requires symbols.");
                schema.Symbols = symbols.EnumerateArray().Select(x => x.GetString() ?? throw new InvalidDataException("Invalid Avro symbol.")).ToArray();
                if (schema.Symbols.Length == 0 || schema.Symbols.Distinct(StringComparer.Ordinal).Count() != schema.Symbols.Length)
                    throw new InvalidDataException("Invalid Avro enum symbols.");
            }
            else
            {
                string property = kind == "array" ? "items" : "values";
                if (!json.TryGetProperty(property, out var itemType)) throw new InvalidDataException("Missing Avro collection type.");
                schema.Items = Parse(itemType, ns, depth + 1);
            }
            return schema;
        }

        private static string FullName(string name, string ns) => name.Contains('.') || ns.Length == 0 ? name : ns + "." + name;
        private static string RequiredString(JsonElement json, string property) =>
            json.TryGetProperty(property, out var value) && value.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(value.GetString())
                ? value.GetString()! : throw new InvalidDataException($"Avro schema requires '{property}'.");
    }
}

internal sealed record AvroField(string Name, int? Id, AvroSchema Schema);

internal sealed class AvroRecord(AvroSchema schema, object?[] values)
{
    public AvroSchema Schema { get; } = schema;
    public object?[] Values { get; } = values;

    public bool TryGet(string name, int id, out object? value)
    {
        // IDs take precedence over names, including when another field reused a historic name.
        int index = Schema.Fields.FindIndex(field => field.Id == id);
        if (index < 0) index = Schema.Fields.FindIndex(field => field.Id is null && field.Name == name);
        value = index < 0 ? null : Values[index];
        return index >= 0;
    }

    public object? Get(string name, int id) => TryGet(name, id, out var value) ? value : null;
}
