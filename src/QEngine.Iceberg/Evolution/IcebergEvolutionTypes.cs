using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>ID-free addition descriptors. Only the catalog assigns IDs, including collection IDs.</summary>
internal static class IcebergEvolutionTypes
{
    internal static string Normalize(string type)
    {
        ArgumentNullException.ThrowIfNull(type);
        if (type.Length > 1_048_576) throw new ArgumentException("Iceberg addition type descriptors exceed the size limit.");
        if (!type.TrimStart().StartsWith('{')) return IcebergPrimitiveType.Parse(type).Name;
        try
        {
            using var document = JsonDocument.Parse(type);
            var count = 0;
            var normalized = Read(document.RootElement, 0);
            return normalized is JsonValue value ? value.GetValue<string>() : normalized.ToJsonString();

            JsonNode Read(JsonElement node, int depth)
            {
                if (++count > 1024 || depth > 32)
                    throw new ArgumentException("Iceberg addition types allow at most 1024 type nodes and 32 nesting levels.");
                if (node.ValueKind == JsonValueKind.String)
                    return JsonValue.Create(IcebergPrimitiveType.Parse(node.GetString()!).Name)!;
                if (node.ValueKind != JsonValueKind.Object || !node.TryGetProperty("type", out var kind) || kind.ValueKind != JsonValueKind.String)
                    throw new ArgumentException("Iceberg addition types require a primitive or an ID-free type object.");
                switch (kind.GetString())
                {
                    case "struct":
                        Properties(node, "type", "fields");
                        if (!node.TryGetProperty("fields", out var fields) || fields.ValueKind != JsonValueKind.Array || fields.GetArrayLength() == 0)
                            throw new ArgumentException("Added Iceberg structs require at least one field.");
                        var children = new JsonArray();
                        var names = new HashSet<string>(StringComparer.Ordinal);
                        foreach (var field in fields.EnumerateArray())
                        {
                            Properties(field, "name", "required", "type");
                            if (!field.TryGetProperty("name", out var name) || name.ValueKind != JsonValueKind.String)
                                throw new ArgumentException("Added Iceberg fields require names.");
                            var text = name.GetString()!;
                            IcebergSchemaEvolution.Name(text);
                            if (!names.Add(text)) throw new ArgumentException($"Duplicate added Iceberg field '{text}'.");
                            children.Add(new JsonObject
                            {
                                ["name"] = text, ["required"] = Required(field, "required"),
                                ["type"] = Read(Member(field, "type"), depth + 1)
                            });
                        }
                        return new JsonObject { ["type"] = "struct", ["fields"] = children };
                    case "list":
                        Properties(node, "type", "element", "element-required");
                        return new JsonObject
                        {
                            ["type"] = "list", ["element-required"] = Required(node, "element-required"),
                            ["element"] = Read(Member(node, "element"), depth + 1)
                        };
                    case "map":
                        Properties(node, "type", "key", "value", "value-required");
                        var key = Read(Member(node, "key"), depth + 1);
                        if (key is not JsonValue) throw new ArgumentException("Added Iceberg map keys must be primitive types.");
                        return new JsonObject
                        {
                            ["type"] = "map", ["key"] = key, ["value-required"] = Required(node, "value-required"),
                            ["value"] = Read(Member(node, "value"), depth + 1)
                        };
                    default:
                        Properties(node, "type");
                        return JsonValue.Create(IcebergPrimitiveType.Parse(kind.GetString()!).Name)!;
                }
            }
        }
        catch (JsonException error) { throw new ArgumentException("Invalid Iceberg addition type JSON.", nameof(type), error); }
        catch (Exception error) when (error is InvalidDataException or NotSupportedException)
        {
            throw new ArgumentException($"Invalid Iceberg addition type: {error.Message}", nameof(type), error);
        }
    }

    internal static JsonObject Field(string name, string normalizedType, IReadOnlyList<int> parentIds,
        IcebergEvolutionMapping mapping, ref int lastId, bool required = false,
        JsonElement? initialDefault = null, JsonElement? writeDefault = null)
    {
        var nextId = lastId;
        var type = normalizedType.StartsWith('{') ? JsonNode.Parse(normalizedType)! : JsonValue.Create(normalizedType)!;
        var field = Create(name, required: required, type, parentIds);
        if (initialDefault.HasValue)
            field["initial-default"] = JsonNode.Parse(initialDefault.Value.GetRawText());
        if (writeDefault.HasValue)
            field["write-default"] = JsonNode.Parse(writeDefault.Value.GetRawText());
        lastId = nextId;
        return field;

        JsonObject Create(string fieldName, bool required, JsonNode fieldType, IReadOnlyList<int> parents)
        {
            var id = Allocate(parents, fieldName);
            return new JsonObject
            {
                ["id"] = id, ["name"] = fieldName, ["required"] = required,
                ["type"] = Materialize(fieldType, parents.Append(id).ToArray())
            };
        }
        int Allocate(IReadOnlyList<int> parents, string fieldName)
        {
            if (nextId >= int.MaxValue - 200) throw new ArgumentException("Iceberg schema field IDs are exhausted.");
            var id = ++nextId;
            mapping.Add(parents, id, fieldName);
            return id;
        }
        JsonNode Materialize(JsonNode node, IReadOnlyList<int> parents)
        {
            if (node is not JsonObject definition) return node.DeepClone();
            switch (definition["type"]!.GetValue<string>())
            {
                case "struct":
                    var children = new JsonArray();
                    foreach (var child in definition["fields"]!.AsArray())
                        children.Add(Create(child!["name"]!.GetValue<string>(), child["required"]!.GetValue<bool>(), child["type"]!, parents));
                    return new JsonObject { ["type"] = "struct", ["fields"] = children };
                case "list":
                    var elementId = Allocate(parents, "element");
                    return new JsonObject
                    {
                        ["type"] = "list", ["element-id"] = elementId, ["element-required"] = definition["element-required"]!.GetValue<bool>(),
                        ["element"] = Materialize(definition["element"]!, parents.Append(elementId).ToArray())
                    };
                default:
                    var keyId = Allocate(parents, "key");
                    var valueId = Allocate(parents, "value");
                    return new JsonObject
                    {
                        ["type"] = "map", ["key-id"] = keyId, ["key"] = definition["key"]!.DeepClone(),
                        ["value-id"] = valueId, ["value-required"] = definition["value-required"]!.GetValue<bool>(),
                        ["value"] = Materialize(definition["value"]!, parents.Append(valueId).ToArray())
                    };
            }
        }
    }

    private static JsonElement Member(JsonElement node, string name) => node.TryGetProperty(name, out var value)
        ? value : throw new ArgumentException($"Missing Iceberg addition type property '{name}'.");

    private static bool Required(JsonElement node, string name)
    {
        if (!node.TryGetProperty(name, out var value)) return false;
        if (value.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
            throw new ArgumentException($"Iceberg addition property '{name}' must be boolean.");
        return value.GetBoolean();
    }

    private static void Properties(JsonElement node, params string[] allowed)
    {
        if (node.ValueKind != JsonValueKind.Object) throw new ArgumentException("Iceberg addition fields require objects.");
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var property in node.EnumerateObject())
            if (!allowed.Contains(property.Name, StringComparer.Ordinal) || !seen.Add(property.Name))
                throw new ArgumentException($"Unexpected or duplicate Iceberg addition property '{property.Name}'; IDs are assigned by the catalog.");
    }
}
