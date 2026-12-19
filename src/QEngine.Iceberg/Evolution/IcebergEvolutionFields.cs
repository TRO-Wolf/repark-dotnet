using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>Original path bindings over a private, mutable schema clone.</summary>
internal sealed class IcebergEvolutionFields
{
    private readonly Dictionary<string, Field> paths = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Field> added = new(StringComparer.Ordinal);
    private readonly Dictionary<int, Field> ids = new();
    private readonly JsonArray rootFields;
    private readonly int formatVersion;

    internal IcebergEvolutionFields(JsonObject schema, IcebergSchema original, int formatVersion = 2)
    {
        this.formatVersion = formatVersion;
        rootFields = schema["fields"]!.AsArray();
        ReadFields(rootFields, [], "", isKey: false);

        void ReadFields(JsonArray fields, int[] parentIds, string? prefix, bool isKey)
        {
            foreach (var definition in fields.Cast<JsonObject>())
            {
                var name = definition["name"]!.GetValue<string>();
                // Dotted names may exist in imported metadata, but are never path segments.
                var path = prefix is not null && !name.Contains('.') ? prefix + name : null;
                Read(new Field(original.FindField(definition["id"]!.GetValue<int>())!, parentIds,
                    definition, fields, definition, "type", isKey), path);
            }
        }
        void Read(Field field, string? path)
        {
            ids.Add(field.Id, field);
            if (path is not null && !paths.TryAdd(path, field))
                throw new ArgumentException($"Ambiguous Iceberg schema path '{path}'.");
            var parents = field.ParentIds.Append(field.Id).ToArray();
            var prefix = path is null ? null : path + ".";
            switch (field.Type)
            {
                case IcebergStructType:
                    ReadFields(field.TypeOwner[field.TypeProperty]!["fields"]!.AsArray(), parents, prefix, field.IsKey);
                    break;
                case IcebergListType list:
                    ReadSynthetic(list.ElementId, "element", isKey: field.IsKey);
                    break;
                case IcebergMapType map:
                    ReadSynthetic(map.KeyId, "key", isKey: true);
                    ReadSynthetic(map.ValueId, "value", isKey: field.IsKey);
                    break;
            }
            void ReadSynthetic(int id, string name, bool isKey)
            {
                Read(new Field(original.FindField(id)!, parents, null, null,
                    field.TypeOwner[field.TypeProperty]!.AsObject(), name, isKey), prefix is null ? null : prefix + name);
            }
        }
    }

    internal Field? TryResolve(string path) => paths.GetValueOrDefault(path);

    internal Field Resolve(string path, bool allowAdded = false) => TryResolve(path) ??
        (allowAdded ? added.GetValueOrDefault(path) : null) ??
        throw new ArgumentException($"Column '{path}' does not exist in the base Iceberg schema.");

    internal (JsonArray Fields, IReadOnlyList<int> Ids) Parent(string path)
    {
        var separator = path.LastIndexOf('.');
        if (separator < 0) return (rootFields, Array.Empty<int>());
        var parent = Resolve(path[..separator]);
        if (parent.IsKey) throw new ArgumentException("Iceberg map keys and their descendants cannot evolve.");
        if (parent.Type is not IcebergStructType) throw new ArgumentException("New Iceberg fields require an existing struct parent.");
        return (parent.TypeOwner[parent.TypeProperty]!["fields"]!.AsArray(), parent.ParentIds.Append(parent.Id).ToArray());
    }

    internal void Add(string path, (JsonArray Fields, IReadOnlyList<int> Ids) parent, JsonObject definition)
    {
        var schema = new JsonObject { ["type"] = "struct", ["schema-id"] = 0, ["fields"] = new JsonArray(definition.DeepClone()) };
        IcebergNestedField parsed;
        try { parsed = new IcebergSchemaReader(formatVersion >= 3).Read(JsonSerializer.SerializeToElement(schema)).Fields.Single(); }
        catch (JsonException error) { throw new ArgumentException("Added Iceberg type exceeds the schema nesting limit.", nameof(definition), error); }
        var field = new Field(parsed,
            parent.Ids.ToArray(), definition, parent.Fields, definition, "type", isKey: false);
        if (!added.TryAdd(path, field)) throw new ArgumentException($"Iceberg column '{path}' was already added.");
        ids.Add(parsed.Id, field);
        parent.Fields.Add(definition);
    }

    internal HashSet<int> ProtectedAncestors(IEnumerable<int> sourceIds)
    {
        var protectedIds = new HashSet<int>();
        foreach (var id in sourceIds)
        {
            // Historical specs can refer to fields no longer present in the current schema.
            if (!ids.TryGetValue(id, out var field)) continue;
            protectedIds.Add(id);
            protectedIds.UnionWith(field.ParentIds);
        }
        return protectedIds;
    }

    internal void ValidateDrops(IEnumerable<int> removed)
    {
        // Check the final shape so an atomic drop and replacement may change a struct's only child.
        if (removed.Any(id => ids[id].Siblings!.Count == 0))
            throw new ArgumentException("Iceberg structs require at least one field.");
    }

    internal sealed class Field(IcebergNestedField original, int[] parentIds, JsonObject? definition, JsonArray? siblings,
        JsonObject typeOwner, string typeProperty, bool isKey)
    {
        internal int Id => original.Id;
        internal IcebergType Type => original.Type;
        internal int[] ParentIds => parentIds;
        internal JsonObject? Definition => definition;
        internal JsonArray? Siblings => siblings;
        internal JsonObject TypeOwner => typeOwner;
        internal string TypeProperty => typeProperty;
        internal bool IsKey => isKey;

        internal void MakeOptional()
        {
            if (Definition is not null) Definition["required"] = false;
            else TypeOwner[TypeProperty + "-required"] = false;
        }

        internal void Promote(string type)
        {
            if (TypeOwner[TypeProperty] is JsonObject primitive) primitive["type"] = type;
            else TypeOwner[TypeProperty] = type;
        }
    }
}
