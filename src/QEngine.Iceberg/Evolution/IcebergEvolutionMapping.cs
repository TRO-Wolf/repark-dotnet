using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>Updates legacy names within their field-ID parent scope without discarding mapping extensions.</summary>
internal sealed class IcebergEvolutionMapping
{
    private const string Property = "schema.name-mapping.default";
    private readonly JsonArray? _mapping;
    private readonly Dictionary<int, JsonObject> _entries = new();
    private readonly Dictionary<int, string[]> _schemaNames = new();

    private IcebergEvolutionMapping(IcebergTableMetadata metadata)
    {
        if (!metadata.Properties.TryGetValue(Property, out var json)) return;
        _mapping = JsonNode.Parse(json)!.AsArray();
        Index(_mapping);
        foreach (var field in metadata.CurrentSchema.Fields) Register(field);
    }

    internal static IcebergEvolutionMapping Load(IcebergTableMetadata metadata) => new(metadata);

    internal void Add(IReadOnlyList<int> parentIds, int fieldId, string name)
    {
        if (_mapping is null) return;
        EnsureEntry(Scope(parentIds), fieldId, [name]);
        _schemaNames[fieldId] = [name];
    }

    internal void Rename(IReadOnlyList<int> parentIds, int fieldId, string oldName, string newName)
    {
        if (_mapping is null) return;
        EnsureEntry(Scope(parentIds), fieldId, [oldName, newName]);
        _schemaNames[fieldId] = (_schemaNames.GetValueOrDefault(fieldId) ?? [oldName]).Append(newName)
            .Distinct(StringComparer.Ordinal).ToArray();
    }

    internal void Retain(IReadOnlyList<int> parentIds, IcebergNestedField field)
    {
        if (_mapping is null) return;
        RetainField(Scope(parentIds), field.Id, field.Name, field.Type);

        void RetainField(JsonArray scope, int id, string name, IcebergType type)
        {
            var entry = EnsureEntry(scope, id, [name]);
            if (type is IcebergPrimitiveType) return;
            var children = (entry["fields"] ??= new JsonArray()).AsArray();
            switch (type)
            {
                case IcebergStructType structure:
                    foreach (var child in structure.Fields) RetainField(children, child.Id, child.Name, child.Type);
                    break;
                case IcebergListType list:
                    RetainField(children, list.ElementId, "element", list.ElementType);
                    break;
                case IcebergMapType map:
                    RetainField(children, map.KeyId, "key", map.KeyType);
                    RetainField(children, map.ValueId, "value", map.ValueType);
                    break;
            }
        }
    }

    internal void Save(JsonObject root)
    {
        if (_mapping is not null) (root["properties"] ??= new JsonObject())[Property] = _mapping.ToJsonString();
    }

    private JsonArray Scope(IReadOnlyList<int> parentIds)
    {
        var scope = _mapping!;
        foreach (var id in parentIds)
        {
            if (!_schemaNames.TryGetValue(id, out var names))
                throw new ArgumentException($"Unknown legacy name mapping parent field ID {id}.");
            var entry = EnsureEntry(scope, id, names);
            scope = (entry["fields"] ??= new JsonArray()).AsArray();
        }
        return scope;
    }

    private JsonObject EnsureEntry(JsonArray scope, int id, IReadOnlyList<string> names)
    {
        // An ID found under a different parent cannot be copied into this scope: mapping IDs are global.
        if (_entries.TryGetValue(id, out var entry) && !ReferenceEquals(entry.Parent, scope))
            throw new ArgumentException($"Legacy name mapping field ID {id} belongs to a different parent.");
        foreach (var sibling in scope)
        {
            if (ReferenceEquals(sibling, entry)) continue;
            var aliases = sibling!["names"]!.AsArray();
            foreach (var name in names)
                if (aliases.Any(alias => alias!.GetValue<string>() == name))
                    throw new ArgumentException($"Cannot reassign the legacy name mapping for '{name}'.");
        }
        if (entry is null)
        {
            entry = new JsonObject { ["field-id"] = id, ["names"] = new JsonArray() };
            scope.Add(entry);
            _entries.Add(id, entry);
        }
        var mappedNames = entry["names"]!.AsArray();
        foreach (var name in names)
            if (!mappedNames.Any(alias => alias!.GetValue<string>() == name)) mappedNames.Add(name);
        return entry;
    }

    private void Index(JsonArray entries)
    {
        foreach (var node in entries)
        {
            var entry = node!.AsObject();
            if (entry["field-id"] is JsonNode id) _entries.Add(id.GetValue<int>(), entry);
            if (entry["fields"] is JsonArray children) Index(children);
        }
    }

    private void Register(IcebergNestedField field)
    {
        _schemaNames.Add(field.Id, [field.Name]);
        RegisterType(field.Type);
    }

    private void RegisterType(IcebergType type)
    {
        switch (type)
        {
            case IcebergStructType structure:
                foreach (var field in structure.Fields) Register(field);
                break;
            case IcebergListType list:
                _schemaNames.Add(list.ElementId, ["element"]);
                RegisterType(list.ElementType);
                break;
            case IcebergMapType map:
                _schemaNames.Add(map.KeyId, ["key"]);
                RegisterType(map.KeyType);
                _schemaNames.Add(map.ValueId, ["value"]);
                RegisterType(map.ValueType);
                break;
        }
    }
}
