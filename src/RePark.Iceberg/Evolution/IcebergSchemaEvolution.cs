using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

public sealed record IcebergSchemaChange(string Op, string Column, string? Type = null, string? To = null,
    string? RelativeTo = null, bool Required = false, JsonElement? InitialDefault = null, JsonElement? WriteDefault = null);

/// <summary>Pure, atomic evolution. Exact paths bind to the original field IDs throughout a change packet.</summary>
public static class IcebergSchemaEvolution
{
    public static IcebergTableMetadata Apply(IcebergTableMetadata metadata, IReadOnlyList<IcebergSchemaChange> changes)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        var normalized = Normalize(changes);
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        var schemas = root["schemas"]!.AsArray();
        var original = schemas.Single(schema => schema!["schema-id"]!.GetValue<int>() == metadata.CurrentSchemaId)!.AsObject();
        var candidate = original.DeepClone().AsObject();
        var fields = new IcebergEvolutionFields(candidate, metadata.CurrentSchema, metadata.FormatVersion);
        var dropped = normalized.Where(change => change.Op == "drop").Select(change => fields.Resolve(change.Column).Id).ToHashSet();
        var removed = new HashSet<int>();
        var promotions = new HashSet<int>();
        var sources = metadata.PartitionSpecs.SelectMany(spec => spec.Fields).SelectMany(field => field.EffectiveSourceIds)
            .Concat(metadata.SortOrders.SelectMany(order => order.Fields).SelectMany(field => field.EffectiveSourceIds)).ToHashSet();
        var protectedFields = fields.ProtectedAncestors(sources.Concat(metadata.CurrentSchema.IdentifierFieldIds));
        var identifierFields = fields.ProtectedAncestors(metadata.CurrentSchema.IdentifierFieldIds);
        var lastId = metadata.LastColumnId;
        var mapping = IcebergEvolutionMapping.Load(metadata);

        // Descendant changes must never disappear inside a dropped container, irrespective of packet order.
        foreach (var change in normalized)
        {
            if (change.Op == "add")
            {
                var parent = fields.Parent(change.Column);
                if (parent.Ids.Any(dropped.Contains)) throw new ArgumentException("Cannot add beneath a dropped Iceberg field.");
            }
            else
            {
                CheckDropped(change.Column, change.Op.StartsWith("move_", StringComparison.Ordinal));
                if (change.RelativeTo is not null) CheckDropped(change.RelativeTo, positioning: true);
            }
        }

        foreach (var change in normalized)
        {
            if (change.Op == "add")
            {
                var parent = fields.Parent(change.Column);
                var name = change.Column[(change.Column.LastIndexOf('.') + 1)..];
                if (parent.Fields.Any(field => field!["name"]!.GetValue<string>() == name))
                    throw new ArgumentException($"Iceberg column '{change.Column}' already exists.");
                if ((change.InitialDefault.HasValue || change.WriteDefault.HasValue) && metadata.FormatVersion < 3)
                    throw new NotSupportedException("Iceberg column defaults require format version 3.");
                if (change.Required)
                {
                    if (metadata.FormatVersion < 3)
                        throw new NotSupportedException("Adding required Iceberg columns with initial-default requires format version 3.");
                    if (!change.InitialDefault.HasValue || change.InitialDefault.Value.ValueKind == JsonValueKind.Null)
                        throw new ArgumentException($"Adding required Iceberg column '{change.Column}' requires a non-null initial-default.");
                }
                var definition = IcebergEvolutionTypes.Field(name, change.Type!, parent.Ids, mapping, ref lastId,
                    change.Required, change.InitialDefault, change.WriteDefault);
                fields.Add(change.Column, parent, definition);
                continue;
            }

            var target = fields.Resolve(change.Column, allowAdded: change.Op.StartsWith("move_", StringComparison.Ordinal));
            EnsurePresent(target);
            if (target.IsKey) throw new ArgumentException("Iceberg map keys and their descendants cannot evolve.");
            if (change.Op.StartsWith("move_", StringComparison.Ordinal))
            {
                if (target.Siblings is null) throw new ArgumentException("Synthetic element/value fields cannot be reordered.");
                var relative = change.RelativeTo is null ? null : fields.Resolve(change.RelativeTo, allowAdded: true);
                if (relative is not null)
                {
                    EnsurePresent(relative);
                    if (relative.IsKey || !ReferenceEquals(target.Siblings, relative.Siblings))
                        throw new ArgumentException("Schema reorder paths must identify sibling struct fields.");
                    if (relative.Id == target.Id) throw new ArgumentException("Cannot position an Iceberg field relative to itself.");
                }
                target.Siblings.Remove(target.Definition!);
                var position = relative is null ? 0 : target.Siblings.IndexOf(relative.Definition!);
                if (change.Op == "move_after") position++;
                target.Siblings.Insert(position, target.Definition!);
                continue;
            }

            switch (change.Op)
            {
                case "make_optional":
                    if (identifierFields.Contains(target.Id))
                        throw new ArgumentException($"Cannot make identifier field or ancestor '{change.Column}' optional.");
                    target.MakeOptional();
                    break;
                case "rename":
                    if (target.Definition is null) throw new ArgumentException("Synthetic element/value field names are fixed.");
                    var oldName = target.Definition["name"]!.GetValue<string>();
                    mapping.Rename(target.ParentIds, target.Id, oldName, change.To!);
                    target.Definition["name"] = change.To;
                    if (target.Definition["aliases"] is JsonArray fieldAliases && oldName != change.To)
                    {
                        var values = fieldAliases.Select(alias => alias!.GetValue<string>()).Append(oldName)
                            .Where(alias => alias != change.To).Distinct(StringComparer.Ordinal).ToArray();
                        target.Definition["aliases"] = new JsonArray(values.Select(alias => JsonValue.Create(alias)).ToArray());
                    }
                    break;
                case "drop":
                    if (target.Siblings is null) throw new ArgumentException("Synthetic element/value fields cannot be dropped.");
                    if (protectedFields.Contains(target.Id))
                        throw new ArgumentException($"Cannot drop referenced Iceberg field '{change.Column}'.");
                    // Partial mappings must retain the removed identity before its name can be reused.
                    mapping.Retain(target.ParentIds, metadata.CurrentSchema.FindField(target.Id)!);
                    target.Siblings.Remove(target.Definition!);
                    removed.Add(target.Id);
                    break;
                case "promote":
                    var next = IcebergPrimitiveType.Parse(change.Type!);
                    if (!promotions.Add(target.Id) || !SafePromotion(target.Type, next))
                        throw new ArgumentException($"Unsupported Iceberg promotion for '{change.Column}': {target.Type} to {next}.");
                    if (sources.Contains(target.Id) && target.Type.Name != next.Name)
                        throw new ArgumentException($"Cannot promote referenced partition or sort field '{change.Column}'.");
                    if (target.Type.Name != next.Name) target.Promote(next.Name);
                    break;
            }
        }
        fields.ValidateDrops(removed);
        if (JsonNode.DeepEquals(original, candidate)) return metadata;
        var newId = checked(metadata.Schemas.Max(schema => schema.SchemaId) + 1);
        candidate["schema-id"] = newId;
        schemas.Add(candidate);
        root["current-schema-id"] = newId;
        root["last-column-id"] = lastId;
        mapping.Save(root);
        // The schema reader is the authority on sibling aliases and complete path uniqueness,
        // including collisions with literal dots in fields imported from other writers.
        try { return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root)); }
        catch (Exception error) when (error is InvalidDataException or JsonException)
        {
            throw new ArgumentException($"Invalid resulting Iceberg schema: {error.Message}", nameof(changes), error);
        }

        void EnsurePresent(IcebergEvolutionFields.Field field)
        {
            if (removed.Contains(field.Id) || field.ParentIds.Any(removed.Contains))
                throw new ArgumentException($"Iceberg field ID {field.Id} was already dropped.");
        }
        void CheckDropped(string path, bool positioning)
        {
            // Newly added fields are resolved when their add operation has executed.
            if (fields.TryResolve(path) is not { } field) return;
            if (field.ParentIds.Any(dropped.Contains) || positioning && dropped.Contains(field.Id))
                throw new ArgumentException("Cannot reference a dropped Iceberg field or its descendants.");
        }
    }

    public static IcebergSchemaChange[] Normalize(IReadOnlyList<IcebergSchemaChange> changes)
    {
        ArgumentNullException.ThrowIfNull(changes);
        if (changes.Count is 0 or > 1024) throw new ArgumentException("Provide between 1 and 1024 schema changes.", nameof(changes));
        return changes.Select(change =>
        {
            ArgumentNullException.ThrowIfNull(change);
            Path(change.Column);
            var needsType = change.Op is "add" or "promote";
            var needsTo = change.Op == "rename";
            var needsRelative = change.Op is "move_before" or "move_after";
            if (change.Op is not ("add" or "rename" or "drop" or "promote" or "make_optional" or "move_first" or "move_before" or "move_after") ||
                needsType != (change.Type is not null) || needsTo != (change.To is not null) || needsRelative != (change.RelativeTo is not null) ||
                (change.Op != "add" && (change.Required || change.InitialDefault.HasValue || change.WriteDefault.HasValue)))
                throw new ArgumentException("Invalid schema change operation or arguments.", nameof(changes));
            if (change.To is not null) Name(change.To);
            if (change.RelativeTo is not null) Path(change.RelativeTo);
            return change.Op == "add" ? change with { Type = IcebergEvolutionTypes.Normalize(change.Type!) } :
                needsType ? change with { Type = IcebergPrimitiveType.Parse(change.Type!).Name } : change;
        }).ToArray();
    }

    private static void Path(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        foreach (var segment in path.Split('.')) Name(segment);
    }
    internal static void Name(string name)
    {
        if (string.IsNullOrWhiteSpace(name) || name != name.Trim() || name.Contains('.') || name.Any(char.IsControl))
            throw new ArgumentException("Schema evolution requires exact dot-separated paths and bare rename targets.");
    }
    private static bool SafePromotion(IcebergType old, IcebergPrimitiveType next) => old.Name == next.Name ||
        old.Name == "unknown" ||
        old.Name == "int" && next.Name == "long" || old.Name == "float" && next.Name == "double" ||
        old is IcebergPrimitiveType { Precision: int precision, Scale: int scale } && next.Precision >= precision && next.Scale == scale;
}
