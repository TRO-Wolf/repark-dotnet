using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

public sealed record IcebergPartitionChange(string Op, string Name, string? SourceColumn = null,
    string? Transform = null, string? To = null);

/// <summary>Pure v2 partition evolution, retaining historical writer specs and never reassigning field IDs.</summary>
public static class IcebergPartitionEvolution
{
    public static IcebergTableMetadata Apply(IcebergTableMetadata metadata, IReadOnlyList<IcebergPartitionChange> changes)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        var normalized = Normalize(changes);
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        var specs = root["partition-specs"]!.AsArray();
        var original = specs.Single(spec => spec!["spec-id"]!.GetValue<int>() == metadata.DefaultSpecId)!.AsObject();
        var candidate = original.DeepClone().AsObject();
        var fields = candidate["fields"]!.AsArray();
        var bound = metadata.PartitionSpecs.Single(spec => spec.SpecId == metadata.DefaultSpecId).Fields
            .ToDictionary(field => field.Name, field => field.FieldId, StringComparer.Ordinal);
        var lastId = metadata.LastPartitionId;
        foreach (var change in normalized)
        {
            if (change.Op == "add")
            {
                var source = BindAddition(metadata.CurrentSchema, change);
                var existing = fields.FirstOrDefault(field => field!["source-id"]!.GetValue<int>() == source.Id && field["transform"]!.GetValue<string>() == change.Transform);
                if (existing is not null)
                {
                    if (existing["name"]!.GetValue<string>() == change.Name) continue;
                    throw new ArgumentException("The partition source and transform already exist; use rename.");
                }
                if (fields.Any(field => field!["name"]!.GetValue<string>() == change.Name)) throw new ArgumentException("Duplicate partition field name.");
                var historical = metadata.PartitionSpecs.SelectMany(spec => spec.Fields)
                    .FirstOrDefault(field => field.SourceId == source.Id && field.Transform == change.Transform);
                var id = historical?.FieldId ?? checked(++lastId);
                fields.Add(new JsonObject { ["source-id"] = source.Id, ["field-id"] = id, ["name"] = change.Name, ["transform"] = change.Transform });
                bound[change.Name] = id;
                continue;
            }
            if (!bound.TryGetValue(change.Name, out var fieldId)) throw new ArgumentException($"Unknown partition field '{change.Name}'.");
            var target = fields.FirstOrDefault(field => field!["field-id"]!.GetValue<int>() == fieldId) ??
                throw new ArgumentException($"Partition field '{change.Name}' was already removed.");
            if (change.Op == "remove") fields.Remove(target);
            else
            {
                ValidateName(metadata.CurrentSchema, change.To!, target["source-id"]!.GetValue<int>(), target["transform"]!.GetValue<string>());
                if (fields.Any(field => !ReferenceEquals(field, target) && field!["name"]!.GetValue<string>() == change.To))
                    throw new ArgumentException("Duplicate partition field name.");
                target["name"] = change.To;
            }
        }
        if (JsonNode.DeepEquals(original["fields"], candidate["fields"])) return metadata;
        var equivalent = specs.FirstOrDefault(spec => Equivalent(spec!["fields"]!.AsArray(), fields));
        if (equivalent is not null) root["default-spec-id"] = equivalent["spec-id"]!.GetValue<int>();
        else
        {
            var specId = checked(metadata.PartitionSpecs.Max(spec => spec.SpecId) + 1);
            candidate["spec-id"] = specId;
            specs.Add(candidate);
            root["default-spec-id"] = specId;
        }
        root["last-partition-id"] = lastId;
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    internal static IcebergPartitionChange[] Normalize(IReadOnlyList<IcebergPartitionChange> changes)
    {
        ArgumentNullException.ThrowIfNull(changes);
        if (changes.Count is 0 or > 1024) throw new ArgumentException("Provide between 1 and 1024 partition changes.");
        return changes.Select(change =>
        {
            ArgumentNullException.ThrowIfNull(change);
            Name(change.Name);
            if (change.Op is not ("add" or "remove" or "rename") ||
                (change.Op == "add") != (change.SourceColumn is not null && change.Transform is not null) ||
                change.Op != "add" && (change.SourceColumn is not null || change.Transform is not null) ||
                (change.Op == "rename") != (change.To is not null))
                throw new ArgumentException("Invalid partition change operation or arguments.");
            if (change.To is not null) Name(change.To);
            if (change.SourceColumn is not null) Name(change.SourceColumn);
            return change.Op == "add" ? change with { Transform = CanonicalTransform(change.Transform!) } : change;
        }).ToArray();
    }

    private static void Name(string name)
    {
        if (string.IsNullOrWhiteSpace(name) || name != name.Trim() || name.Any(char.IsControl))
            throw new ArgumentException("Invalid Iceberg partition or source name.");
    }
    private static string CanonicalTransform(string transform)
    {
        if (transform is "identity" or "void" or "year" or "month" or "day" or "hour") return transform;
        var match = Regex.Match(transform, @"^(bucket|truncate)\[([0-9]+)\]$", RegexOptions.CultureInvariant);
        if (!match.Success || !int.TryParse(match.Groups[2].Value, CultureInfo.InvariantCulture, out var width) || width <= 0)
            throw new ArgumentException($"Unsupported or invalid Iceberg partition transform '{transform}'.");
        return $"{match.Groups[1].Value}[{width}]";
    }
    internal static IcebergNestedField BindAddition(IcebergSchema schema, IcebergPartitionChange change)
    {
        var source = FindSource(schema.Fields, change.SourceColumn!) ??
            throw new ArgumentException($"Unknown partition source column '{change.SourceColumn}'.");
        if (source.Type is not IcebergPrimitiveType || !schema.IsTransformSource(source.Id))
            throw new ArgumentException("Partition sources must be primitive fields outside lists and maps.");
        _ = IcebergTransforms.Apply(change.Transform!, source.Type.Name, null);
        ValidateName(schema, change.Name, source.Id, change.Transform!);
        return source;
    }

    private static IcebergNestedField? FindSource(IReadOnlyList<IcebergNestedField> fields, string name)
    {
        var exact = fields.FirstOrDefault(field => field.Name == name);
        if (exact is not null) return exact;
        var point = name.IndexOf('.');
        return point > 0 && fields.FirstOrDefault(field => field.Name == name[..point])?.Type is IcebergStructType structure
            ? FindSource(structure.Fields, name[(point + 1)..]) : null;
    }
    private static void ValidateName(IcebergSchema schema, string name, int sourceId, string transform)
    {
        var data = schema.Fields.FirstOrDefault(field => field.Name == name);
        if (data is not null && (transform != "identity" || sourceId != data.Id))
            throw new ArgumentException("Partition field name conflicts with a table column.");
    }
    private static bool Equivalent(JsonArray left, JsonArray right) => left.Count == right.Count && left.Zip(right).All(pair =>
        pair.First!["source-id"]!.GetValue<int>() == pair.Second!["source-id"]!.GetValue<int>() &&
        pair.First["name"]!.GetValue<string>() == pair.Second["name"]!.GetValue<string>() &&
        pair.First["transform"]!.GetValue<string>() == pair.Second["transform"]!.GetValue<string>());
}
