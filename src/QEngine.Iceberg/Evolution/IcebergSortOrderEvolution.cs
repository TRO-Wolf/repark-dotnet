using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

public sealed record IcebergSortFieldSpec(
    string SourceColumn,
    string Transform = "identity",
    string Direction = "asc",
    string NullOrder = "nulls-first",
    IReadOnlyList<string>? SourceColumns = null);

public sealed record IcebergSortOrderEvolutionRequest(
    IReadOnlyList<string> Identifier,
    Guid OperationId,
    string ExpectedTableUuid,
    long? ExpectedSnapshotId,
    int ExpectedSchemaId,
    IReadOnlyList<IcebergSortFieldSpec> Fields);

public static class IcebergSortOrderEvolution
{
    public static IcebergTableMetadata Apply(IcebergTableMetadata metadata, IReadOnlyList<IcebergSortFieldSpec> fields)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(fields);
        if (fields.Count > 128) throw new ArgumentException("Sort order exceeds the 128-field limit.");

        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        var orders = (root["sort-orders"] ??= new JsonArray()).AsArray();
        var candidateFields = new JsonArray();

        foreach (var spec in fields)
        {
            ArgumentNullException.ThrowIfNull(spec);
            string transform = CanonicalTransform(spec.Transform);
            string direction = spec.Direction.ToLowerInvariant();
            string nullOrder = spec.NullOrder.ToLowerInvariant();
            if (direction is not ("asc" or "desc"))
                throw new ArgumentException($"Invalid Iceberg sort direction '{spec.Direction}'.");
            if (nullOrder is not ("nulls-first" or "nulls-last"))
                throw new ArgumentException($"Invalid Iceberg null order '{spec.NullOrder}'.");

            var obj = new JsonObject
            {
                ["transform"] = transform,
                ["direction"] = direction,
                ["null-order"] = nullOrder
            };

            if (spec.SourceColumns is { Count: > 1 } multi)
            {
                if (metadata.FormatVersion < 3)
                    throw new NotSupportedException("Multi-argument sort fields require Iceberg format version 3.");
                var ids = new JsonArray();
                foreach (var col in multi)
                    ids.Add(ResolveColumn(metadata.CurrentSchema, col).Id);
                obj["source-ids"] = ids;
            }
            else
            {
                string colName = spec.SourceColumns is { Count: 1 } single ? single[0] : spec.SourceColumn;
                var resolved = ResolveColumn(metadata.CurrentSchema, colName);
                _ = IcebergTransforms.Apply(transform, resolved.Type.Name, null);
                obj["source-id"] = resolved.Id;
            }
            candidateFields.Add(obj);
        }

        // Reuse an identical existing sort order if present (including order-id 0 for unsorted).
        foreach (var existing in orders)
        {
            if (existing is JsonObject eo && JsonNode.DeepEquals(eo["fields"], candidateFields))
            {
                int existingId = eo["order-id"]!.GetValue<int>();
                if (existingId == metadata.DefaultSortOrderId) return metadata;
                root["default-sort-order-id"] = existingId;
                return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
            }
        }

        int nextOrderId = metadata.SortOrders.Count == 0 ? 1 : checked(Math.Max(1, metadata.SortOrders.Max(o => o.OrderId) + 1));
        orders.Add(new JsonObject { ["order-id"] = nextOrderId, ["fields"] = candidateFields });
        root["default-sort-order-id"] = nextOrderId;
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    private static IcebergNestedField ResolveColumn(IcebergSchema schema, string name)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("Sort field source column must be nonempty.");
        var found = FindField(schema.Fields, name)
            ?? throw new ArgumentException($"Unknown Iceberg sort source column '{name}'.");
        if (found.Type is not IcebergPrimitiveType || !schema.IsTransformSource(found.Id))
            throw new ArgumentException($"Sort source column '{name}' must be a primitive field outside lists and maps.");
        return found;
    }

    private static IcebergNestedField? FindField(IReadOnlyList<IcebergNestedField> fields, string name)
    {
        var exact = fields.FirstOrDefault(f => f.Name == name);
        if (exact is not null) return exact;
        int dot = name.IndexOf('.');
        return dot > 0 && fields.FirstOrDefault(f => f.Name == name[..dot])?.Type is IcebergStructType st
            ? FindField(st.Fields, name[(dot + 1)..]) : null;
    }

    private static string CanonicalTransform(string transform)
    {
        if (transform is "identity" or "void" or "year" or "month" or "day" or "hour") return transform;
        var m = Regex.Match(transform, @"^(bucket|truncate)\[([0-9]+)\]$", RegexOptions.CultureInvariant);
        if (!m.Success || !int.TryParse(m.Groups[2].Value, CultureInfo.InvariantCulture, out int w) || w <= 0)
            throw new ArgumentException($"Invalid Iceberg sort transform '{transform}'.");
        return $"{m.Groups[1].Value}[{w}]";
    }
}
