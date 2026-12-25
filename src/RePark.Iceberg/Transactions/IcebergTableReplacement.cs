using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

public sealed record IcebergReplacementPlan(
    IcebergTableMetadata NextBaseMetadata,
    IcebergSchema NewSchema,
    IcebergPartitionSpec NewSpec,
    JsonObject AddedSchemaJson,
    JsonObject? AddedSpecJson,
    int TargetFormatVersion,
    bool UpgradedFormatVersion,
    IReadOnlyDictionary<string, string>? UpdatedProperties,
    IReadOnlyList<string> RemovedProperties);

/// <summary>
/// Builds a single-commit atomic table replacement plan preserving table-uuid, snapshot history,
/// and monotonically increasing field/partition IDs across schema and partition-spec changes.
/// </summary>
public static class IcebergTableReplacement
{
    public static IcebergReplacementPlan Prepare(
        IcebergTableMetadata prior,
        string newSchemaJson,
        IReadOnlyList<IcebergPartitionChange>? newPartition = null,
        int? requestedFormatVersion = null,
        IReadOnlyDictionary<string, string>? tableProperties = null)
    {
        ArgumentNullException.ThrowIfNull(prior);
        ArgumentException.ThrowIfNullOrWhiteSpace(newSchemaJson);

        int targetFmt = requestedFormatVersion ?? prior.FormatVersion;
        if (targetFmt is not (2 or 3))
            throw new ArgumentException($"Unsupported Iceberg format version {targetFmt}.");
        if (targetFmt < prior.FormatVersion)
            throw new ArgumentException("Cannot downgrade an existing Iceberg table format-version.");
        bool upgraded = targetFmt > prior.FormatVersion;

        // Reassign monotonically increasing field IDs above prior.LastColumnId.
        var schemaRoot = JsonNode.Parse(newSchemaJson)?.AsObject()
            ?? throw new ArgumentException("Invalid Iceberg schema JSON.");
        int nextFieldId = Math.Max(0, prior.LastColumnId);
        ReassignFieldIds(schemaRoot, ref nextFieldId);
        int newSchemaId = prior.Schemas.Max(s => s.SchemaId) + 1;
        schemaRoot["schema-id"] = newSchemaId;

        using var schemaDoc = JsonDocument.Parse(schemaRoot.ToJsonString(),
            new JsonDocumentOptions { MaxDepth = IcebergTableMetadata.MaxJsonDepth });
        MetadataJson.ValidateTree(schemaDoc.RootElement);
        var parsedSchema = new IcebergSchemaReader(formatVersion: targetFmt).Read(schemaDoc.RootElement);

        // Build new partition spec (reusing existing unpartitioned spec when unpartitioned).
        var normalizedPartition = newPartition is { Count: > 0 }
            ? IcebergPartitionEvolution.Normalize(newPartition)
            : null;
        int nextPartId = Math.Max(999, prior.LastPartitionId);
        JsonObject? addedSpecJson = null;
        int targetSpecId;
        if (normalizedPartition is null)
        {
            var existingUnpart = prior.PartitionSpecs.FirstOrDefault(s => s.Fields.Count == 0);
            if (existingUnpart is not null)
            {
                targetSpecId = existingUnpart.SpecId;
            }
            else
            {
                targetSpecId = prior.PartitionSpecs.Max(s => s.SpecId) + 1;
                addedSpecJson = new JsonObject
                {
                    ["spec-id"] = targetSpecId,
                    ["fields"] = new JsonArray()
                };
            }
        }
        else
        {
            targetSpecId = prior.PartitionSpecs.Max(s => s.SpecId) + 1;
            var specFields = new JsonArray();
            var seenNames = new HashSet<string>(StringComparer.Ordinal);
            foreach (var change in normalizedPartition)
            {
                if (!string.Equals(change.Op, "add", StringComparison.OrdinalIgnoreCase))
                    throw new ArgumentException("Table replacement partition spec accepts only 'add' fields.");
                var sourceField = parsedSchema.Fields.SingleOrDefault(f => f.Name == change.SourceColumn)
                    ?? throw new ArgumentException($"Unknown partition source column '{change.SourceColumn}'.");
                if (sourceField.Type is not IcebergPrimitiveType)
                    throw new ArgumentException($"Partition source column '{change.SourceColumn}' must be primitive.");
                string name = string.IsNullOrEmpty(change.Name) ? change.SourceColumn! : change.Name!;
                if (!seenNames.Add(name))
                    throw new ArgumentException($"Duplicate partition field name '{name}'.");
                int fieldId = checked(++nextPartId);
                specFields.Add(new JsonObject
                {
                    ["source-id"] = sourceField.Id,
                    ["field-id"] = fieldId,
                    ["name"] = name,
                    ["transform"] = change.Transform!
                });
            }
            addedSpecJson = new JsonObject
            {
                ["spec-id"] = targetSpecId,
                ["fields"] = specFields
            };
        }

        // Assemble NextBaseMetadata preserving UUID, history, snapshots, refs, and sequence numbers.
        var root = JsonNode.Parse(prior.RawJson.GetRawText())!.AsObject();
        root["format-version"] = targetFmt;
        if (targetFmt >= 3 && root["next-row-id"] is null)
            root["next-row-id"] = 0L;
        root["last-column-id"] = nextFieldId;
        root["current-schema-id"] = newSchemaId;
        var schemasArr = root["schemas"] as JsonArray ?? new JsonArray();
        schemasArr.Add(schemaRoot.DeepClone());
        root["schemas"] = schemasArr;

        if (addedSpecJson is not null)
        {
            var specsArr = root["partition-specs"] as JsonArray ?? new JsonArray();
            specsArr.Add(addedSpecJson.DeepClone());
            root["partition-specs"] = specsArr;
            root["last-partition-id"] = nextPartId;
        }
        root["default-spec-id"] = targetSpecId;

        // Reset default sort order to unsorted (0) since previous sort fields reference old field IDs.
        if (prior.DefaultSortOrderId != 0)
        {
            var sortOrders = root["sort-orders"] as JsonArray ?? new JsonArray();
            if (!prior.SortOrders.Any(o => o.OrderId == 0))
                sortOrders.Add(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() });
            root["sort-orders"] = sortOrders;
            root["default-sort-order-id"] = 0;
        }

        Dictionary<string, string>? mergedUpdates = null;
        if (tableProperties is { Count: > 0 })
        {
            var propsObj = root["properties"] as JsonObject ?? new JsonObject();
            mergedUpdates = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var (k, v) in tableProperties)
            {
                if (k.StartsWith("encryption.", StringComparison.Ordinal) ||
                    k is "write.data.path" or "write.metadata.path" or "write.location-provider.impl")
                    throw new NotSupportedException($"Unsupported Iceberg table property '{k}'.");
                if (string.Equals(k, "format-version", StringComparison.Ordinal))
                    continue;
                propsObj[k] = v;
                mergedUpdates[k] = v;
            }
            root["properties"] = propsObj;
        }

        var nextBase = IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
        var newSpec = nextBase.PartitionSpecs.Single(s => s.SpecId == targetSpecId);
        if (normalizedPartition is not null && IcebergInitialPartitionSpec.HasRedundantTimeFields(newSpec))
            throw new ArgumentException("Only one time partition transform per source column is supported.");

        return new IcebergReplacementPlan(
            nextBase,
            nextBase.CurrentSchema,
            newSpec,
            schemaRoot,
            addedSpecJson,
            targetFmt,
            upgraded,
            mergedUpdates,
            []);
    }

    public static (JsonArray Requirements, JsonArray Updates) BuildRestCommit(
        IcebergTableMetadata prior,
        IcebergReplacementPlan plan,
        IcebergTableMetadata committedMetadata,
        long? addedSnapshotId)
    {
        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = prior.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = prior.CurrentSnapshotId },
            new JsonObject { ["type"] = "assert-current-schema-id", ["current-schema-id"] = prior.CurrentSchemaId },
            new JsonObject { ["type"] = "assert-last-assigned-field-id", ["last-assigned-field-id"] = prior.LastColumnId },
            new JsonObject { ["type"] = "assert-default-spec-id", ["default-spec-id"] = prior.DefaultSpecId },
            new JsonObject { ["type"] = "assert-last-assigned-partition-id", ["last-assigned-partition-id"] = prior.LastPartitionId });

        var updates = new JsonArray();
        if (plan.UpgradedFormatVersion)
        {
            updates.Add(new JsonObject
            {
                ["action"] = "upgrade-format-version",
                ["format-version"] = plan.TargetFormatVersion
            });
        }
        updates.Add(new JsonObject
        {
            ["action"] = "add-schema",
            ["schema"] = plan.AddedSchemaJson.DeepClone(),
            ["last-column-id"] = plan.NextBaseMetadata.LastColumnId
        });
        updates.Add(new JsonObject
        {
            ["action"] = "set-current-schema",
            ["schema-id"] = -1
        });
        if (plan.AddedSpecJson is not null)
        {
            updates.Add(new JsonObject
            {
                ["action"] = "add-spec",
                ["spec"] = plan.AddedSpecJson.DeepClone()
            });
            updates.Add(new JsonObject
            {
                ["action"] = "set-default-spec",
                ["spec-id"] = -1
            });
        }
        else if (plan.NewSpec.SpecId != prior.DefaultSpecId)
        {
            updates.Add(new JsonObject
            {
                ["action"] = "set-default-spec",
                ["spec-id"] = plan.NewSpec.SpecId
            });
        }
        if (plan.UpdatedProperties is { Count: > 0 })
        {
            var propsNode = new JsonObject();
            foreach (var (k, v) in plan.UpdatedProperties) propsNode[k] = v;
            updates.Add(new JsonObject { ["action"] = "set-properties", ["updates"] = propsNode });
        }
        if (addedSnapshotId.HasValue)
        {
            var addedSnapObj = committedMetadata.RawJson.GetProperty("snapshots").EnumerateArray()
                .Last(s => s.GetProperty("snapshot-id").GetInt64() == addedSnapshotId.Value);
            updates.Add(new JsonObject
            {
                ["action"] = "add-snapshot",
                ["snapshot"] = JsonNode.Parse(addedSnapObj.GetRawText())
            });
            var mainRef = prior.References.TryGetValue("main", out var prevMain)
                ? new IcebergRefOptions(prevMain.MinSnapshotsToKeep, prevMain.MaxSnapshotAgeMs, prevMain.MaxRefAgeMs)
                : null;
            updates.Add(IcebergRefOperations.BuildSetRefUpdate("main", "branch", addedSnapshotId.Value, mainRef));
        }

        return (requirements, updates);
    }

    private static void ReassignFieldIds(JsonNode node, ref int nextId)
    {
        if (node is not JsonObject obj) return;
        string? typeStr = obj["type"] is JsonValue tv && tv.TryGetValue<string>(out var s) ? s : null;
        if (typeStr == "struct" && obj["fields"] is JsonArray fields)
        {
            foreach (var item in fields)
            {
                if (item is not JsonObject field) continue;
                field["id"] = checked(++nextId);
                if (field["type"] is JsonObject nested)
                    ReassignFieldIds(nested, ref nextId);
            }
        }
        else if (typeStr == "list")
        {
            obj["element-id"] = checked(++nextId);
            if (obj["element"] is JsonObject nestedElem)
                ReassignFieldIds(nestedElem, ref nextId);
        }
        else if (typeStr == "map")
        {
            obj["key-id"] = checked(++nextId);
            if (obj["key"] is JsonObject nestedKey)
                ReassignFieldIds(nestedKey, ref nextId);
            obj["value-id"] = checked(++nextId);
            if (obj["value"] is JsonObject nestedVal)
                ReassignFieldIds(nestedVal, ref nextId);
        }
    }
}
