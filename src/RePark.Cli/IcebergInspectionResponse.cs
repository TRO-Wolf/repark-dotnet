using System.Text.Json;
using System.Text.Json.Nodes;
using RePark.Iceberg;

namespace RePark.Cli;

internal static class IcebergInspectionResponse
{
    private static readonly JsonSerializerOptions Options = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        MaxDepth = 128
    };

    internal static async Task<string> RetentionAsync(IcebergTable table, CancellationToken token) =>
        JsonSerializer.Serialize(await IcebergRetentionInspection.InspectAsync(table, cancellationToken: token), Options);

    internal static async Task<string> WriteStagingInventoryAsync(IcebergLocalCatalog catalog, string[] identifier,
        Guid operationId, Guid tableUuid, CancellationToken token) =>
        JsonSerializer.Serialize(await catalog.InspectWriteStagingAsync(identifier, operationId, tableUuid, token), Options);

    internal static string CreationStagingInventory(IcebergLocalCatalog catalog, string[] identifier,
        Guid operationId, CancellationToken token) =>
        JsonSerializer.Serialize(catalog.InspectCreationStaging(identifier, operationId, token), Options);

    internal static string CreationInventory(IcebergLocalCatalog catalog, string[] identifier, CancellationToken token) =>
        JsonSerializer.Serialize(catalog.InspectCreation(identifier, token), Options);

    internal static async Task<string> MetadataInventoryAsync(IcebergLocalCatalog catalog, string[] identifier,
        JsonObject request, CancellationToken token)
    {
        var pins = request["pinnedSnapshotIds"]?.Deserialize<long[]>();
        string? expected = request["expectedMetadataSha256"]?.GetValue<string>();
        return JsonSerializer.Serialize(await catalog.InspectMetadataAsync(identifier, pins, expected,
            cancellationToken: token), Options);
    }

    internal static async Task<string> FilesAsync(IcebergTable table, long? snapshotId, CancellationToken token)
    {
        var files = new List<IcebergFileInfo>();
        // Pre-0.51 clients materialize this JSON response in one read. Keep their total
        // bounded even though the underlying library can now stream larger inventories.
        long budget = 16L << 20;
        await foreach (var page in IcebergFileInspection.FilePagesAsync(table, null, snapshotId, token))
        {
            budget -= page.EstimatedBytes;
            if (budget < 0) throw new InvalidDataException("Iceberg file inventory exceeds the response limit. Use file pages.");
            files.AddRange(page.Files);
        }
        return JsonSerializer.Serialize(files, Options);
    }

    internal static string History(IcebergInspection inspection, JsonObject request)
    {
        if (request["view"]?.GetValue<string>() == "snapshots")
            return JsonSerializer.Serialize(inspection.Snapshots(), Options);
        return JsonSerializer.Serialize(Snapshot(inspection.InspectSnapshot(
            request["snapshotId"]?.GetValue<long>(), request["reference"]?.GetValue<string>(),
            request["asOfTimestampMs"]?.GetValue<long>())), Options);
    }

    internal static string Render(IcebergTableMetadata metadata, JsonObject request)
    {
        if (request["view"]?.GetValue<string>() is "snapshots" or "snapshot")
            return History(new IcebergInspection(metadata), request);
        object result = request["view"]?.GetValue<string>() switch
        {
            "table" => new
            {
                Uuid = metadata.TableUuid, SnapshotId = metadata.CurrentSnapshotId, metadata.FormatVersion,
                SchemaId = metadata.CurrentSchemaId, SpecId = metadata.DefaultSpecId,
                History = metadata.SnapshotLog, Refs = metadata.References
            },
            "describe" => Describe(metadata),
            _ => throw new ArgumentException("Unknown Iceberg inspection view.")
        };
        return JsonSerializer.Serialize(result, Options);
    }

    private static object Describe(IcebergTableMetadata metadata)
    {
        var defaultSpec = metadata.PartitionSpecs.FirstOrDefault(spec => spec.SpecId == metadata.DefaultSpecId);
        return new
        {
            Uuid = metadata.TableUuid,
            SnapshotId = metadata.CurrentSnapshotId,
            metadata.FormatVersion,
            SchemaId = metadata.CurrentSchemaId,
            SpecId = metadata.DefaultSpecId,
            Refs = metadata.References,
            metadata.Location,
            metadata.Properties,
            Fields = metadata.CurrentSchema.Fields.Select(field => new
            {
                FieldId = field.Id,
                field.Name,
                field.Required,
                Type = ValueType(field.Type),
                Doc = field.Doc ?? ""
            }),
            PartitionFields = (defaultSpec?.Fields ?? []).Select(pf => new
            {
                pf.Name,
                pf.Transform,
                SourceId = pf.EffectiveSourceIds is [var sourceId] ? (int?)sourceId : null
            })
        };
    }

    private static object Snapshot(IcebergSnapshotInspection info) => new
    {
        Pin = new { info.TableUuid, SnapshotId = info.Snapshot?.SnapshotId, info.Schema.SchemaId },
        info.Selector, info.Explicit, info.SchemaSource, info.Snapshot, info.Ancestors, info.LineageComplete,
        Schema = Schema(info.Schema), CurrentSchema = Schema(info.CurrentSchema)
    };

    private static object Schema(IcebergSchema schema) => new
    {
        schema.SchemaId, schema.IdentifierFieldIds, Fields = schema.Fields.Select(Field)
    };

    private static object Field(IcebergNestedField field) => new
    {
        FieldId = field.Id, field.Name, field.Required, Type = ValueType(field.Type)
    };

    private static object ValueType(IcebergType type) => type switch
    {
        IcebergPrimitiveType p => p.Name,
        IcebergStructType s => new { Kind = "struct", Fields = s.Fields.Select(Field) },
        IcebergListType l => new { Kind = "list", l.ElementId, l.ElementRequired, ElementType = ValueType(l.ElementType) },
        IcebergMapType m => new
        {
            Kind = "map", m.KeyId, KeyType = ValueType(m.KeyType), m.ValueId, m.ValueRequired, ValueType = ValueType(m.ValueType)
        },
        _ => throw new NotSupportedException("Unsupported Iceberg type.")
    };
}
