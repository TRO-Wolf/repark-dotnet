using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

public sealed partial class IcebergRestCatalog
{
    private const string CommitEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}";

    internal async Task CommitAsync(IReadOnlyList<string> identifier, IcebergTableMetadata prior,
        JsonElement snapshot, CancellationToken token)
    {
        RequireEndpoint(CommitEndpoint);
        var segments = identifier.Take(identifier.Count - 1).ToArray();
        string ns = EncodeNamespace(segments);
        ValidateSegment(identifier[^1]);
        var id = snapshot.GetProperty("snapshot-id").GetInt64();
        var body = new JsonObject
        {
            ["identifier"] = new JsonObject { ["namespace"] = JsonSerializer.SerializeToNode(segments), ["name"] = identifier[^1] },
            ["requirements"] = new JsonArray(
                new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = prior.TableUuid },
                new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = prior.CurrentSnapshotId },
                new JsonObject { ["type"] = "assert-current-schema-id", ["current-schema-id"] = prior.CurrentSchemaId },
                new JsonObject { ["type"] = "assert-default-spec-id", ["default-spec-id"] = prior.DefaultSpecId },
                new JsonObject { ["type"] = "assert-default-sort-order-id", ["default-sort-order-id"] = prior.DefaultSortOrderId }),
            ["updates"] = new JsonArray(
                new JsonObject { ["action"] = "add-snapshot", ["snapshot"] = JsonNode.Parse(snapshot.GetRawText()) },
                new JsonObject { ["action"] = "set-snapshot-ref", ["ref-name"] = "main", ["type"] = "branch", ["snapshot-id"] = id })
        };
        using var response = await SendAsync($"v1/{prefix}namespaces/{ns}/tables/{Uri.EscapeDataString(identifier[^1])}",
            [], JsonSerializer.SerializeToUtf8Bytes(body), token).ConfigureAwait(false);
        var metadata = response.RootElement.GetProperty("metadata");
        if (metadata.GetProperty("table-uuid").GetString() != prior.TableUuid || metadata.GetProperty("current-snapshot-id").GetInt64() != id)
            throw new InvalidDataException("REST did not acknowledge the requested snapshot.");
    }

    internal void RequireCommit() => RequireEndpoint(CommitEndpoint);
}
