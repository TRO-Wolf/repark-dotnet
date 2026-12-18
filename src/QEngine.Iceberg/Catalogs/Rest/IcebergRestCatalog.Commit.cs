using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

public sealed partial class IcebergRestCatalog
{
    private const string CommitEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}";

    internal async Task CommitAsync(IReadOnlyList<string> identifier, IcebergTableMetadata prior,
        JsonElement snapshot, CancellationToken token, string branch = "main")
    {
        string targetBranch = string.IsNullOrEmpty(branch) ? "main" : branch;
        long? expectedRefSnap = targetBranch == "main"
            ? prior.CurrentSnapshotId
            : prior.References.TryGetValue(targetBranch, out var existingRef)
                ? (existingRef.Type == "branch" ? existingRef.SnapshotId
                    : throw new IcebergConflictException($"Iceberg reference '{targetBranch}' is a tag, not a branch."))
                : null;
        var id = snapshot.GetProperty("snapshot-id").GetInt64();
        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = prior.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = targetBranch, ["snapshot-id"] = expectedRefSnap },
            new JsonObject { ["type"] = "assert-current-schema-id", ["current-schema-id"] = prior.CurrentSchemaId },
            new JsonObject { ["type"] = "assert-default-spec-id", ["default-spec-id"] = prior.DefaultSpecId },
            new JsonObject { ["type"] = "assert-default-sort-order-id", ["default-sort-order-id"] = prior.DefaultSortOrderId });
        var updates = new JsonArray(
            new JsonObject { ["action"] = "add-snapshot", ["snapshot"] = JsonNode.Parse(snapshot.GetRawText()) },
            new JsonObject { ["action"] = "set-snapshot-ref", ["ref-name"] = targetBranch, ["type"] = "branch", ["snapshot-id"] = id });
        var updated = await CommitUpdatesAsync(identifier, requirements, updates, token).ConfigureAwait(false);
        long? updatedRefSnap = targetBranch == "main"
            ? updated.CurrentSnapshotId
            : updated.References.TryGetValue(targetBranch, out var newRef) ? newRef.SnapshotId : null;
        if (updated.TableUuid != prior.TableUuid || updatedRefSnap != id)
            throw new InvalidDataException("REST did not acknowledge the requested snapshot.");
    }

    public async ValueTask<IcebergTableMetadata> CommitUpdatesAsync(IReadOnlyList<string> identifier,
        JsonArray requirements, JsonArray updates, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(CommitEndpoint);
        ArgumentNullException.ThrowIfNull(identifier);
        ArgumentNullException.ThrowIfNull(requirements);
        ArgumentNullException.ThrowIfNull(updates);
        if (identifier.Count < 2) throw new ArgumentException("Provide namespace segments followed by a table name.", nameof(identifier));
        var segments = identifier.Take(identifier.Count - 1).ToArray();
        string ns = EncodeNamespace(segments);
        ValidateSegment(identifier[^1]);
        var body = new JsonObject
        {
            ["identifier"] = new JsonObject { ["namespace"] = JsonSerializer.SerializeToNode(segments), ["name"] = identifier[^1] },
            ["requirements"] = requirements.DeepClone(),
            ["updates"] = updates.DeepClone()
        };
        using var response = await PostAsync($"v1/{prefix}namespaces/{ns}/tables/{Uri.EscapeDataString(identifier[^1])}",
            [], JsonSerializer.SerializeToUtf8Bytes(body), cancellationToken).ConfigureAwait(false);
        var metadata = MetadataJson.Required(response.RootElement, "metadata");
        return IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(metadata.GetRawText()));
    }

    public async Task CommitTransactionAsync(IReadOnlyList<(IReadOnlyList<string> Identifier, JsonArray Requirements, JsonArray Updates)> tableChanges,
        CancellationToken cancellationToken = default)
    {
        RequireEndpoint(CommitTransactionEndpoint);
        ArgumentNullException.ThrowIfNull(tableChanges);
        if (tableChanges.Count == 0) throw new ArgumentException("Transaction requires at least one table change.", nameof(tableChanges));
        var changes = new JsonArray();
        foreach (var (identifier, requirements, updates) in tableChanges)
        {
            if (identifier.Count < 2) throw new ArgumentException("Provide namespace segments followed by a table name.");
            var segments = identifier.Take(identifier.Count - 1).ToArray();
            _ = NamespaceText(segments);
            ValidateSegment(identifier[^1]);
            changes.Add(new JsonObject
            {
                ["identifier"] = new JsonObject { ["namespace"] = JsonSerializer.SerializeToNode(segments), ["name"] = identifier[^1] },
                ["requirements"] = requirements.DeepClone(),
                ["updates"] = updates.DeepClone()
            });
        }
        var body = new JsonObject { ["table-changes"] = changes };
        _ = await SendCoreAsync(HttpMethod.Post, $"v1/{prefix}transactions/commit", [],
            JsonSerializer.SerializeToUtf8Bytes(body), null, expectJson: false, allowNotFound: false, cancellationToken).ConfigureAwait(false);
    }

    internal void RequireCommit() => RequireEndpoint(CommitEndpoint);
}
