using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static partial class IcebergRequests
{
    internal sealed record Mutation(IcebergLocalCatalog? Catalog, IcebergWriteRequest Write, JsonElement Predicate,
        JsonElement? Assignments, bool IsMerge, bool RequiresInput, long MaxStageBytes,
        JsonObject? RemoteRequest = null, bool RebindTargetSnapshot = false)
    {
        internal async Task<string> ApplyAsync(Relation? incoming, EngineOptions options, CancellationToken token,
            IReadOnlyList<IcebergScanPin>? sourcePins = null)
        {
            if (RequiresInput != (incoming is not null)) throw new ArgumentException("Invalid row mutation input.");
            IcebergWriteReceipt receipt;
            if (RemoteRequest is not null)
            {
                var settings = IcebergRemoteReadFactory.Parse(RemoteRequest["remote"]!.Deserialize<JsonElement>());
                var remoteId = RemoteRequest["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing table identifier.");
                var grants = RemoteRequest["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant.");
                if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
                {
                    using var glue = await IcebergGlueWriter.OpenFromContextAsync(settings, remoteId, grants, readOnly: false, token);
                    if (IsMerge)
                        receipt = await IcebergRowMutation.SqlMergeAsync(glue, Write, incoming!, Predicate, options, MaxStageBytes, sourcePins, token, RebindTargetSnapshot);
                    else if (Assignments is { } assignments)
                        receipt = await IcebergRowMutation.UpdateAsync(glue, Write, Predicate, assignments, options, MaxStageBytes, token);
                    else
                    {
                        var request = incoming is null ? Write : Write with { InputSchemaJson = IcebergDataWriter.SchemaJson(incoming.Schema) };
                        receipt = await IcebergRowMutation.ApplyAsync(glue, request, incoming, Predicate, options, MaxStageBytes, token);
                    }
                }
                else
                {
                    using var remote = await IcebergRestWriter.OpenAsync(settings, remoteId, grants, token);
                    if (IsMerge)
                        receipt = await IcebergRowMutation.SqlMergeAsync(remote, Write, incoming!, Predicate, options, MaxStageBytes, sourcePins, token, RebindTargetSnapshot);
                    else if (Assignments is { } assignments)
                        receipt = await IcebergRowMutation.UpdateAsync(remote, Write, Predicate, assignments, options, MaxStageBytes, token);
                    else
                    {
                        var request = incoming is null ? Write : Write with { InputSchemaJson = IcebergDataWriter.SchemaJson(incoming.Schema) };
                        receipt = await IcebergRowMutation.ApplyAsync(remote, request, incoming, Predicate, options, MaxStageBytes, token);
                    }
                }
            }
            else if (IsMerge)
                receipt = await IcebergRowMutation.SqlMergeAsync(Catalog!, Write, incoming!, Predicate, options, MaxStageBytes, sourcePins, token);
            else if (Assignments is { } assignments)
                receipt = await IcebergRowMutation.UpdateAsync(Catalog!, Write, Predicate, assignments, options, MaxStageBytes, token);
            else
            {
                var request = incoming is null ? Write : Write with { InputSchemaJson = IcebergDataWriter.SchemaJson(incoming.Schema) };
                receipt = await IcebergRowMutation.ApplyAsync(Catalog!, request, incoming, Predicate, options, MaxStageBytes, token);
            }
            return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
        }
    }

    internal static Mutation ParseMutation(JsonObject request)
    {
        if (request["logicalPrefix"] is not null ||
            request["epoch"] is not null || request["initialPartition"] is not null)
            throw new NotSupportedException("Row mutations require an existing writable local Iceberg batch target.");
        string? mode = request["mode"]?.GetValue<string>();
        if (mode is not ("delete" or "overwriteWhere" or "update" or "sqlMerge"))
            throw new ArgumentException("Expected delete, update, sqlMerge or overwriteWhere.");
        bool merge = mode == "sqlMerge";
        bool remote = request["remote"] is not null;
        if (request.ContainsKey("mergeRebindTargetSnapshot") && (!remote || !merge))
            throw new NotSupportedException("Only remote SQL MERGE accepts a rebound target snapshot.");
        bool rebind = request.ContainsKey("mergeRebindTargetSnapshot")
            ? request["mergeRebindTargetSnapshot"]?.GetValue<bool>() ?? throw new ArgumentException("Expected a boolean MERGE replay binding.")
            : false;
        if (request.ContainsKey("assignments") || (mode != "update" && request.ContainsKey("updateClause")) ||
            (mode is "update" or "sqlMerge" && request.ContainsKey("predicate")) ||
            (!merge && (request.ContainsKey("mergeClause") || request.ContainsKey("sourceAlias"))) ||
            (mode == "overwriteWhere" && request.ContainsKey("targetAlias")))
            throw new ArgumentException("Conflicting row mutation fields.");
        JsonObject predicate;
        JsonElement? assignments = null;
        if (merge)
        {
            string Required(string name) => request[name]?.GetValue<string>() ??
                throw new ArgumentException($"Missing MERGE field '{name}'.");
            predicate = SqlPlanner.ParseMergeClause(Required("mergeClause"), Required("targetAlias"), Required("sourceAlias"));
        }
        else if (mode == "update")
        {
            var clause = request["updateClause"]?.GetValue<string>() ?? throw new ArgumentException("Missing UPDATE clause.");
            string? targetAlias = request["targetAlias"]?.GetValue<string>();
            var update = SqlPlanner.ParseUpdateClause(clause, targetAlias);
            predicate = update.Predicate;
            assignments = JsonSerializer.SerializeToElement(update.Assignments);
        }
        else
        {
            string? targetAlias = request["targetAlias"]?.GetValue<string>();
            predicate = request["predicate"] switch
            {
                JsonObject expression => expression,
                JsonValue value when value.TryGetValue<string>(out var sql) => SqlPlanner.ParsePredicate(sql, targetAlias),
                _ => throw new ArgumentException("Expected an Iceberg row predicate.")
            };
        }
        long maxStageBytes = request["maxStageBytes"]?.GetValue<long>() ?? 1L << 30;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        var write = new IcebergWriteRequest(request["identifier"]?.Deserialize<string[]>() ??
            throw new ArgumentException("Missing Iceberg identifier."), IcebergWriteMode.Overwrite, Operation(request),
            mode, request["expectedTableUuid"]?.GetValue<string>(),
            request["expectedSnapshotId"]?.GetValue<long>(), request["requireExpectedSnapshot"]?.GetValue<bool>() ?? false,
            ExpectedSchemaId: request["expectedSchemaId"]?.GetValue<int>(), ExpectedSpecId: request["expectedSpecId"]?.GetValue<int>())
        {
            Branch = request["branch"]?.GetValue<string>()
        };
        bool requiresInput = mode is "overwriteWhere" or "sqlMerge";
        if (mode != "overwriteWhere" && (!write.RequireExpectedSnapshot || !request.ContainsKey("expectedSnapshotId") ||
            string.IsNullOrWhiteSpace(write.ExpectedTableUuid) || write.ExpectedSchemaId is null || write.ExpectedSpecId is null))
            throw new ArgumentException($"{mode.ToUpperInvariant()} requires an expected table, snapshot, schema and partition spec.");
        return new(remote ? null : Writable(request), write, JsonSerializer.SerializeToElement(predicate), assignments, merge,
            requiresInput, maxStageBytes, remote ? (JsonObject)request.DeepClone() : null, rebind);
    }

    // Use the prepared plan, so a caller cannot supply a source revision separate from the scan.
    internal static IEnumerable<IcebergScanPin> MergePins(JsonElement node)
    {
        if (node.ValueKind == JsonValueKind.Object)
        {
            if (node.TryGetProperty("op", out var op) && op.ValueKind == JsonValueKind.String && op.GetString() == "iceberg")
            {
                yield return node.GetProperty("pin").Deserialize<IcebergScanPin>(JsonSerializerOptions.Web) ??
                    throw new ArgumentException("MERGE requires a pinned Iceberg source.");
                yield break;
            }
            foreach (var field in node.EnumerateObject())
                foreach (var pin in MergePins(field.Value)) yield return pin;
        }
        else if (node.ValueKind == JsonValueKind.Array)
            foreach (var item in node.EnumerateArray())
                foreach (var pin in MergePins(item)) yield return pin;
    }

    internal static bool HasMergeFields(JsonObject request) =>
        request.ContainsKey("mergeClause") || request.ContainsKey("targetAlias") || request.ContainsKey("sourceAlias");
}
