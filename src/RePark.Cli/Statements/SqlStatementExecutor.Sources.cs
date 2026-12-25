using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;

namespace RePark.Cli;

// Binding catalog queries: views, Iceberg pins, metadata tables, branch and tag suffixes and WAP reads.
internal sealed partial class SqlStatementExecutor
{
    private static readonly HashSet<string> MetadataTables = new(StringComparer.Ordinal)
    {
        "snapshots", "history", "refs", "files", "data_files", "delete_files", "manifests", "entries", "all_entries",
        "partitions", "metadata_log_entries",
    };

    private static readonly string[] RelationKeys = ["input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"];
    private static readonly string[] ExpressionKeys = ["where", "expr", "predicate", "having", "on"];
    private static readonly string[] ListKeys = ["items", "columns", "args"];

    /// <summary>A bound source plan with the sources it reads, ready for a write request.</summary>
    private sealed record BoundQuery(JsonObject Plan, JsonObject Sources);

    private int sourceCount;

    /// <summary>Plan phase for a query: pin referenced tables and return placeholders the client materializes.</summary>
    private async Task<string> PlanQueryAsync()
    {
        if (session.Catalogs.Count == 0) return new JsonObject { ["kind"] = "query", ["plan"] = null }.ToJsonString();
        try
        {
            var plan = await BindAsync(SqlPlanner.ParseCatalogQuery(session.Text), placeholders: true, new JsonObject());
            return new JsonObject { ["kind"] = "query", ["plan"] = plan }.ToJsonString();
        }
        catch (NeedsHostException needed)
        {
            // A referenced catalog lives outside the worker's environment: the client pins it there.
            return new JsonObject { ["kind"] = "query", ["plan"] = null, ["catalog"] = needed.Alias }.ToJsonString();
        }
    }

    /// <summary>Bind a SELECT, WITH or VALUES query for a write: views inline, Iceberg tables pinned.</summary>
    private async Task<BoundQuery> BindQueryAsync(string sql)
    {
        var sources = (JsonObject)session.Sources.DeepClone();
        var plan = await BindAsync(SqlPlanner.ParseCatalogQuery(sql), placeholders: false, sources);
        return new BoundQuery(plan, sources);
    }

    private async Task<Schema> AnalyzeAsync(JsonObject plan, JsonObject sources)
    {
        var request = new JsonObject
        {
            ["action"] = "analyze", ["plan"] = plan.DeepClone(), ["sources"] = sources.DeepClone(), ["options"] = session.Options.DeepClone(),
        };
        var (schema, batches) = await ArrowAsync(request);
        foreach (var batch in batches) batch.Dispose();
        return schema;
    }

    private async Task<JsonObject> BindAsync(JsonObject plan, bool placeholders, JsonObject sources)
    {
        var pins = new Dictionary<string, JsonObject>(StringComparer.Ordinal);
        return await VisitAsync(plan);

        async Task<JsonObject> VisitAsync(JsonObject node)
        {
            token.ThrowIfCancellationRequested();
            if (node["op"]?.GetValue<string>() == "table") return await TableAsync(node);
            foreach (var key in RelationKeys)
                if (node[key] is JsonObject child)
                    node[key] = await VisitAsync(child);
            foreach (var key in ExpressionKeys)
                if (node[key] is JsonObject expression)
                    await VisitAsync(expression);
            foreach (var key in ListKeys)
                if (node[key] is JsonArray items)
                    foreach (var item in items.OfType<JsonObject>().ToArray())
                        await VisitAsync(item);
            return node;
        }

        async Task<JsonObject> TableAsync(JsonObject node)
        {
            var parts = node["identifier"]!.AsArray().Select(p => p!.GetValue<string>()).ToArray();
            long? snapshot = node["snapshotId"] is { } snap ? long.Parse(snap.ToString(), CultureInfo.InvariantCulture) : null;
            string? reference = node["ref"]?.GetValue<string>();
            string? referenceType = null;
            long? asOf = node["asOfTimestampMs"]?.GetValue<long>();
            if (parts.Length == 1 && snapshot is null && reference is null && asOf is null && session.IsView(parts[0]))
            {
                if (!placeholders && session.IsStreamingView(parts[0]))
                    throw new ArgumentException("Queries with streaming sources must be executed with writeStream.start()");
                return placeholders ? new JsonObject { ["op"] = "view", ["name"] = parts[0] } : session.ExpandView(parts[0]);
            }
            string? metadataTable = null;
            // Iceberg .branch_<name> and .tag_<name> identifier suffixes.
            if (parts.Length >= 2 && (parts[^1].StartsWith("branch_", StringComparison.Ordinal) || parts[^1].StartsWith("tag_", StringComparison.Ordinal)))
            {
                string kind = parts[^1].StartsWith("branch_", StringComparison.Ordinal) ? "branch" : "tag";
                string suffix = parts[^1][(kind.Length + 1)..];
                if (suffix.Length > 0)
                {
                    if (snapshot is not null || reference is not null || asOf is not null)
                        throw SqlStatementException.Invalid("Cannot combine .branch_/.tag_ suffix with VERSION AS OF or TIMESTAMP AS OF");
                    reference = suffix;
                    referenceType = kind;
                    parts = parts[..^1];
                }
            }
            var target = parts;
            string? current = session.CurrentCatalog;
            var ns = session.CurrentNamespace;
            bool hasCurrent = !string.IsNullOrEmpty(current);
            if (parts.Length == 1 && hasCurrent && ns is { Length: > 0 }) target = [current!, .. ns, parts[0]];
            else if (parts.Length == 2)
            {
                if (MetadataTables.Contains(parts[^1].ToLowerInvariant()) && hasCurrent && ns is { Length: > 0 })
                {
                    if (await SafeTableExistsAsync(current!, parts)) target = [current!, .. parts];
                    else if (await SafeTableExistsAsync(current!, [.. ns, parts[0]]))
                    {
                        metadataTable = parts[^1].ToLowerInvariant();
                        target = [current!, .. ns, parts[0]];
                    }
                    else target = [current!, .. parts];
                }
                else if (hasCurrent) target = [current!, .. parts];
            }
            else if (parts.Length == 3 && !session.Catalogs.ContainsKey(parts[0]) && MetadataTables.Contains(parts[^1].ToLowerInvariant()) && hasCurrent)
            {
                if (await SafeTableExistsAsync(current!, parts)) target = [current!, .. parts];
                else
                {
                    metadataTable = parts[^1].ToLowerInvariant();
                    target = [current!, parts[0], parts[1]];
                }
            }
            else if (parts.Length >= 4 && MetadataTables.Contains(parts[^1].ToLowerInvariant()))
            {
                if (session.Catalogs.ContainsKey(parts[0]))
                {
                    if (await SafeTableExistsAsync(parts[0], parts[1..])) target = parts;
                    else
                    {
                        metadataTable = parts[^1].ToLowerInvariant();
                        target = parts[..^1];
                    }
                }
                else if (hasCurrent)
                {
                    if (await SafeTableExistsAsync(current!, parts)) target = [current!, .. parts];
                    else
                    {
                        metadataTable = parts[^1].ToLowerInvariant();
                        target = [current!, .. parts[..^1]];
                    }
                }
                else
                {
                    metadataTable = parts[^1].ToLowerInvariant();
                    target = parts[..^1];
                }
            }
            if (session.WapBranch is { } wap && snapshot is null && reference is null && asOf is null && metadataTable is null)
            {
                reference = wap;
                referenceType = "branch";
            }
            string key = JsonSerializer.Serialize(new object?[] { target, snapshot, reference, referenceType, asOf, metadataTable });
            if (!pins.TryGetValue(key, out var pinned))
            {
                pinned = await PinNodeAsync(target, snapshot, reference, referenceType, asOf, metadataTable, placeholders, sources);
                pins[key] = pinned;
            }
            return (JsonObject)pinned.DeepClone();
        }
    }

    private async Task<bool> SafeTableExistsAsync(string alias, string[] parts)
    {
        if (!session.Catalogs.ContainsKey(alias) || parts.Length < 2) return false;
        try
        {
            return await TableExistsAsync(Use(alias), parts);
        }
        catch (Exception error) when (error is not (NeedsHostException or OperationCanceledException))
        {
            return false;
        }
    }

    /// <summary>Pin one table revision and build its scan node, as the client's read.iceberg did.</summary>
    private async Task<JsonObject> PinNodeAsync(string[] identifier, long? snapshot, string? reference, string? referenceType,
        long? asOf, string? metadataTable, bool placeholder, JsonObject sources)
    {
        ValidateSelection(snapshot, reference, asOf);
        var (catalog, parts) = await ResolveCatalogAsync(identifier);
        var request = Request("icebergPin", catalog, parts);
        request["options"] = session.Options.DeepClone();
        request["snapshotId"] = snapshot;
        request["appendRange"] = null;
        request["reference"] = reference;
        request["referenceType"] = referenceType;
        request["asOfTimestampMs"] = asOf;
        var pin = JsonNode.Parse(await TextAsync(request));
        var metadata = new JsonObject { ["pin"] = pin, ["logicalPrefix"] = catalog.LogicalPrefix };
        if (catalog.Remote is { } remote)
        {
            metadata["remote"] = remote.DeepClone();
            metadata["identifier"] = Parts(parts);
        }
        if (metadataTable is not null) metadata["metadataTable"] = metadataTable;
        if (placeholder)
        {
            return new JsonObject
            {
                ["op"] = "icebergSource",
                ["key"] = $"pin{sourceCount++}",
                ["path"] = catalog.IsRemote ? null : catalog.ScanSource(session.TempDirectory),
                ["metadata"] = metadata,
            };
        }
        string name = $"__statement_iceberg_{sourceCount++}";
        sources[name] = catalog.ScanSource(session.TempDirectory);
        var node = new JsonObject { ["op"] = "iceberg", ["name"] = name };
        foreach (var (key, value) in metadata) node[key] = value?.DeepClone();
        return node;
    }

    private static void ValidateSelection(long? snapshot, string? reference, long? asOf)
    {
        if ((snapshot is null ? 0 : 1) + (reference is null ? 0 : 1) + (asOf is null ? 0 : 1) > 1)
            throw SqlStatementException.Invalid("Specify only one Iceberg snapshot selector");
        if (snapshot is <= 0) throw SqlStatementException.Invalid("A positive Iceberg snapshot ID is required");
        if (reference is not null && string.IsNullOrWhiteSpace(reference))
            throw SqlStatementException.Invalid("Expected a nonempty Iceberg branch or tag name");
    }

    /// <summary>Pin the current revision of a table for a MERGE source, without WAP redirection.</summary>
    private async Task<JsonObject> ReadTableAsync(string[] identifier, JsonObject sources) =>
        await PinNodeAsync(identifier, null, null, null, null, null, placeholder: false, sources);

    /// <summary>Project source columns positionally onto new names.</summary>
    private static JsonObject Rename(JsonObject input, IEnumerable<(string Source, string Target)> columns) => new()
    {
        ["op"] = "project",
        ["input"] = input,
        ["columns"] = new JsonArray(columns.Select(c =>
            (JsonNode?)new JsonObject { ["name"] = c.Target, ["expr"] = new JsonObject { ["col"] = c.Source } }).ToArray()),
    };
}
