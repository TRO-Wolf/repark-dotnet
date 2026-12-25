using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using RePark.Iceberg;

namespace RePark.Cli;

// Namespace and table DDL. Each commit is the request the client's NativeCatalog methods sent.
internal sealed partial class SqlStatementExecutor
{
    private const long MaxStageBytes = 1L << 30;

    private async Task CreateNamespaceAsync(CreateNamespaceStatement create)
    {
        var (alias, ns) = ResolveNamespaceTarget(create.Namespace);
        var catalog = Use(alias);
        string nsText = string.Join('.', ns);
        catalog.WriteSettings(nsText);
        RequireRemoteCatalogWrite(catalog);
        if (create.Properties is { Count: > 0 } && !catalog.IsRemote)
            throw SqlStatementException.Unsupported("Local Iceberg catalogs do not support namespace properties");
        if (catalog.IsRemote)
        {
            if (create.IfNotExists && await NamespaceExistsAsync(catalog, ns)) return;
            var extra = new JsonObject
            {
                ["location"] = null, ["description"] = null,
                ["properties"] = create.Properties is null ? null : new JsonObject(create.Properties.Select(p => KeyValuePair.Create(p.Key, (JsonNode?)p.Value))),
            };
            try
            {
                await RemoteCatalogAsync(catalog, "createNamespace", ns, [nsText], extra);
            }
            catch (IcebergConflictException) when (create.IfNotExists)
            {
            }
            return;
        }
        var request = Request("icebergNamespace", catalog, null, catalog.WriteSettings(nsText));
        request["namespace"] = nsText;
        request["ifNotExists"] = create.IfNotExists;
        await TextAsync(request);
    }

    private async Task DropNamespaceAsync(DropNamespaceStatement drop)
    {
        var (alias, ns) = ResolveNamespaceTarget(drop.Namespace);
        var catalog = Use(alias);
        string nsText = string.Join('.', ns);
        catalog.WriteSettings(nsText);
        RequireRemoteCatalogWrite(catalog);
        if (drop.IfExists && !await NamespaceExistsAsync(catalog, ns)) return;
        if (catalog.IsRemote)
        {
            await RemoteCatalogAsync(catalog, "dropNamespace", ns, [nsText]);
            return;
        }
        var request = Request("icebergDropNamespace", catalog, null, catalog.WriteSettings(nsText));
        request["namespace"] = nsText;
        await TextAsync(request);
    }

    private async Task DropTableAsync(DropTableStatement drop)
    {
        if (drop.Table.Length == 1 && session.IsView(drop.Table[0]))
        {
            outcome.DropViews.Add(drop.Table[0]);
            return;
        }
        var (catalog, parts) = await ResolveCatalogAsync(drop.Table);
        string ns = Namespace(parts);
        catalog.WriteSettings(ns);
        RequireRemoteCatalogWrite(catalog);
        if (drop.IfExists && !await TableExistsAsync(catalog, parts)) return;
        outcome.Invalidate.Add(parts);
        if (catalog.IsRemote)
        {
            await RemoteCatalogAsync(catalog, "dropTable", parts, [ns], new JsonObject { ["purge"] = drop.Purge });
            return;
        }
        var request = Request("icebergDropTable", catalog, parts, catalog.WriteSettings(ns));
        request["identifier"] = Parts(parts);
        request["purge"] = drop.Purge;
        await TextAsync(request);
    }

    private async Task RenameTableAsync(AlterRenameTableStatement rename)
    {
        var (catalog, source) = await ResolveCatalogAsync(await ResolvePartsAsync(rename.Table));
        var dest = rename.Destination;
        string[] destination;
        if (dest.Length >= 3 && session.Catalogs.ContainsKey(dest[0]))
        {
            var (destAlias, resolved) = await ResolveTableIdentifierAsync(dest);
            if (destAlias != catalog.Alias)
                throw SqlStatementException.Invalid("ALTER TABLE RENAME TO cannot move a table across different catalogs");
            destination = resolved;
        }
        else if (dest.Length == 1) destination = [.. source[..^1], dest[0]];
        else destination = dest;
        string sourceNs = Namespace(source), destNs = Namespace(destination);
        outcome.Invalidate.Add(source);
        outcome.Invalidate.Add(destination);
        if (catalog.IsRemote)
        {
            await RemoteCatalogAsync(catalog, "renameTable", source, [sourceNs, destNs],
                new JsonObject { ["destination"] = Parts(destination) });
            return;
        }
        var settings = catalog.WriteSettings(sourceNs);
        catalog.WriteSettings(destNs);
        settings["writeNamespaces"] = sourceNs == destNs ? Parts([sourceNs]) : Parts([sourceNs, destNs]);
        var request = Request("icebergRenameTable", catalog, source, settings);
        request["destination"] = Parts(destination);
        await TextAsync(request);
    }

    private async Task WriteOrderAsync(AlterWriteOrderStatement order)
    {
        var (catalog, parts) = await ResolveCatalogAsync(await ResolvePartsAsync(order.Table));
        catalog.WriteSettings(Namespace(parts));
        var head = await HeadAsync(catalog, parts);
        await SortOrderAsync(catalog, parts, head, order.Fields);
    }

    private async Task SortOrderAsync(SqlCatalog catalog, string[] parts, JsonObject head, IReadOnlyList<SqlSortField> fields)
    {
        var request = Request("icebergSortOrder", catalog, parts, catalog.WriteSettings(Namespace(parts)));
        request["operationId"] = NextOperation();
        request["fields"] = new JsonArray(fields.Select(f => (JsonNode?)new JsonObject
        {
            ["sourceColumn"] = f.SourceColumn, ["transform"] = "identity", ["direction"] = f.Direction, ["nullOrder"] = f.NullOrder,
        }).ToArray());
        request["expectedTableUuid"] = head["uuid"]!.DeepClone();
        request["expectedSnapshotId"] = head["snapshot_id"]?.DeepClone();
        request["expectedSchemaId"] = head["schema_id"]!.DeepClone();
        await CommitAsync(catalog, request, parts);
    }

    private async Task AlterRefAsync(AlterRefStatement alter)
    {
        var (catalog, parts) = await ResolveCatalogAsync(await ResolvePartsAsync(alter.Table));
        catalog.WriteSettings(Namespace(parts));
        var head = await HeadAsync(catalog, parts);
        string kind = alter.Kind == SqlRefKind.Branch ? "Branch" : "Tag";
        if (alter.Action == SqlRefAction.Drop)
        {
            await RefAsync(catalog, parts, head, $"drop{kind}", new JsonObject { ["name"] = alter.Name, ["ifExists"] = alter.IfExists });
            return;
        }
        long? target = alter.SnapshotId ?? head["snapshot_id"]?.GetValue<long?>();
        if (target is null)
            throw SqlStatementException.Invalid(
                $"Cannot create {kind.ToLowerInvariant()} {SqlStatementLexer.Repr(alter.Name)} on a table with no current snapshot");
        bool exists = head["refs"] is JsonObject refs && refs.ContainsKey(alter.Name);
        if (alter.IfNotExists && exists) return;
        bool replace = alter.Action == SqlRefAction.Replace || (alter.Action == SqlRefAction.CreateOrReplace && exists);
        var payload = new JsonObject { ["name"] = alter.Name, ["snapshotId"] = target };
        if (alter.Kind == SqlRefKind.Branch)
        {
            JsonObject? options = null;
            if (alter.Retention is { } retention)
            {
                options = new JsonObject();
                if (retention.MinSnapshotsToKeep is { } min) options["minSnapshotsToKeep"] = min;
                if (retention.MaxSnapshotAgeMs is { } age) options["maxSnapshotAgeMs"] = age;
                if (retention.MaxRefAgeMs is { } refAge) options["maxRefAgeMs"] = refAge;
                if (options.Count == 0) options = null;
            }
            payload["refOptions"] = options;
        }
        else payload["maxRefAgeMs"] = alter.Retention?.MaxRefAgeMs;
        await RefAsync(catalog, parts, head, (replace ? "replace" : "create") + kind, payload);
    }

    private async Task<JsonObject> RefAsync(SqlCatalog catalog, string[] parts, JsonObject head, string action, JsonObject payload)
    {
        var request = Request("icebergRef", catalog, parts, catalog.WriteSettings(Namespace(parts)));
        request["operationId"] = NextOperation();
        request["refAction"] = action;
        foreach (var (key, value) in payload) request[key] = value?.DeepClone();
        request["expectedTableUuid"] = head["uuid"]!.DeepClone();
        return await CommitAsync(catalog, request, parts);
    }

    private async Task AlterTableAsync(SqlStatement statement)
    {
        string[] written = statement switch
        {
            AlterSchemaStatement s => s.Table, AlterPartitionStatement s => s.Table,
            AlterSetPropertiesStatement s => s.Table, AlterUnsetPropertiesStatement s => s.Table,
            _ => throw new ArgumentOutOfRangeException(nameof(statement)),
        };
        var identifier = await ResolvePartsAsync(written);
        var (catalog, parts) = await ResolveCatalogAsync(identifier);
        string ns = Namespace(parts);
        catalog.WriteSettings(ns);
        RejectView(identifier, "ALTER TABLE");
        var head = await HeadAsync(catalog, parts);
        JsonObject request;
        switch (statement)
        {
            case AlterSchemaStatement schema:
                request = Request("icebergEvolve", catalog, parts, catalog.WriteSettings(ns));
                request["changes"] = new JsonArray(schema.Changes.Select(change =>
                {
                    var wire = new JsonObject { ["op"] = change.Op, ["column"] = change.Column };
                    if (change.Type is not null) wire["type"] = change.Type;
                    if (change.To is not null) wire["to"] = change.To;
                    if (change.RelativeTo is not null) wire["relativeTo"] = change.RelativeTo;
                    return (JsonNode?)wire;
                }).ToArray());
                request["expectedSchemaId"] = head["schema_id"]!.DeepClone();
                break;
            case AlterPartitionStatement partition:
                request = Request("icebergPartition", catalog, parts, catalog.WriteSettings(ns));
                var change = new JsonObject { ["op"] = partition.Add ? "add" : "remove", ["name"] = partition.Name };
                if (partition.Add)
                {
                    change["sourceColumn"] = partition.SourceColumn;
                    change["transform"] = partition.Transform;
                }
                request["changes"] = new JsonArray(change);
                request["expectedSchemaId"] = head["schema_id"]!.DeepClone();
                request["expectedSpecId"] = head["spec_id"]!.DeepClone();
                break;
            case AlterSetPropertiesStatement set:
                request = Request("icebergProperties", catalog, parts, catalog.WriteSettings(ns));
                request["updates"] = new JsonObject(set.Properties.Select(p => KeyValuePair.Create(p.Key, (JsonNode?)p.Value)));
                break;
            default:
                var unset = (AlterUnsetPropertiesStatement)statement;
                request = Request("icebergProperties", catalog, parts, catalog.WriteSettings(ns));
                request["removals"] = Parts(unset.Keys);
                break;
        }
        request["operationId"] = NextOperation();
        request["expectedTableUuid"] = head["uuid"]!.DeepClone();
        request["expectedSnapshotId"] = head["snapshot_id"]?.DeepClone();
        await CommitAsync(catalog, request, parts);
    }

    private async Task CreateTableAsync(CreateTableStatement create)
    {
        var identifier = await ResolvePartsAsync(create.Table);
        var (catalog, parts) = await ResolveCatalogAsync(identifier);
        string ns = Namespace(parts);
        catalog.WriteSettings(ns);
        if (catalog.IsRemote && !RemoteWritesEnabled())
            throw SqlStatementException.Denied("Remote writes require a pre-existing table");
        if (create.IfNotExists && await TableExistsAsync(catalog, parts)) return;
        bool replace = create.OrReplace && await TableExistsAsync(catalog, parts);
        var partition = create.Partition is null ? null
            : new JsonArray(create.Partition.Select(f => (JsonNode?)new JsonObject
            {
                ["op"] = "add", ["name"] = f.Name, ["sourceColumn"] = f.SourceColumn, ["transform"] = f.Transform,
            }).ToArray());
        var properties = create.Properties is { Count: > 0 } props
            ? new JsonObject(props.Select(p => KeyValuePair.Create(p.Key, (JsonNode?)p.Value)))
            : null;
        if (create.Columns is { } schema)
        {
            if (replace) await ReplaceTableAsync(catalog, parts, schema, null, create.FormatVersion, partition, properties);
            else await CreateEmptyAsync(catalog, parts, schema, create.FormatVersion ?? 2, partition, properties, create.Location);
        }
        else
        {
            var source = await BindQueryAsync(create.Query!);
            if (replace) await ReplaceTableAsync(catalog, parts, null, source, create.FormatVersion, partition, properties);
            else
            {
                var request = WriteRequest("icebergWrite", catalog, parts, source, "create");
                request["formatVersion"] = create.FormatVersion ?? 2;
                request["initialPartition"] = partition?.DeepClone();
                if (properties is not null) request["tableProperties"] = properties.DeepClone();
                await CommitAsync(catalog, request, parts);
            }
        }
        if (create.WriteOrder is { Count: > 0 } order)
            await SortOrderAsync(catalog, parts, await HeadAsync(catalog, parts), order);
    }

    /// <summary>The client's create_table: direct creation for nested types, metadata or a location, else an empty write.</summary>
    private async Task CreateEmptyAsync(SqlCatalog catalog, string[] parts, Schema schema, int formatVersion,
        JsonArray? partition, JsonObject? properties, string? location)
    {
        bool direct = location is not null || schema.FieldsList.Any(f => f.DataType is NestedType || f.HasMetadata);
        if (direct)
        {
            var request = Request("icebergCreateEmpty", catalog, parts, catalog.WriteSettings(Namespace(parts)));
            request["operationId"] = NextOperation();
            request["formatVersion"] = formatVersion;
            request["inputSchema"] = SerializeSchema(schema);
            if (partition is not null) request["initialPartition"] = partition.DeepClone();
            if (properties is not null) request["tableProperties"] = properties.DeepClone();
            if (location is not null) request["location"] = location;
            await CommitAsync(catalog, request, parts);
            return;
        }
        await WithEmptySourceAsync(schema, async source =>
        {
            var request = WriteRequest("icebergWrite", catalog, parts, source, "createEmpty", sessionOptions: false);
            request["formatVersion"] = formatVersion;
            request["initialPartition"] = partition?.DeepClone();
            if (properties is not null) request["tableProperties"] = properties.DeepClone();
            await CommitAsync(catalog, request, parts);
        });
    }

    private async Task ReplaceTableAsync(SqlCatalog catalog, string[] parts, Schema? schema, BoundQuery? source,
        int? formatVersion, JsonArray? partition, JsonObject? properties)
    {
        if (catalog.IsRemote && !RemoteWritesEnabled())
            throw SqlStatementException.Denied("Remote table replacement requires REPARK_ICEBERG_REMOTE_CATALOG_WRITE=1");
        var settings = catalog.WriteSettings(Namespace(parts));
        JsonObject request;
        if (source is not null)
        {
            request = Request("icebergReplaceTable", catalog, parts, settings);
            request["plan"] = source.Plan.DeepClone();
            request["sources"] = source.Sources.DeepClone();
        }
        else
        {
            request = Request("icebergReplaceTable", catalog, parts, settings);
            request["inputSchema"] = SerializeSchema(schema!);
        }
        request["options"] = session.Options.DeepClone();
        request["operationId"] = NextOperation();
        request["maxStageBytes"] = MaxStageBytes;
        if (formatVersion is not null) request["formatVersion"] = formatVersion;
        if (partition is not null) request["initialPartition"] = partition.DeepClone();
        if (properties is not null) request["tableProperties"] = properties.DeepClone();
        await CommitAsync(catalog, request, parts);
    }

    private async Task TruncateAsync(TruncateTableStatement truncate)
    {
        var identifier = await ResolvePartsAsync(truncate.Table);
        var (catalog, parts) = await ResolveCatalogAsync(identifier);
        catalog.WriteSettings(Namespace(parts));
        var head = await HeadAsync(catalog, parts);
        var current = new JsonObject();
        var scan = await ReadTableAsync(identifier, current);
        var schema = await AnalyzeAsync(scan, current);
        await WithEmptySourceAsync(schema, async source =>
        {
            var request = WriteRequest("icebergWriteChecked", catalog, parts, source, "overwrite");
            Expect(request, head);
            await CommitAsync(catalog, request, parts);
        });
    }

    /// <summary>A write request carrying a source plan, with the fields the client's _write always sent.</summary>
    private JsonObject WriteRequest(string action, SqlCatalog catalog, string[] parts, BoundQuery source, string mode,
        bool sessionOptions = true)
    {
        var request = Request(action, catalog, parts, catalog.WriteSettings(Namespace(parts)));
        request["plan"] = source.Plan.DeepClone();
        request["sources"] = source.Sources.DeepClone();
        request["options"] = sessionOptions ? session.Options.DeepClone() : new JsonObject();
        request["operationId"] = NextOperation();
        request["mode"] = mode;
        request["expectedSnapshotId"] = null;
        request["expectedTableUuid"] = null;
        request["requireExpectedSnapshot"] = false;
        request["expectedSchemaId"] = null;
        request["expectedSpecId"] = null;
        request["epoch"] = null;
        request["initialPartition"] = null;
        request["maxStageBytes"] = MaxStageBytes;
        request["formatVersion"] = 2;
        request["branch"] = null;
        return request;
    }

    private static JsonNode? BranchSnapshot(JsonObject head, string? branch)
    {
        if (string.IsNullOrEmpty(branch) || branch == "main")
            return head["snapshot_id"]?.DeepClone();
        if (head["refs"] is JsonObject refs)
            return refs[branch] is JsonObject entry && entry["type"]?.GetValue<string>() == "branch"
                ? entry["snapshot_id"]?.DeepClone()
                : null;
        return head["snapshot_id"]?.DeepClone();
    }

    /// <summary>Guard a write on the exact revision that was inspected.</summary>
    private static void Expect(JsonObject request, JsonObject head, string? branch = null)
    {
        request["expectedTableUuid"] = head["uuid"]!.DeepClone();
        request["expectedSnapshotId"] = BranchSnapshot(head, branch);
        request["requireExpectedSnapshot"] = true;
        request["expectedSchemaId"] = head["schema_id"]!.DeepClone();
        request["expectedSpecId"] = head["spec_id"]!.DeepClone();
    }

    /// <summary>Stage an empty Arrow IPC source with the given schema, as the client's empty DataFrame did.</summary>
    private async Task WithEmptySourceAsync(Schema schema, Func<BoundQuery, Task> write)
    {
        string directory = Directory.CreateTempSubdirectory("repark-statement-").FullName;
        try
        {
            string path = Path.Combine(directory, "empty.arrows");
            await using (var file = File.Create(path))
            using (var writer = new ArrowStreamWriter(file, schema, leaveOpen: true))
            {
                await writer.WriteStartAsync(token);
                await writer.WriteEndAsync(token);
            }
            var plan = new JsonObject { ["op"] = "scan", ["name"] = "__statement_empty" };
            await write(new BoundQuery(plan, new JsonObject { ["__statement_empty"] = path }));
        }
        finally
        {
            try
            {
                Directory.Delete(directory, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }

    private static string SerializeSchema(Schema schema)
    {
        using var stream = new MemoryStream();
        using (var writer = new ArrowStreamWriter(stream, schema, leaveOpen: true))
            writer.WriteStart();
        // A schema-only stream: the client sent pa.Schema.serialize(), one schema message without an end marker.
        return Convert.ToBase64String(stream.ToArray());
    }
}
