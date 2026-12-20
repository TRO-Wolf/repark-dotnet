using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

// INSERT, DELETE, UPDATE and MERGE. Every commit is guarded on the inspected table revision.
internal sealed partial class SqlStatementExecutor
{
    private async Task InsertAsync(InsertStatement insert)
    {
        string mode = insert.Mode == SqlInsertMode.Append ? "append" : session.DynamicOverwrite ? "overwritePartitions" : "overwrite";
        string? branch = insert.Branch ?? session.WapBranch;
        var identifier = await ResolvePartsAsync(insert.Table);
        var (catalog, parts) = await ResolveCatalogAsync(identifier);
        catalog.WriteSettings(Namespace(parts));
        var head = await HeadAsync(catalog, parts);
        var target = (await InspectAsync(catalog, parts, "snapshot"))!.AsObject();
        var pin = target["pin"]!.AsObject();
        if (Text(head["uuid"]) != Text(pin["table_uuid"]) || Text(head["snapshot_id"]) != Text(pin["snapshot_id"])
            || Text(head["schema_id"]) != Text(pin["schema_id"]))
            throw new IcebergConflictException("Iceberg target changed while binding SQL INSERT");
        var fields = target["current_schema"]!["fields"]!.AsArray().Select(f => f!.AsObject()).ToList();
        var targetNames = fields.Select(f => f["name"]!.GetValue<string>()).ToList();

        if (insert.StaticPartition is { } staticPartition)
        {
            var unknown = staticPartition.Select(p => p.Key).Where(k => !targetNames.Contains(k)).Distinct().Order(StringComparer.Ordinal).ToList();
            if (unknown.Count > 0)
                throw SqlStatementException.Invalid(
                    $"INSERT PARTITION references unknown column(s): [{string.Join(", ", unknown.Select(SqlStatementLexer.Repr))}]");
            var source = await BindQueryAsync(insert.Query);
            var sourceNames = (await AnalyzeAsync(source.Plan, source.Sources)).FieldsList.Select(f => f.Name).ToList();
            var staticNames = staticPartition.Select(p => p.Key).ToHashSet(StringComparer.Ordinal);
            var dataNames = targetNames.Where(n => !staticNames.Contains(n)).ToList();
            JsonObject plan;
            if (sourceNames.Count == dataNames.Count)
            {
                var columns = new JsonArray(sourceNames.Zip(dataNames).Select(pair => (JsonNode?)new JsonObject
                {
                    ["name"] = pair.Second, ["expr"] = new JsonObject { ["col"] = pair.First },
                }).ToArray());
                foreach (var (column, value) in staticPartition)
                    columns.Add(new JsonObject { ["name"] = column, ["expr"] = new JsonObject { ["lit"] = Literal(value.Value) } });
                var projected = new JsonObject { ["op"] = "project", ["input"] = source.Plan, ["columns"] = columns };
                plan = Rename(projected, targetNames.Select(n => (n, n)));
            }
            else if (sourceNames.Count == targetNames.Count) plan = Rename(source.Plan, sourceNames.Zip(targetNames));
            else throw SqlStatementException.Invalid("INSERT PARTITION SELECT column count does not match target table");
            var bound = new BoundQuery(plan, source.Sources);
            if (insert.Mode == SqlInsertMode.Append)
            {
                var request = WriteRequest("icebergWriteChecked", catalog, parts, bound, "append");
                Expect(request, head);
                request["branch"] = branch;
                await CommitAsync(catalog, request, parts);
            }
            else
            {
                string predicate = string.Join(" AND ", staticPartition.Select(p => $"`{p.Key}` = {p.Value.SqlLiteral}"));
                await MutationAsync(catalog, parts, head, bound, "overwriteWhere", branch,
                    new JsonObject { ["predicate"] = predicate });
            }
            return;
        }

        var names = insert.Columns?.ToList() ?? targetNames;
        if (insert.Columns is { } listed)
        {
            if (listed.Any(c => !targetNames.Contains(c)))
                throw SqlStatementException.Invalid("INSERT column list contains a column absent from the target");
            if (fields.Any(f => f["required"]?.GetValue<bool>() == true && !listed.Contains(f["name"]!.GetValue<string>())))
                throw SqlStatementException.Invalid("INSERT column list omits a required target column");
        }
        var query = await BindQueryAsync(insert.Query);
        var outputNames = (await AnalyzeAsync(query.Plan, query.Sources)).FieldsList.Select(f => f.Name).ToList();
        JsonObject writePlan = query.Plan;
        if (insert.ByName)
        {
            // Spark 3.5 requires every field for BY NAME, including nullable
            // targets. The native writer already binds by exact field name.
            var supplied = outputNames.ToHashSet(StringComparer.Ordinal);
            if (supplied.Count != outputNames.Count)
                throw SqlStatementException.Invalid("INSERT BY NAME SELECT contains duplicate output names");
            if (supplied.Any(n => !targetNames.Contains(n)))
                throw SqlStatementException.Invalid("INSERT BY NAME SELECT contains a column absent from the target");
            if (supplied.Count != targetNames.Count)
            {
                if (fields.Any(f => f["required"]?.GetValue<bool>() == true && !supplied.Contains(f["name"]!.GetValue<string>())))
                    throw SqlStatementException.Invalid("INSERT BY NAME SELECT omits a required target column");
                throw SqlStatementException.Invalid("INSERT BY NAME SELECT omits a target column");
            }
        }
        else
        {
            if (outputNames.Count != names.Count)
                throw SqlStatementException.Invalid("INSERT SELECT must supply one value per target column");
            // SQL INSERT is positional even when SELECT aliases match different
            // target fields. The native Iceberg writer itself binds by name.
            writePlan = Rename(query.Plan, outputNames.Zip(names));
        }
        var write = WriteRequest("icebergWriteChecked", catalog, parts, new BoundQuery(writePlan, query.Sources), mode);
        Expect(write, head);
        write["branch"] = branch;
        await CommitAsync(catalog, write, parts);
    }

    private static string Text(JsonNode? node) => node?.ToJsonString() ?? "null";

    private static JsonNode? Literal(SqlCallValue value) => value.Kind switch
    {
        SqlCallValueKind.String => value.Text,
        SqlCallValueKind.Integer => value.Integer,
        SqlCallValueKind.Float => value.Float,
        SqlCallValueKind.Boolean => value.Boolean,
        _ => null,
    };

    /// <summary>An icebergRowMutation commit. DELETE and UPDATE send an inert plan that the host never opens.</summary>
    private async Task MutationAsync(SqlCatalog catalog, string[] parts, JsonObject head, BoundQuery? source, string mode,
        string? branch, JsonObject fields)
    {
        string ns = Namespace(parts);
        var settings = catalog.IsRemote || mode == "sqlMerge" ? catalog.MergeWriteSettings(ns) : catalog.WriteSettings(ns);
        var request = Request("icebergRowMutation", catalog, parts, settings);
        request["plan"] = source?.Plan.DeepClone() ?? new JsonObject { ["op"] = "oneRow" };
        request["sources"] = source?.Sources.DeepClone() ?? new JsonObject();
        request["options"] = session.Options.DeepClone();
        request["operationId"] = NextOperation();
        request["mode"] = mode;
        Expect(request, head);
        request["maxStageBytes"] = MaxStageBytes;
        if (branch is not null) request["branch"] = branch;
        foreach (var (key, value) in fields) request[key] = value?.DeepClone();
        await CommitAsync(catalog, request, parts);
    }

    private async Task RowMutationAsync(string[] table, string mode, string? targetAlias, string? predicate, string? assignments)
    {
        string? branch = session.WapBranch;
        var identifier = await ResolvePartsAsync(table);
        var (catalog, parts) = await ResolveCatalogAsync(identifier);
        string ns = Namespace(parts);
        if (catalog.IsRemote && mode != "delete") catalog.MergeWriteSettings(ns);
        else catalog.WriteSettings(ns);
        RejectView(identifier, mode.ToUpperInvariant());
        var head = await HeadAsync(catalog, parts);
        // The table view carries no properties, so the delete mode is never set here. Remote v3 tables
        // delete with deletion vectors; everything else rewrites through a row mutation.
        int formatVersion = head["format_version"]?.GetValue<int>() ?? 2;
        if (mode == "delete" && catalog.IsRemote && formatVersion >= 3)
        {
            var request = Request("icebergDelete", catalog, parts, catalog.WriteSettings(ns));
            request["options"] = session.Options.DeepClone();
            request["operationId"] = NextOperation();
            request["deleteKind"] = "predicate";
            request["expectedTableUuid"] = head["uuid"]!.DeepClone();
            request["expectedSnapshotId"] = head["snapshot_id"]?.DeepClone();
            request["predicate"] = predicate;
            if (targetAlias is not null) request["targetAlias"] = targetAlias;
            if (branch is not null) request["branch"] = branch;
            await CommitAsync(catalog, request, parts);
            return;
        }
        var fields = new JsonObject();
        if (mode == "update") fields["updateClause"] = assignments;
        else fields["predicate"] = predicate;
        if (targetAlias is not null) fields["targetAlias"] = targetAlias;
        await MutationAsync(catalog, parts, head, null, mode, branch, fields);
    }

    private async Task MergeAsync(MergeStatement merge, JsonObject statementRequest)
    {
        string? branch = session.WapBranch;
        var identifier = await ResolvePartsAsync(merge.Table);
        var (catalog, parts) = await ResolveCatalogAsync(identifier);
        catalog.MergeWriteSettings(Namespace(parts));
        RejectView(identifier, "MERGE");
        BoundQuery source;
        if (merge.SourceQuery is { } query)
        {
            source = await BindQueryAsync(query);
            if (merge.SourceColumnAliases is { } aliases)
            {
                var names = (await AnalyzeAsync(source.Plan, source.Sources)).FieldsList.Select(f => f.Name).ToList();
                if (names.Count != aliases.Count)
                    throw SqlStatementException.Invalid("MERGE USING subquery column alias count differs from subquery output");
                source = source with { Plan = Rename(source.Plan, names.Zip(aliases)) };
            }
        }
        else
        {
            string name = string.Join('.', merge.SourceTable!);
            var sources = (JsonObject)session.Sources.DeepClone();
            if (session.IsView(name)) source = new BoundQuery(session.ExpandView(name), sources);
            else
            {
                await ResolveCatalogAsync(merge.SourceTable!);
                // A native Iceberg source is pinned before publication, including a read of this target.
                source = new BoundQuery(await ReadTableAsync(merge.SourceTable!, sources), sources);
            }
        }
        var head = await HeadAsync(catalog, parts);
        if (statementRequest["expectedTableUuid"]?.GetValue<string>() is { } expected
            && Guid.Parse(head["uuid"]!.GetValue<string>()) != Guid.Parse(expected))
            throw new IcebergConflictException("The MERGE target no longer has the recorded table UUID");
        var fields = new JsonObject
        {
            ["mergeClause"] = merge.Clause, ["targetAlias"] = merge.TargetAlias, ["sourceAlias"] = merge.SourceAlias,
        };
        if (catalog.IsRemote) fields["mergeRebindTargetSnapshot"] = true;
        await MutationAsync(catalog, parts, head, source, "sqlMerge", branch, fields);
    }
}
