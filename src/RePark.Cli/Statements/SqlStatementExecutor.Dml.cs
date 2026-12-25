using System.Text.Json.Nodes;
using RePark.Iceberg;

namespace RePark.Cli;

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
        if (insert.StaticPartition is { } partition)
        {
            await StaticInsertAsync(insert, catalog, parts, branch, partition);
            return;
        }

        var head = await HeadAsync(catalog, parts);
        var target = (await InspectAsync(catalog, parts, "snapshot"))!.AsObject();
        var pin = target["pin"]!.AsObject();
        if (Text(head["uuid"]) != Text(pin["table_uuid"]) || Text(head["snapshot_id"]) != Text(pin["snapshot_id"])
            || Text(head["schema_id"]) != Text(pin["schema_id"]))
            throw new IcebergConflictException("Iceberg target changed while binding SQL INSERT");
        var fields = target["current_schema"]!["fields"]!.AsArray().Select(f => f!.AsObject()).ToList();
        var targetNames = fields.Select(f => f["name"]!.GetValue<string>()).ToList();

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
            // Like Spark 4, an omitted optional field takes its write default or
            // NULL, as with a column list. The native writer binds by exact name.
            var supplied = outputNames.ToHashSet(StringComparer.Ordinal);
            if (supplied.Count != outputNames.Count)
                throw SqlStatementException.Invalid("INSERT BY NAME SELECT contains duplicate output names");
            if (supplied.Any(n => !targetNames.Contains(n)))
                throw SqlStatementException.Invalid("INSERT BY NAME SELECT contains a column absent from the target");
            if (fields.Any(f => f["required"]?.GetValue<bool>() == true && !supplied.Contains(f["name"]!.GetValue<string>())))
                throw SqlStatementException.Invalid("INSERT BY NAME SELECT omits a required target column");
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
        Expect(write, head, branch);
        write["branch"] = branch;
        await CommitAsync(catalog, write, parts);
    }

    private async Task StaticInsertAsync(InsertStatement insert, SqlCatalog catalog, string[] parts, string? branch,
        IReadOnlyList<KeyValuePair<string, SqlStaticPartitionValue>> partition)
    {
        // Bind fields and the default spec from one metadata revision. A partition field may keep
        // its old name across a schema rename, so match the current column by source ID.
        var target = await DescribeAsync(catalog, parts);
        var fields = target["fields"]!.AsArray();
        var identities = target["partition_fields"]!.AsArray()
            .Where(field => field!["transform"]!.GetValue<string>() == "identity")
            .Select(field => field!["source_id"]?.GetValue<int>()).ToHashSet();
        var names = fields.Where(field => identities.Contains(field!["field_id"]!.GetValue<int>()))
            .Select(field => field!["name"]!.GetValue<string>()).ToHashSet(StringComparer.Ordinal);
        foreach (var (column, _) in partition)
            if (!names.Contains(column))
                throw SqlStatementException.Invalid(
                    $"INSERT PARTITION requires an identity partition column, found {SqlStatementLexer.Repr(column)}");

        var source = await BindQueryAsync(insert.Query);
        var outputs = (await AnalyzeAsync(source.Plan, source.Sources)).FieldsList;
        if (outputs.Count != fields.Count - partition.Count)
            throw SqlStatementException.Invalid("INSERT PARTITION must supply exactly the non-static target columns");

        var assignments = partition.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        var columns = new JsonArray();
        int next = 0;
        foreach (var field in fields)
        {
            string name = field!["name"]!.GetValue<string>();
            var expression = assignments.TryGetValue(name, out var value)
                ? new JsonObject { ["lit"] = Literal(value.Value) }
                : new JsonObject { ["col"] = outputs[next++].Name };
            columns.Add(new JsonObject { ["name"] = name, ["expr"] = expression });
        }
        var plan = new JsonObject { ["op"] = "project", ["input"] = source.Plan, ["columns"] = columns };
        var bound = new BoundQuery(plan, source.Sources);
        if (insert.Mode == SqlInsertMode.Append)
        {
            var request = WriteRequest("icebergWriteChecked", catalog, parts, bound, "append");
            Expect(request, target, branch);
            request["branch"] = branch;
            await CommitAsync(catalog, request, parts);
            return;
        }
        string predicate = string.Join(" AND ", partition.Select(p => $"`{p.Key.Replace("`", "``")}` = {p.Value.SqlLiteral}"));
        await MutationAsync(catalog, parts, target, bound, "overwriteWhere", branch,
            new JsonObject { ["predicate"] = predicate });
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
        Expect(request, head, branch);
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
            request["expectedSnapshotId"] = BranchSnapshot(head, branch);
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
