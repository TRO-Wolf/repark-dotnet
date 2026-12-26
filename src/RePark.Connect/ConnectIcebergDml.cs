using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Google.Protobuf;
using Grpc.Core;
using RePark.Iceberg;
using Spark.Connect;
using SparkRelation = Spark.Connect.Relation;

namespace RePark.Connect;

internal static class ConnectIcebergDml
{
    private const long DefaultMaxStageBytes = 1L << 30;

    internal static bool IsStatement(string sql)
    {
        try
        {
            return SqlStatementParser.LeadingKeyword(sql) is
                "INSERT" or "DELETE" or "UPDATE" or "MERGE" or
                "CREATE" or "DROP" or "ALTER" or "SHOW" or "DESCRIBE" or "DESC";
        }
        catch (SqlStatementException)
        {
            return false;
        }
    }

    private static SqlStatement Parse(string sql)
    {
        try
        {
            return SqlStatementParser.Parse(sql);
        }
        catch (SqlStatementException error)
        {
            throw error.Kind == SqlStatementError.Unsupported
                ? new RpcException(new Status(StatusCode.Unimplemented, error.Message))
                : Invalid(error.Message);
        }
    }

    internal delegate (Relation Relation, IReadOnlyList<IcebergScanPin> Pins) BindDmlQuery(
        string sql,
        Func<JsonObject, Apache.Arrow.Schema, JsonObject>? rewrite = null);

    internal static async Task<SparkRelation?> ExecuteAsync(
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        switch (Parse(sql))
        {
            case InsertStatement insert:
                await ExecuteInsertAsync(insert, localIceberg, remoteIceberg, writableIceberg, options, bindQuery, token);
                return null;
            case DeleteStatement delete:
                await ExecuteDeleteAsync(delete, localIceberg, remoteIceberg, writableIceberg, options, token);
                return null;
            case UpdateStatement update:
                await ExecuteUpdateAsync(update, localIceberg, remoteIceberg, writableIceberg, options, token);
                return null;
            case MergeStatement merge:
                await ExecuteMergeAsync(merge, localIceberg, remoteIceberg, writableIceberg, options, bindQuery, token);
                return null;
            case CreateNamespaceStatement createNs:
                await ExecuteCreateNamespaceAsync(createNs, localIceberg, writableIceberg, token);
                return null;
            case DropNamespaceStatement dropNs:
                await ExecuteDropNamespaceAsync(dropNs, localIceberg, writableIceberg, token);
                return null;
            case CreateTableStatement createTbl:
                await ExecuteCreateTableAsync(createTbl, localIceberg, writableIceberg, token);
                return null;
            case DropTableStatement dropTbl:
                await ExecuteDropTableAsync(dropTbl, localIceberg, writableIceberg, token);
                return null;
            case ShowNamespacesStatement showNs:
                return await ExecuteShowNamespacesAsync(showNs, localIceberg, token);
            case ShowTablesStatement showTbls:
                return await ExecuteShowTablesAsync(showTbls, localIceberg, token);
            case DescribeTableStatement descTbl:
                return await ExecuteDescribeTableAsync(descTbl, localIceberg, remoteIceberg, options, token);
            default:
                throw ConnectPlan.Unsupported("SQL statement kind via Connect");
        }
    }

    private sealed record TargetCatalog(string Alias, string[] Identifier, string? LocalRoot, JsonElement? RemoteConfig);

    private static TargetCatalog ResolveWritableTarget(
        string[] parts,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg)
    {
        if (parts.Length < 3)
            throw Invalid("Iceberg SQL DML target must be a multipart catalog.namespace.table identifier.");
        string alias = parts[0];
        if (!writableIceberg.Contains(alias))
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Catalog is read-only on this Connect server."));
        if (localIceberg.TryGetValue(alias, out var root))
            return new(alias, parts[1..], root, null);
        if (remoteIceberg.TryGetValue(alias, out var remote))
            return new(alias, parts[1..], null, remote);
        throw new RpcException(new Status(StatusCode.NotFound, "Unknown Iceberg catalog."));
    }

    private static async Task ExecuteInsertAsync(
        InsertStatement insert,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        bool overwrite = insert.Mode == SqlInsertMode.Overwrite;
        var target = ResolveWritableTarget(insert.Table, localIceberg, remoteIceberg, writableIceberg);
        string ns = string.Join(".", target.Identifier[..^1]);

        IcebergTable table;
        IcebergLocalCatalog? localCatalog = null;
        if (target.LocalRoot is not null)
        {
            localCatalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
            table = await localCatalog.LoadTableAsync(target.Identifier, token);
        }
        else
        {
            var settings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
            using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
            table = await ctx.LoadTableAsync(target.Identifier, token);
        }

        var targetSchema = table.Metadata.CurrentSchema;
        var targetNames = targetSchema.Fields.Select(f => f.Name).ToList();

        if (insert.StaticPartition is { } partition)
        {
            if (localCatalog is null) throw ConnectPlan.Unsupported("remote static partition INSERT via Connect");
            await ExecuteStaticInsertAsync(insert, localCatalog, target.Identifier, table, partition, options, bindQuery, token);
            return;
        }

        List<string> names = insert.Columns?.ToList() ?? targetNames;
        if (insert.Columns is { } listed)
        {
            if (listed.Any(c => !targetNames.Contains(c)))
                throw Invalid("INSERT column list contains a column absent from the target");
            if (targetSchema.Fields.Any(f => f.Required && !listed.Contains(f.Name)))
                throw Invalid("INSERT column list omits a required target column");
        }

        var (relation, _) = bindQuery(insert.Query, (plan, sourceSchema) =>
        {
            var outputNames = sourceSchema.FieldsList.Select(f => f.Name).ToList();
            if (insert.ByName)
            {
                var supplied = outputNames.ToHashSet(StringComparer.Ordinal);
                if (supplied.Count != outputNames.Count)
                    throw Invalid("INSERT BY NAME SELECT contains duplicate output names");
                if (supplied.Any(n => !targetNames.Contains(n)))
                    throw Invalid("INSERT BY NAME SELECT contains a column absent from the target");
                if (targetSchema.Fields.Any(f => f.Required && !supplied.Contains(f.Name)))
                    throw Invalid("INSERT BY NAME SELECT omits a required target column");
                return plan;
            }
            if (outputNames.Count != names.Count)
                throw Invalid("INSERT SELECT must supply one value per target column");
            return RenamePlan(plan, outputNames.Zip(names));
        });

        long? expectedSnap = insert.Branch is { } branchName
            ? (table.Metadata.References.TryGetValue(branchName, out var branchRef) ? branchRef.SnapshotId : null)
            : table.Metadata.CurrentSnapshotId;

        var write = new IcebergWriteRequest(
            target.Identifier,
            overwrite ? IcebergWriteMode.Overwrite : IcebergWriteMode.Append,
            Guid.NewGuid(),
            IcebergDataWriter.SchemaJson(relation.Schema, 3),
            table.Metadata.TableUuid,
            expectedSnap,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId)
        {
            Branch = insert.Branch
        };
        var baseWriteOptions = new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes };
        IcebergStagedData Stage(IcebergSchema schema, IcebergPartitionSpec spec, string dir, CancellationToken ct)
        {
            var staged = IcebergDataWriter.WriteForTableWithDigest(relation, table.Metadata, dir, options, ct, baseWriteOptions);
            return new(staged.Files, staged.InputSha256);
        }
        string Digest(IcebergSchema schema, IcebergPartitionSpec spec, CancellationToken ct) =>
            IcebergDataWriter.ComputeInputDigestForTable(relation, table.Metadata, options, ct, baseWriteOptions);

        if (localCatalog is not null)
        {
            await localCatalog.WriteAsync(write, Stage, token, Digest);
            return;
        }
        var remoteSettings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
        if (remoteSettings.GlueCatalogId is not null && !remoteSettings.GlueUseRest)
        {
            using var glue = await IcebergGlueWriter.OpenFromContextAsync(remoteSettings, target.Identifier, [ns], readOnly: false, token);
            await glue.WriteAsync(write, Stage, token, Digest);
        }
        else
        {
            using var rest = await IcebergRestWriter.OpenAsync(remoteSettings, target.Identifier, [ns], token);
            await rest.WriteAsync(write, Stage, token, Digest);
        }
    }

    private static async Task ExecuteStaticInsertAsync(
        InsertStatement insert,
        IcebergLocalCatalog catalog,
        string[] identifier,
        IcebergTable table,
        IReadOnlyList<KeyValuePair<string, SqlStaticPartitionValue>> partition,
        EngineOptions options,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        var targetSchema = table.Metadata.CurrentSchema;
        var defaultSpec = table.Metadata.PartitionSpecs.First(s => s.SpecId == table.Metadata.DefaultSpecId);
        var identitySourceIds = defaultSpec.Fields
            .Where(field => string.Equals(field.Transform, "identity", StringComparison.Ordinal))
            .Select(field => field.SourceId)
            .ToHashSet();
        var identityNames = targetSchema.Fields
            .Where(field => identitySourceIds.Contains(field.Id))
            .Select(field => field.Name)
            .ToHashSet(StringComparer.Ordinal);
        foreach (var (column, _) in partition)
            if (!identityNames.Contains(column))
                throw Invalid($"INSERT PARTITION requires an identity partition column, found '{column}'");

        var assignments = partition.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        var (relation, _) = bindQuery(insert.Query, (plan, sourceSchema) =>
        {
            var outputs = sourceSchema.FieldsList;
            if (outputs.Count != targetSchema.Fields.Count - partition.Count)
                throw Invalid("INSERT PARTITION must supply exactly the non-static target columns");
            var columns = new JsonArray();
            int next = 0;
            foreach (var field in targetSchema.Fields)
            {
                var expr = assignments.TryGetValue(field.Name, out var value)
                    ? new JsonObject { ["lit"] = Literal(value.Value) }
                    : new JsonObject { ["col"] = outputs[next++].Name };
                columns.Add(new JsonObject { ["name"] = field.Name, ["expr"] = expr });
            }
            return new JsonObject { ["op"] = "project", ["input"] = plan, ["columns"] = columns };
        });

        long? expectedSnap = insert.Branch is { } branchName
            ? (table.Metadata.References.TryGetValue(branchName, out var branchRef) ? branchRef.SnapshotId : null)
            : table.Metadata.CurrentSnapshotId;

        if (insert.Mode == SqlInsertMode.Append)
        {
            var write = new IcebergWriteRequest(
                identifier,
                IcebergWriteMode.Append,
                Guid.NewGuid(),
                IcebergDataWriter.SchemaJson(relation.Schema, 3),
                table.Metadata.TableUuid,
                expectedSnap,
                RequireExpectedSnapshot: true,
                ExpectedSchemaId: table.Metadata.CurrentSchemaId,
                ExpectedSpecId: table.Metadata.DefaultSpecId)
            {
                Branch = insert.Branch
            };
            var baseWriteOptions = new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes };
            IcebergStagedData Stage(IcebergSchema schema, IcebergPartitionSpec spec, string dir, CancellationToken ct)
            {
                var staged = IcebergDataWriter.WriteForTableWithDigest(relation, table.Metadata, dir, options, ct, baseWriteOptions);
                return new(staged.Files, staged.InputSha256);
            }
            string Digest(IcebergSchema schema, IcebergPartitionSpec spec, CancellationToken ct) =>
                IcebergDataWriter.ComputeInputDigestForTable(relation, table.Metadata, options, ct, baseWriteOptions);
            await catalog.WriteAsync(write, Stage, token, Digest);
            return;
        }

        string predicate = string.Join(" AND ", partition.Select(p => $"`{p.Key.Replace("`", "``")}` = {p.Value.SqlLiteral}"));
        JsonObject parsedPredicate = SqlPlanner.ParsePredicate(predicate, null);
        var overwriteWrite = new IcebergWriteRequest(
            identifier,
            IcebergWriteMode.Overwrite,
            Guid.NewGuid(),
            "overwriteWhere",
            table.Metadata.TableUuid,
            expectedSnap,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId)
        {
            Branch = insert.Branch
        };
        await IcebergRowMutation.ApplyAsync(catalog, overwriteWrite, incoming: relation,
            JsonSerializer.SerializeToElement(parsedPredicate), options, DefaultMaxStageBytes, token);
    }

    private static JsonObject RenamePlan(JsonObject input, IEnumerable<(string Source, string Target)> pairs)
    {
        var columns = new JsonArray();
        foreach (var (source, target) in pairs)
            columns.Add(new JsonObject { ["name"] = target, ["expr"] = new JsonObject { ["col"] = source } });
        return new JsonObject { ["op"] = "project", ["input"] = input, ["columns"] = columns };
    }

    private static JsonNode? Literal(SqlCallValue value) => value.Kind switch
    {
        SqlCallValueKind.String => value.Text,
        SqlCallValueKind.Integer => value.Integer,
        SqlCallValueKind.Float => value.Float,
        SqlCallValueKind.Boolean => value.Boolean,
        _ => null,
    };

    private static async Task ExecuteDeleteAsync(
        DeleteStatement delete,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(delete.Table, localIceberg, remoteIceberg, writableIceberg);
        JsonObject predicate = SqlPlanner.ParsePredicate(delete.Predicate, delete.TargetAlias);
        string ns = string.Join(".", target.Identifier[..^1]);
        var predEl = JsonSerializer.SerializeToElement(predicate);
        if (target.LocalRoot is not null)
        {
            var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
            var table = await catalog.LoadTableAsync(target.Identifier, token);
            var write = BuildMutationRequest(target.Identifier, "delete", table);
            await IcebergRowMutation.ApplyAsync(catalog, write, incoming: null, predEl, options, DefaultMaxStageBytes, token);
            return;
        }
        var settings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
        using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
        var remoteTable = await ctx.LoadTableAsync(target.Identifier, token);
        var remoteWrite = BuildMutationRequest(target.Identifier, "delete", remoteTable);
        if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
        {
            using var glue = await IcebergGlueWriter.OpenFromContextAsync(settings, target.Identifier, [ns], readOnly: false, token);
            await IcebergRowMutation.ApplyAsync(glue, remoteWrite, incoming: null, predEl, options, DefaultMaxStageBytes, token);
        }
        else
        {
            using var rest = await IcebergRestWriter.OpenAsync(settings, target.Identifier, [ns], token);
            await IcebergRowMutation.ApplyAsync(rest, remoteWrite, incoming: null, predEl, options, DefaultMaxStageBytes, token);
        }
    }

    private static async Task ExecuteUpdateAsync(
        UpdateStatement update,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(update.Table, localIceberg, remoteIceberg, writableIceberg);
        var parsed = SqlPlanner.ParseUpdateClause(update.Assignments, update.TargetAlias);
        string ns = string.Join(".", target.Identifier[..^1]);
        var predEl = JsonSerializer.SerializeToElement(parsed.Predicate);
        var assignEl = JsonSerializer.SerializeToElement(parsed.Assignments);
        if (target.LocalRoot is not null)
        {
            var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
            var table = await catalog.LoadTableAsync(target.Identifier, token);
            var write = BuildMutationRequest(target.Identifier, "update", table);
            await IcebergRowMutation.UpdateAsync(catalog, write, predEl, assignEl, options, DefaultMaxStageBytes, token);
            return;
        }
        var settings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
        using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
        var remoteTable = await ctx.LoadTableAsync(target.Identifier, token);
        var remoteWrite = BuildMutationRequest(target.Identifier, "update", remoteTable);
        if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
        {
            using var glue = await IcebergGlueWriter.OpenFromContextAsync(settings, target.Identifier, [ns], readOnly: false, token);
            await IcebergRowMutation.UpdateAsync(glue, remoteWrite, predEl, assignEl, options, DefaultMaxStageBytes, token);
        }
        else
        {
            using var rest = await IcebergRestWriter.OpenAsync(settings, target.Identifier, [ns], token);
            await IcebergRowMutation.UpdateAsync(rest, remoteWrite, predEl, assignEl, options, DefaultMaxStageBytes, token);
        }
    }

    private static async Task ExecuteMergeAsync(
        MergeStatement merge,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(merge.Table, localIceberg, remoteIceberg, writableIceberg);
        if (merge.SourceColumnAliases is not null) throw ConnectPlan.Unsupported("MERGE source column aliases");
        string sourceQuery = merge.SourceQuery
            ?? "SELECT * FROM " + string.Join('.', merge.SourceTable!.Select(part => "`" + part.Replace("`", "``") + "`"));
        var (sourceRel, sourcePins) = bindQuery(sourceQuery);
        var mergeSpec = SqlPlanner.ParseMergeClause(merge.Clause, merge.TargetAlias, merge.SourceAlias);
        var specEl = JsonSerializer.SerializeToElement(mergeSpec);
        string ns = string.Join(".", target.Identifier[..^1]);
        if (target.LocalRoot is not null)
        {
            var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
            var table = await catalog.LoadTableAsync(target.Identifier, token);
            var write = BuildMutationRequest(target.Identifier, "sqlMerge", table);
            await IcebergRowMutation.SqlMergeAsync(catalog, write, sourceRel, specEl, options, DefaultMaxStageBytes, sourcePins, token);
            return;
        }
        var settings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
        using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
        var remoteTable = await ctx.LoadTableAsync(target.Identifier, token);
        var remoteWrite = BuildMutationRequest(target.Identifier, "sqlMerge", remoteTable);
        if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
        {
            using var glue = await IcebergGlueWriter.OpenFromContextAsync(settings, target.Identifier, [ns], readOnly: false, token);
            await IcebergRowMutation.SqlMergeAsync(glue, remoteWrite, sourceRel, specEl, options, DefaultMaxStageBytes, sourcePins, token);
        }
        else
        {
            using var rest = await IcebergRestWriter.OpenAsync(settings, target.Identifier, [ns], token);
            await IcebergRowMutation.SqlMergeAsync(rest, remoteWrite, sourceRel, specEl, options, DefaultMaxStageBytes, sourcePins, token);
        }
    }

    private static IcebergWriteRequest BuildMutationRequest(string[] identifier, string schemaTag, IcebergTable table) => new(
        identifier,
        IcebergWriteMode.Overwrite,
        Guid.NewGuid(),
        schemaTag,
        table.Metadata.TableUuid,
        table.Metadata.CurrentSnapshotId,
        RequireExpectedSnapshot: true,
        ExpectedSchemaId: table.Metadata.CurrentSchemaId,
        ExpectedSpecId: table.Metadata.DefaultSpecId);

    private static Task ExecuteCreateNamespaceAsync(
        CreateNamespaceStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (stmt.Namespace.Length < 2) throw Invalid("CREATE NAMESPACE requires catalog.namespace.");
        if (stmt.Properties is { Count: > 0 })
            throw ConnectPlan.Unsupported("CREATE NAMESPACE WITH PROPERTIES via Connect");
        string alias = stmt.Namespace[0];
        if (!writableIceberg.Contains(alias))
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Catalog is read-only on this Connect server."));
        if (!localIceberg.TryGetValue(alias, out var root))
            throw ConnectPlan.Unsupported("CREATE NAMESPACE on non-local catalog via Connect");
        string ns = string.Join('.', stmt.Namespace[1..]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        catalog.CreateNamespace(ns, stmt.IfNotExists);
        return Task.CompletedTask;
    }

    private static Task ExecuteDropNamespaceAsync(
        DropNamespaceStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (stmt.Namespace.Length < 2) throw Invalid("DROP NAMESPACE requires catalog.namespace.");
        string alias = stmt.Namespace[0];
        if (!writableIceberg.Contains(alias))
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Catalog is read-only on this Connect server."));
        if (!localIceberg.TryGetValue(alias, out var root))
            throw ConnectPlan.Unsupported("DROP NAMESPACE on non-local catalog via Connect");
        string[] nsParts = stmt.Namespace[1..];
        string ns = string.Join('.', nsParts);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        if (stmt.IfExists && !catalog.ListNamespaces().Any(existing => existing.SequenceEqual(nsParts, StringComparer.Ordinal)))
            return Task.CompletedTask;
        catalog.DropNamespace(ns);
        return Task.CompletedTask;
    }

    private static async Task ExecuteCreateTableAsync(
        CreateTableStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        if (stmt.Table.Length < 3) throw Invalid("CREATE TABLE requires catalog.namespace.table.");
        if (stmt.OrReplace)
            throw ConnectPlan.Unsupported("CREATE OR REPLACE TABLE via Connect");
        if (stmt.Location is not null)
            throw ConnectPlan.Unsupported("CREATE TABLE LOCATION via Connect");
        if (stmt.WriteOrder is { Count: > 0 })
            throw ConnectPlan.Unsupported("CREATE TABLE WRITE ORDERED BY via Connect");
        if (stmt.Columns is null)
            throw ConnectPlan.Unsupported("CTAS without explicit column list via Connect");
        string alias = stmt.Table[0];
        if (!writableIceberg.Contains(alias))
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Catalog is read-only on this Connect server."));
        if (!localIceberg.TryGetValue(alias, out var root))
            throw ConnectPlan.Unsupported("CREATE TABLE on non-local catalog via Connect");
        string[] id = stmt.Table[1..];
        string ns = string.Join('.', id[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        if (stmt.IfNotExists && catalog.TableExists(id))
            return;
        int formatVersion = stmt.FormatVersion
            ?? (stmt.Properties is not null && stmt.Properties.TryGetValue("format-version", out var fv) && int.TryParse(fv, out var parsed) ? parsed : 2);
        IReadOnlyList<IcebergPartitionChange>? initialPartition = stmt.Partition is { Count: > 0 }
            ? stmt.Partition.Select(p => new IcebergPartitionChange("add", p.Name, p.SourceColumn, p.Transform)).ToArray()
            : null;
        await IcebergDataWriter.CreateEmptyAsync(
            catalog,
            id,
            stmt.Columns,
            Guid.NewGuid(),
            token,
            formatVersion: formatVersion,
            initialPartition: initialPartition,
            tableProperties: stmt.Properties);
    }

    private static Task ExecuteDropTableAsync(
        DropTableStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (stmt.Table.Length < 3) throw Invalid("DROP TABLE requires catalog.namespace.table.");
        string alias = stmt.Table[0];
        if (!writableIceberg.Contains(alias))
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Catalog is read-only on this Connect server."));
        if (!localIceberg.TryGetValue(alias, out var root))
            throw ConnectPlan.Unsupported("DROP TABLE on non-local catalog via Connect");
        string[] id = stmt.Table[1..];
        string ns = string.Join('.', id[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        if (stmt.IfExists && !catalog.TableExists(id))
            return Task.CompletedTask;
        catalog.DropTable(id, stmt.Purge);
        return Task.CompletedTask;
    }

    private static Task<SparkRelation> ExecuteShowNamespacesAsync(
        ShowNamespacesStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        string alias = stmt.Parts.Length >= 1
            ? stmt.Parts[0]
            : (localIceberg.Count == 1 ? localIceberg.Keys.Single() : throw Invalid("SHOW NAMESPACES requires IN <catalog>."));
        if (!localIceberg.TryGetValue(alias, out var root))
            throw new RpcException(new Status(StatusCode.NotFound, $"Unknown Iceberg catalog '{alias}'."));
        var catalog = new IcebergLocalCatalog(root);
        var namespaces = catalog.ListNamespaces();
        var schema = new Apache.Arrow.Schema([new Field("namespace", StringType.Default, false)], null);
        var b = new StringArray.Builder();
        foreach (var ns in namespaces) b.Append(string.Join('.', ns));
        return Task.FromResult(ToLocalRelation(schema, [b.Build()], namespaces.Count));
    }

    private static Task<SparkRelation> ExecuteShowTablesAsync(
        ShowTablesStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (stmt.Parts.Length < 2)
            throw Invalid("SHOW TABLES requires IN <catalog>.<namespace>.");
        string alias = stmt.Parts[0];
        if (!localIceberg.TryGetValue(alias, out var root))
            throw new RpcException(new Status(StatusCode.NotFound, $"Unknown Iceberg catalog '{alias}'."));
        var catalog = new IcebergLocalCatalog(root);
        string ns = string.Join('.', stmt.Parts[1..]);
        var tables = catalog.ListTables(ns);
        var schema = new Apache.Arrow.Schema([
            new Field("namespace", StringType.Default, false),
            new Field("tableName", StringType.Default, false),
            new Field("isTemporary", BooleanType.Default, false)
        ], null);
        var nsB = new StringArray.Builder();
        var tnB = new StringArray.Builder();
        var tmpB = new BooleanArray.Builder();
        foreach (var tbl in tables)
        {
            nsB.Append(ns);
            tnB.Append(tbl);
            tmpB.Append(false);
        }
        return Task.FromResult(ToLocalRelation(schema, [nsB.Build(), tnB.Build(), tmpB.Build()], tables.Count));
    }

    private static async Task<SparkRelation> ExecuteDescribeTableAsync(
        DescribeTableStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        EngineOptions options,
        CancellationToken token)
    {
        if (stmt.Table.Length < 3) throw Invalid("DESCRIBE requires catalog.namespace.table.");
        if (stmt.Extended)
            throw ConnectPlan.Unsupported("DESCRIBE EXTENDED via Connect");
        string alias = stmt.Table[0];
        string[] id = stmt.Table[1..];
        IcebergTable table;
        if (localIceberg.TryGetValue(alias, out var root))
            table = await new IcebergLocalCatalog(root).LoadTableAsync(id, token);
        else if (remoteIceberg.TryGetValue(alias, out var remote))
        {
            var settings = IcebergRemoteReadFactory.Parse(remote);
            using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
            table = await ctx.LoadTableAsync(id, token);
        }
        else throw new RpcException(new Status(StatusCode.NotFound, $"Unknown Iceberg catalog '{alias}'."));

        var schema = new Apache.Arrow.Schema([
            new Field("col_name", StringType.Default, false),
            new Field("data_type", StringType.Default, false),
            new Field("comment", StringType.Default, true)
        ], null);
        var nameB = new StringArray.Builder();
        var typeB = new StringArray.Builder();
        var commentB = new StringArray.Builder();
        foreach (var f in table.Metadata.CurrentSchema.Fields)
        {
            nameB.Append(f.Name);
            typeB.Append(FormatIcebergType(f.Type));
            if (f.Doc is null) commentB.AppendNull(); else commentB.Append(f.Doc);
        }
        return ToLocalRelation(schema, [nameB.Build(), typeB.Build(), commentB.Build()], table.Metadata.CurrentSchema.Fields.Count);
    }

    private static string FormatIcebergType(IcebergType type) => type switch
    {
        IcebergStructType s => "struct<" + string.Join(",", s.Fields.Select(f => $"{f.Name}:{FormatIcebergType(f.Type)}")) + ">",
        IcebergListType l => $"array<{FormatIcebergType(l.ElementType)}>",
        IcebergMapType m => $"map<{FormatIcebergType(m.KeyType)},{FormatIcebergType(m.ValueType)}>",
        _ => type.Name
    };

    private static SparkRelation ToLocalRelation(Apache.Arrow.Schema schema, IArrowArray[] columns, int length)
    {
        using var ms = new MemoryStream();
        using (var writer = new ArrowStreamWriter(ms, schema, leaveOpen: true))
        {
            writer.WriteStart();
            using var batch = new RecordBatch(schema, columns, length);
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        return new SparkRelation
        {
            LocalRelation = new LocalRelation { Data = ByteString.CopyFrom(ms.ToArray()) }
        };
    }

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));
}
