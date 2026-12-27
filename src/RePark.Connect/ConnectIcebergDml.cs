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
                "CREATE" or "DROP" or "ALTER" or "TRUNCATE" or "SHOW" or "DESCRIBE" or "DESC";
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
        Guid operationId,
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
                await ExecuteInsertAsync(insert, operationId, localIceberg, remoteIceberg, writableIceberg, options, bindQuery, token);
                return null;
            case DeleteStatement delete:
                await ExecuteDeleteAsync(delete, operationId, localIceberg, remoteIceberg, writableIceberg, options, token);
                return null;
            case UpdateStatement update:
                await ExecuteUpdateAsync(update, operationId, localIceberg, remoteIceberg, writableIceberg, options, token);
                return null;
            case MergeStatement merge:
                await ExecuteMergeAsync(merge, operationId, localIceberg, remoteIceberg, writableIceberg, options, bindQuery, token);
                return null;
            case CreateNamespaceStatement createNs:
                await ExecuteCreateNamespaceAsync(createNs, localIceberg, writableIceberg, token);
                return null;
            case DropNamespaceStatement dropNs:
                await ExecuteDropNamespaceAsync(dropNs, localIceberg, writableIceberg, token);
                return null;
            case CreateTableStatement createTbl:
                await ExecuteCreateTableAsync(createTbl, operationId, localIceberg, writableIceberg, options, bindQuery, token);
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
            case ShowTablePropertiesStatement showProps:
                return await ExecuteShowTablePropertiesAsync(showProps, localIceberg, remoteIceberg, options, token);
            case AlterSchemaStatement alterSchema:
                await ExecuteAlterSchemaAsync(alterSchema, operationId, localIceberg, remoteIceberg, writableIceberg, token);
                return null;
            case AlterPartitionStatement alterPart:
                await ExecuteAlterPartitionAsync(alterPart, operationId, localIceberg, remoteIceberg, writableIceberg, token);
                return null;
            case AlterSetPropertiesStatement setProps:
                await ExecuteAlterPropertiesAsync(setProps.Table, setProps.Properties, null, operationId, localIceberg, remoteIceberg, writableIceberg, token);
                return null;
            case AlterUnsetPropertiesStatement unsetProps:
                await ExecuteAlterPropertiesAsync(unsetProps.Table, null, unsetProps.Keys, operationId, localIceberg, remoteIceberg, writableIceberg, token);
                return null;
            case AlterRenameTableStatement renameTbl:
                ExecuteAlterRenameTable(renameTbl, localIceberg, remoteIceberg, writableIceberg, token);
                return null;
            case TruncateTableStatement truncateTbl:
                await ExecuteTruncateTableAsync(truncateTbl, operationId, localIceberg, remoteIceberg, writableIceberg, options, token);
                return null;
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
        Guid operationId,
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
            await ExecuteStaticInsertAsync(insert, operationId, localCatalog, target.Identifier, table, partition, options, bindQuery, token);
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
            operationId,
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
        Guid operationId,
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
                operationId,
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
            operationId,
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
        Guid operationId,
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
            var write = BuildMutationRequest(target.Identifier, "delete", table, operationId);
            await IcebergRowMutation.ApplyAsync(catalog, write, incoming: null, predEl, options, DefaultMaxStageBytes, token);
            return;
        }
        var settings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
        using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
        var remoteTable = await ctx.LoadTableAsync(target.Identifier, token);
        var remoteWrite = BuildMutationRequest(target.Identifier, "delete", remoteTable, operationId);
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
        Guid operationId,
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
            var write = BuildMutationRequest(target.Identifier, "update", table, operationId);
            await IcebergRowMutation.UpdateAsync(catalog, write, predEl, assignEl, options, DefaultMaxStageBytes, token);
            return;
        }
        var settings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
        using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
        var remoteTable = await ctx.LoadTableAsync(target.Identifier, token);
        var remoteWrite = BuildMutationRequest(target.Identifier, "update", remoteTable, operationId);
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
        Guid operationId,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(merge.Table, localIceberg, remoteIceberg, writableIceberg);
        string sourceQuery = merge.SourceQuery
            ?? "SELECT * FROM " + string.Join('.', merge.SourceTable!.Select(part => "`" + part.Replace("`", "``") + "`"));
        Func<JsonObject, Apache.Arrow.Schema, JsonObject>? sourceRewrite = merge.SourceColumnAliases is { } aliases
            ? (plan, sourceSchema) =>
            {
                if (sourceSchema.FieldsList.Count != aliases.Count)
                    throw Invalid($"MERGE source column alias count ({aliases.Count}) does not match source column count ({sourceSchema.FieldsList.Count}).");
                return RenamePlan(plan, sourceSchema.FieldsList.Select((f, i) => (f.Name, aliases[i])));
            }
            : null;
        var (sourceRel, sourcePins) = bindQuery(sourceQuery, sourceRewrite);
        var mergeSpec = SqlPlanner.ParseMergeClause(merge.Clause, merge.TargetAlias, merge.SourceAlias);
        var specEl = JsonSerializer.SerializeToElement(mergeSpec);
        string ns = string.Join(".", target.Identifier[..^1]);
        if (target.LocalRoot is not null)
        {
            var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
            var table = await catalog.LoadTableAsync(target.Identifier, token);
            var write = BuildMutationRequest(target.Identifier, "sqlMerge", table, operationId);
            await IcebergRowMutation.SqlMergeAsync(catalog, write, sourceRel, specEl, options, DefaultMaxStageBytes, sourcePins, token);
            return;
        }
        var settings = IcebergRemoteReadFactory.Parse(target.RemoteConfig!.Value);
        using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
        var remoteTable = await ctx.LoadTableAsync(target.Identifier, token);
        var remoteWrite = BuildMutationRequest(target.Identifier, "sqlMerge", remoteTable, operationId);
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

    private static IcebergWriteRequest BuildMutationRequest(string[] identifier, string schemaTag, IcebergTable table, Guid operationId) => new(
        identifier,
        IcebergWriteMode.Overwrite,
        operationId,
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

    private static int ParseFormatVersion(string raw)
    {
        if (!int.TryParse(raw, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int parsed) ||
            parsed is not (2 or 3))
            throw Invalid($"Iceberg format-version must be 2 or 3 (got '{raw}').");
        return parsed;
    }

    private static async Task ExecuteCreateTableAsync(
        CreateTableStatement stmt,
        Guid operationId,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        if (stmt.Table.Length < 3) throw Invalid("CREATE TABLE requires catalog.namespace.table.");
        if (stmt.Location is not null)
            throw ConnectPlan.Unsupported("CREATE TABLE LOCATION via Connect");
        if (stmt.WriteOrder is { Count: > 0 })
            throw ConnectPlan.Unsupported("CREATE TABLE WRITE ORDERED BY via Connect");
        if (stmt.Columns is null && stmt.Query is null)
            throw ConnectPlan.Unsupported("CREATE TABLE requires explicit columns or AS SELECT via Connect");
        string alias = stmt.Table[0];
        if (!writableIceberg.Contains(alias))
            throw new RpcException(new Status(StatusCode.PermissionDenied, "Catalog is read-only on this Connect server."));
        if (!localIceberg.TryGetValue(alias, out var root))
            throw ConnectPlan.Unsupported("CREATE TABLE on non-local catalog via Connect");
        string[] id = stmt.Table[1..];
        string ns = string.Join('.', id[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        bool exists = catalog.TableExists(id);
        if (stmt.IfNotExists && exists)
            return;
        Dictionary<string, string>? cleanProps = stmt.Properties is { Count: > 0 }
            ? new Dictionary<string, string>(stmt.Properties, StringComparer.Ordinal)
            : null;
        int? requestedFmt = stmt.FormatVersion;
        if (cleanProps is not null && cleanProps.TryGetValue("format-version", out var fv))
        {
            int parsed = ParseFormatVersion(fv);
            if (requestedFmt.HasValue && requestedFmt.Value != parsed)
                throw Invalid("Conflicting format-version specifications.");
            requestedFmt = parsed;
            cleanProps.Remove("format-version");
            if (cleanProps.Count == 0) cleanProps = null;
        }
        int formatVersion = requestedFmt ?? 2;
        IReadOnlyList<IcebergPartitionChange>? initialPartition = stmt.Partition is { Count: > 0 }
            ? stmt.Partition.Select(p => new IcebergPartitionChange("add", p.Name, p.SourceColumn, p.Transform)).ToArray()
            : null;
        Relation? ctasRelation = null;
        Apache.Arrow.Schema? tableSchema = stmt.Columns;
        if (stmt.Query is { } ctasQuery)
        {
            (ctasRelation, _) = bindQuery(ctasQuery);
            tableSchema ??= ctasRelation.Schema;
        }
        var baseLimits = new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes };
        if (stmt.OrReplace && exists)
        {
            var prior = await catalog.LoadTableAsync(id, token);
            int schemaFmt = requestedFmt ?? prior.Metadata.FormatVersion;
            string newSchemaJson = IcebergDataWriter.SchemaJson(tableSchema!, schemaFmt);
            Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData>? stage = ctasRelation is null
                ? null
                : (targetSchema, targetSpec, dataDir, ct) =>
                {
                    var tableLimits = IcebergDataWriteOptions.FromTableProperties(
                        cleanProps ?? prior.Metadata.Properties, baseLimits, 0);
                    var execRel = new Relation(ctasRelation.Schema, c => QueryResources.Execute(ctasRelation, options, c, null));
                    var written = IcebergDataWriter.WriteWithDigest(execRel, targetSchema, targetSpec, dataDir, ct, tableLimits);
                    return new IcebergStagedData(written.Files, written.InputSha256);
                };
            await catalog.ReplaceTableAsync(id, operationId, newSchemaJson, stage,
                initialPartition, requestedFmt, cleanProps,
                prior.Metadata.TableUuid, prior.Metadata.CurrentSnapshotId, token);
            return;
        }
        if (ctasRelation is not null)
        {
            var write = new IcebergWriteRequest(
                id,
                IcebergWriteMode.Create,
                operationId,
                IcebergDataWriter.SchemaJson(tableSchema!, formatVersion),
                InitialPartition: initialPartition)
            {
                FormatVersion = formatVersion,
                TableProperties = cleanProps
            };
            IcebergStagedData Stage(IcebergTableMetadata metadata, string dir, CancellationToken ct)
            {
                var staged = IcebergDataWriter.WriteForTableWithDigest(ctasRelation, metadata, dir, options, ct, baseLimits);
                return new(staged.Files, staged.InputSha256);
            }
            string Digest(IcebergTableMetadata metadata, CancellationToken ct) =>
                IcebergDataWriter.ComputeInputDigestForTable(ctasRelation, metadata, options, ct, baseLimits);
            await catalog.WriteWithMetadataAsync(write, Stage, token, Digest);
            return;
        }
        await IcebergDataWriter.CreateEmptyAsync(
            catalog,
            id,
            tableSchema!,
            operationId,
            token,
            formatVersion: formatVersion,
            initialPartition: initialPartition,
            tableProperties: cleanProps);
    }

    internal static async Task ExecuteWriteV2Async(
        WriteOperationV2 writeV2,
        Relation relation,
        Guid operationId,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        Func<Spark.Connect.Expression, IReadOnlyList<string>, JsonObject> lowerPredicate,
        CancellationToken token)
    {
        if (writeV2.HasProvider && !string.IsNullOrEmpty(writeV2.Provider) &&
            !string.Equals(writeV2.Provider, "iceberg", StringComparison.OrdinalIgnoreCase))
            throw ConnectPlan.Unsupported($"WriteOperationV2 provider '{writeV2.Provider}'");
        if (writeV2.ClusteringColumns.Count > 0)
            throw ConnectPlan.Unsupported("WriteOperationV2 clusteringColumns via Connect");
        if (writeV2.WithSchemaEvolution)
            throw ConnectPlan.Unsupported("WriteOperationV2 withSchemaEvolution via Connect");
        if (writeV2.OverwriteCondition is not null && writeV2.Mode != WriteOperationV2.Types.Mode.Overwrite)
            throw ConnectPlan.Unsupported("WriteOperationV2 overwriteCondition is only supported with OVERWRITE mode");
        if (writeV2.Mode == WriteOperationV2.Types.Mode.Overwrite && writeV2.OverwriteCondition is null)
            throw Invalid("WriteOperationV2 OVERWRITE mode requires an overwriteCondition.");
        bool hasNonTrivialCondition = writeV2.OverwriteCondition is { } cond &&
            !(cond.ExprTypeCase == Spark.Connect.Expression.ExprTypeOneofCase.Literal &&
              cond.Literal.LiteralTypeCase == Spark.Connect.Expression.Types.Literal.LiteralTypeOneofCase.Boolean &&
              cond.Literal.Boolean);

        foreach (var opt in writeV2.Options)
        {
            if (!string.Equals(opt.Key, "format-version", StringComparison.Ordinal))
                throw ConnectPlan.Unsupported($"WriteOperationV2 option '{opt.Key}'");
        }

        string[] parts = ParseMultipartIdentifier(writeV2.TableName);
        var target = ResolveWritableTarget(parts, localIceberg, remoteIceberg, writableIceberg);
        if (target.LocalRoot is null)
            throw ConnectPlan.Unsupported("WriteOperationV2 on non-local Iceberg catalog via Connect");

        string ns = string.Join('.', target.Identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
        Dictionary<string, string>? tableProperties = writeV2.TableProperties.Count > 0
            ? new Dictionary<string, string>(writeV2.TableProperties, StringComparer.Ordinal)
            : null;
        int? requestedFmt = null;
        if (tableProperties is not null && tableProperties.TryGetValue("format-version", out var fv))
        {
            requestedFmt = ParseFormatVersion(fv);
            tableProperties.Remove("format-version");
            if (tableProperties.Count == 0) tableProperties = null;
        }
        if (writeV2.Options.TryGetValue("format-version", out var optFv))
        {
            int parsedOptFmt = ParseFormatVersion(optFv);
            if (requestedFmt.HasValue && requestedFmt.Value != parsedOptFmt)
                throw Invalid("Conflicting format-version values in tableProperties and options.");
            requestedFmt = parsedOptFmt;
        }
        IReadOnlyList<IcebergPartitionChange>? initialPartition = ParseWriteV2Partitions(writeV2.PartitioningColumns);
        var baseLimits = new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes };

        switch (writeV2.Mode)
        {
            case WriteOperationV2.Types.Mode.Create:
            case WriteOperationV2.Types.Mode.CreateOrReplace:
            case WriteOperationV2.Types.Mode.Replace:
            {
                bool exists = catalog.TableExists(target.Identifier);
                if (writeV2.Mode == WriteOperationV2.Types.Mode.Create && exists)
                    throw new RpcException(new Status(StatusCode.AlreadyExists, $"Table '{writeV2.TableName}' already exists."));
                if (writeV2.Mode == WriteOperationV2.Types.Mode.Replace && !exists)
                    throw new RpcException(new Status(StatusCode.NotFound, $"Table '{writeV2.TableName}' does not exist."));
                if (exists)
                {
                    var prior = await catalog.LoadTableAsync(target.Identifier, token);
                    int schemaFmt = requestedFmt ?? prior.Metadata.FormatVersion;
                    string newSchemaJson = IcebergDataWriter.SchemaJson(relation.Schema, schemaFmt);
                    IcebergStagedData StageReplace(IcebergSchema targetSchema, IcebergPartitionSpec targetSpec, string dataDir, CancellationToken ct)
                    {
                        var tableLimits = IcebergDataWriteOptions.FromTableProperties(
                            tableProperties ?? prior.Metadata.Properties, baseLimits, 0);
                        var execRel = new Relation(relation.Schema, c => QueryResources.Execute(relation, options, c, null));
                        var written = IcebergDataWriter.WriteWithDigest(execRel, targetSchema, targetSpec, dataDir, ct, tableLimits);
                        return new IcebergStagedData(written.Files, written.InputSha256);
                    }
                    await catalog.ReplaceTableAsync(target.Identifier, operationId, newSchemaJson, StageReplace,
                        initialPartition, requestedFmt, tableProperties,
                        prior.Metadata.TableUuid, prior.Metadata.CurrentSnapshotId, token);
                    return;
                }
                int formatVersion = requestedFmt ?? 2;
                var createReq = new IcebergWriteRequest(
                    target.Identifier,
                    IcebergWriteMode.Create,
                    operationId,
                    IcebergDataWriter.SchemaJson(relation.Schema, formatVersion),
                    InitialPartition: initialPartition)
                {
                    FormatVersion = formatVersion,
                    TableProperties = tableProperties
                };
                IcebergStagedData StageCreate(IcebergTableMetadata metadata, string dir, CancellationToken ct)
                {
                    var staged = IcebergDataWriter.WriteForTableWithDigest(relation, metadata, dir, options, ct, baseLimits);
                    return new(staged.Files, staged.InputSha256);
                }
                string DigestCreate(IcebergTableMetadata metadata, CancellationToken ct) =>
                    IcebergDataWriter.ComputeInputDigestForTable(relation, metadata, options, ct, baseLimits);
                await catalog.WriteWithMetadataAsync(createReq, StageCreate, token, DigestCreate);
                return;
            }
            case WriteOperationV2.Types.Mode.Append:
            case WriteOperationV2.Types.Mode.Overwrite:
            case WriteOperationV2.Types.Mode.OverwritePartitions:
            {
                if (initialPartition is not null)
                    throw Invalid("Partition specification is only valid for create/replace writes.");
                var table = await catalog.LoadTableAsync(target.Identifier, token);
                if (writeV2.Mode == WriteOperationV2.Types.Mode.Overwrite && hasNonTrivialCondition)
                {
                    var targetCols = table.Metadata.CurrentSchema.Fields.Select(f => f.Name).ToArray();
                    var predObj = lowerPredicate(writeV2.OverwriteCondition!, targetCols);
                    var overwriteWrite = BuildMutationRequest(target.Identifier, "overwriteWhere", table, operationId);
                    await IcebergRowMutation.ApplyAsync(catalog, overwriteWrite, incoming: relation,
                        JsonSerializer.SerializeToElement(predObj), options, DefaultMaxStageBytes, token);
                    return;
                }
                var mode = writeV2.Mode switch
                {
                    WriteOperationV2.Types.Mode.Append => IcebergWriteMode.Append,
                    WriteOperationV2.Types.Mode.Overwrite => IcebergWriteMode.Overwrite,
                    _ => IcebergWriteMode.OverwritePartitions
                };
                var writeReq = new IcebergWriteRequest(
                    target.Identifier,
                    mode,
                    operationId,
                    IcebergDataWriter.SchemaJson(relation.Schema, 3),
                    table.Metadata.TableUuid,
                    table.Metadata.CurrentSnapshotId,
                    RequireExpectedSnapshot: true,
                    ExpectedSchemaId: table.Metadata.CurrentSchemaId,
                    ExpectedSpecId: table.Metadata.DefaultSpecId);
                IcebergStagedData StageWrite(IcebergTableMetadata metadata, string dir, CancellationToken ct)
                {
                    var staged = IcebergDataWriter.WriteForTableWithDigest(relation, metadata, dir, options, ct, baseLimits);
                    return new(staged.Files, staged.InputSha256);
                }
                string DigestWrite(IcebergTableMetadata metadata, CancellationToken ct) =>
                    IcebergDataWriter.ComputeInputDigestForTable(relation, metadata, options, ct, baseLimits);
                await catalog.WriteWithMetadataAsync(writeReq, StageWrite, token, DigestWrite);
                return;
            }
            default:
                throw ConnectPlan.Unsupported($"WriteOperationV2 mode '{writeV2.Mode}'");
        }
    }

    private static string[] ParseMultipartIdentifier(string tableName)
    {
        if (string.IsNullOrWhiteSpace(tableName)) throw Invalid("Table name cannot be empty.");
        var parts = new List<string>();
        var current = new System.Text.StringBuilder();
        bool inBacktick = false;
        for (int i = 0; i < tableName.Length; i++)
        {
            char c = tableName[i];
            if (inBacktick)
            {
                if (c == '`')
                {
                    if (i + 1 < tableName.Length && tableName[i + 1] == '`') { current.Append('`'); i++; }
                    else inBacktick = false;
                }
                else current.Append(c);
            }
            else if (c == '`') inBacktick = true;
            else if (c == '.')
            {
                if (current.Length == 0) throw Invalid($"Invalid table identifier '{tableName}'.");
                parts.Add(current.ToString());
                current.Clear();
            }
            else current.Append(c);
        }
        if (inBacktick || current.Length == 0) throw Invalid($"Invalid table identifier '{tableName}'.");
        parts.Add(current.ToString());
        return [.. parts];
    }

    private static IReadOnlyList<IcebergPartitionChange>? ParseWriteV2Partitions(
        Google.Protobuf.Collections.RepeatedField<Spark.Connect.Expression> columns)
    {
        if (columns.Count == 0) return null;
        var changes = new List<IcebergPartitionChange>(columns.Count);
        foreach (var expr in columns)
        {
            if (expr.ExprTypeCase == Spark.Connect.Expression.ExprTypeOneofCase.UnresolvedAttribute)
            {
                string col = expr.UnresolvedAttribute.UnparsedIdentifier.Trim('`');
                changes.Add(new IcebergPartitionChange("add", col, col, "identity"));
            }
            else if (expr.ExprTypeCase == Spark.Connect.Expression.ExprTypeOneofCase.UnresolvedFunction)
            {
                var fn = expr.UnresolvedFunction;
                string name = fn.FunctionName.ToLowerInvariant();
                if (name is "years" or "year" or "months" or "month" or "days" or "day" or "hours" or "hour" &&
                    fn.Arguments.Count == 1 &&
                    fn.Arguments[0].ExprTypeCase == Spark.Connect.Expression.ExprTypeOneofCase.UnresolvedAttribute)
                {
                    string col = fn.Arguments[0].UnresolvedAttribute.UnparsedIdentifier.Trim('`');
                    string transform = name.TrimEnd('s');
                    changes.Add(new IcebergPartitionChange("add", $"{col}_{transform}", col, transform));
                }
                else if (name is "bucket" or "truncate" && fn.Arguments.Count == 2 &&
                    fn.Arguments[0].ExprTypeCase == Spark.Connect.Expression.ExprTypeOneofCase.Literal &&
                    fn.Arguments[1].ExprTypeCase == Spark.Connect.Expression.ExprTypeOneofCase.UnresolvedAttribute)
                {
                    int width = fn.Arguments[0].Literal.LiteralTypeCase switch
                    {
                        Spark.Connect.Expression.Types.Literal.LiteralTypeOneofCase.Integer => fn.Arguments[0].Literal.Integer,
                        Spark.Connect.Expression.Types.Literal.LiteralTypeOneofCase.Long => checked((int)fn.Arguments[0].Literal.Long),
                        _ => throw Invalid($"Partition transform '{name}' requires an integer width.")
                    };
                    string col = fn.Arguments[1].UnresolvedAttribute.UnparsedIdentifier.Trim('`');
                    string suffix = name == "truncate" ? "trunc" : name;
                    changes.Add(new IcebergPartitionChange("add", $"{col}_{suffix}", col, $"{name}[{width}]"));
                }
                else throw ConnectPlan.Unsupported($"WriteOperationV2 partition transform '{fn.FunctionName}'");
            }
            else throw ConnectPlan.Unsupported($"WriteOperationV2 partition expression '{expr.ExprTypeCase}'");
        }
        return changes;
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
        var namespaces = catalog.ListNamespaces(stmt.Parts.Length > 1 ? stmt.Parts[1..] : null);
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
        int rows = 0;
        void AddRow(string col, string dtype, string? comment = null)
        {
            nameB.Append(col);
            typeB.Append(dtype);
            if (comment is null) commentB.AppendNull(); else commentB.Append(comment);
            rows++;
        }
        foreach (var f in table.Metadata.CurrentSchema.Fields)
            AddRow(f.Name, FormatIcebergType(f.Type), f.Doc);
        if (stmt.Extended)
        {
            AddRow("", "", "");
            AddRow("# Detailed Table Information", "", "");
            AddRow("Name", string.Join('.', stmt.Table), "");
            AddRow("Type", "MANAGED", "");
            AddRow("Provider", "iceberg", "");
            AddRow("Format Version", table.Metadata.FormatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture), "");
            AddRow("Table UUID", table.Metadata.TableUuid, "");
            if (table.Metadata.CurrentSnapshotId is { } snapId)
                AddRow("Current Snapshot ID", snapId.ToString(System.Globalization.CultureInfo.InvariantCulture), "");
            if (table.Metadata.Properties is { Count: > 0 } props)
            {
                string propSummary = string.Join(", ", props.OrderBy(kv => kv.Key, StringComparer.Ordinal)
                    .Select(kv => $"{kv.Key}={kv.Value}"));
                AddRow("Table Properties", $"[{propSummary}]", "");
            }
        }
        return ToLocalRelation(schema, [nameB.Build(), typeB.Build(), commentB.Build()], rows);
    }

    private static async Task<SparkRelation> ExecuteShowTablePropertiesAsync(
        ShowTablePropertiesStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        EngineOptions options,
        CancellationToken token)
    {
        if (stmt.Table.Length < 3) throw Invalid("SHOW TBLPROPERTIES requires catalog.namespace.table.");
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
            new Field("key", StringType.Default, false),
            new Field("value", StringType.Default, false)
        ], null);
        var keyB = new StringArray.Builder();
        var valB = new StringArray.Builder();
        var props = table.Metadata.Properties;
        if (stmt.Key is { } requestedKey)
        {
            keyB.Append(requestedKey);
            valB.Append(props.TryGetValue(requestedKey, out var found)
                ? found
                : $"Table {string.Join('.', stmt.Table)} does not have property: {requestedKey}");
            return ToLocalRelation(schema, [keyB.Build(), valB.Build()], 1);
        }
        int count = 0;
        foreach (var kv in props.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            keyB.Append(kv.Key);
            valB.Append(kv.Value);
            count++;
        }
        return ToLocalRelation(schema, [keyB.Build(), valB.Build()], count);
    }

    private static async Task ExecuteAlterSchemaAsync(
        AlterSchemaStatement stmt,
        Guid operationId,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(stmt.Table, localIceberg, remoteIceberg, writableIceberg);
        if (target.LocalRoot is null)
            throw ConnectPlan.Unsupported("ALTER TABLE schema evolution on non-local Iceberg catalog via Connect");
        string ns = string.Join('.', target.Identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
        var table = await catalog.LoadTableAsync(target.Identifier, token);
        var changes = stmt.Changes.Select(c => new IcebergSchemaChange(c.Op, c.Column, c.Type, c.To, c.RelativeTo)).ToArray();
        var req = new IcebergSchemaEvolutionRequest(
            target.Identifier, operationId, table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, changes);
        await catalog.EvolveSchemaAsync(req, token);
    }

    private static async Task ExecuteAlterPartitionAsync(
        AlterPartitionStatement stmt,
        Guid operationId,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(stmt.Table, localIceberg, remoteIceberg, writableIceberg);
        if (target.LocalRoot is null)
            throw ConnectPlan.Unsupported("ALTER TABLE partition evolution on non-local Iceberg catalog via Connect");
        string ns = string.Join('.', target.Identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
        var table = await catalog.LoadTableAsync(target.Identifier, token);
        var change = stmt.Add
            ? new IcebergPartitionChange("add", stmt.Name, stmt.SourceColumn, stmt.Transform)
            : new IcebergPartitionChange("remove", stmt.Name);
        var req = new IcebergPartitionEvolutionRequest(
            target.Identifier, operationId, table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, table.Metadata.DefaultSpecId, [change]);
        await catalog.EvolvePartitionAsync(req, token);
    }

    private static async Task ExecuteAlterPropertiesAsync(
        string[] tableParts,
        IReadOnlyDictionary<string, string>? updates,
        IReadOnlyList<string>? removals,
        Guid operationId,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(tableParts, localIceberg, remoteIceberg, writableIceberg);
        if (target.LocalRoot is null)
            throw ConnectPlan.Unsupported("ALTER TABLE properties on non-local Iceberg catalog via Connect");
        string ns = string.Join('.', target.Identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
        var table = await catalog.LoadTableAsync(target.Identifier, token);
        var req = new IcebergPropertiesEvolutionRequest(
            target.Identifier, operationId, table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId, updates, removals);
        await catalog.UpdatePropertiesAsync(req, token);
    }

    private static void ExecuteAlterRenameTable(
        AlterRenameTableStatement stmt,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var target = ResolveWritableTarget(stmt.Table, localIceberg, remoteIceberg, writableIceberg);
        if (target.LocalRoot is null)
            throw ConnectPlan.Unsupported("ALTER TABLE RENAME TO on non-local Iceberg catalog via Connect");
        string[] destination;
        if (stmt.Destination.Length >= 3)
        {
            if (!string.Equals(stmt.Destination[0], target.Alias, StringComparison.Ordinal))
                throw Invalid("ALTER TABLE RENAME TO cannot move a table across different catalogs.");
            destination = stmt.Destination[1..];
        }
        else if (stmt.Destination.Length == 1)
            destination = [.. target.Identifier[..^1], stmt.Destination[0]];
        else
            destination = stmt.Destination;
        string sourceNs = string.Join('.', target.Identifier[..^1]);
        string destNs = string.Join('.', destination[..^1]);
        string[] namespaces = string.Equals(sourceNs, destNs, StringComparison.Ordinal) ? [sourceNs] : [sourceNs, destNs];
        var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, namespaces);
        catalog.RenameTable(target.Identifier, destination);
    }

    private static async Task ExecuteTruncateTableAsync(
        TruncateTableStatement stmt,
        Guid operationId,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        EngineOptions options,
        CancellationToken token)
    {
        var target = ResolveWritableTarget(stmt.Table, localIceberg, remoteIceberg, writableIceberg);
        if (target.LocalRoot is null)
            throw ConnectPlan.Unsupported("TRUNCATE TABLE on non-local Iceberg catalog via Connect");
        string ns = string.Join('.', target.Identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(target.LocalRoot, [ns]);
        var table = await catalog.LoadTableAsync(target.Identifier, token);
        var scanSchema = NativeIcebergScan.ScanSchema(table.Metadata.CurrentSchema.Fields.ToArray(), null);
        var emptyRel = new Relation(scanSchema, _ => []);
        var baseLimits = new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes };
        var writeReq = new IcebergWriteRequest(
            target.Identifier,
            IcebergWriteMode.Overwrite,
            operationId,
            IcebergDataWriter.SchemaJson(scanSchema, 3),
            table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId);
        IcebergStagedData StageEmpty(IcebergTableMetadata metadata, string dir, CancellationToken ct)
        {
            var staged = IcebergDataWriter.WriteForTableWithDigest(emptyRel, metadata, dir, options, ct, baseLimits);
            return new(staged.Files, staged.InputSha256);
        }
        string DigestEmpty(IcebergTableMetadata metadata, CancellationToken ct) =>
            IcebergDataWriter.ComputeInputDigestForTable(emptyRel, metadata, options, ct, baseLimits);
        await catalog.WriteWithMetadataAsync(writeReq, StageEmpty, token, DigestEmpty);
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
