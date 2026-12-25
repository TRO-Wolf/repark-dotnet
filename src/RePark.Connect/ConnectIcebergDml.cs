using System.Text.Json;
using System.Text.Json.Nodes;
using Grpc.Core;
using QEngine.Iceberg;

namespace QEngine.Connect;

internal static class ConnectIcebergDml
{
    private const long DefaultMaxStageBytes = 1L << 30;
    private static readonly EngineOptions Options = new(BatchSize: 2048);

    /// <summary>True for INSERT, DELETE, UPDATE and MERGE, recognized by the shared statement parser.</summary>
    internal static bool IsDmlStatement(string sql)
    {
        try
        {
            return SqlStatementParser.LeadingKeyword(sql) is "INSERT" or "DELETE" or "UPDATE" or "MERGE";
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

    internal static async Task ExecuteAsync(
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        switch (Parse(sql))
        {
            case InsertStatement insert:
                await ExecuteInsertAsync(insert, localIceberg, remoteIceberg, writableIceberg, bindQuery, token);
                break;
            case DeleteStatement delete:
                await ExecuteDeleteAsync(delete, localIceberg, remoteIceberg, writableIceberg, token);
                break;
            case UpdateStatement update:
                await ExecuteUpdateAsync(update, localIceberg, remoteIceberg, writableIceberg, token);
                break;
            case MergeStatement merge:
                await ExecuteMergeAsync(merge, localIceberg, remoteIceberg, writableIceberg, bindQuery, token);
                break;
            default:
                throw Invalid("Expected an Iceberg SQL DML statement.");
        }
    }

    private static (string Alias, string[] Identifier, string Root) ResolveWritableLocalTarget(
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
        if (remoteIceberg.ContainsKey(alias))
            throw ConnectPlan.Unsupported("remote Iceberg SQL DML via Connect");
        if (!localIceberg.TryGetValue(alias, out var root))
            throw new RpcException(new Status(StatusCode.NotFound, "Unknown Iceberg catalog."));
        return (alias, parts[1..], root);
    }

    private static async Task ExecuteInsertAsync(
        InsertStatement insert,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        if (insert.Branch is not null)
            throw ConnectPlan.Unsupported("INSERT branch targets");
        bool overwrite = insert.Mode == SqlInsertMode.Overwrite;
        var (_, identifier, root) = ResolveWritableLocalTarget(insert.Table, localIceberg, remoteIceberg, writableIceberg);
        string ns = string.Join(".", identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        var table = await catalog.LoadTableAsync(identifier, token);
        var targetSchema = table.Metadata.CurrentSchema;
        var targetNames = targetSchema.Fields.Select(f => f.Name).ToList();

        if (insert.StaticPartition is { } partition)
        {
            await ExecuteStaticInsertAsync(insert, catalog, identifier, table, partition, bindQuery, token);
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

        var write = new IcebergWriteRequest(
            identifier,
            overwrite ? IcebergWriteMode.Overwrite : IcebergWriteMode.Append,
            Guid.NewGuid(),
            IcebergDataWriter.SchemaJson(relation.Schema, 3),
            table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId);
        IcebergStagedData Stage(IcebergSchema schema, IcebergPartitionSpec spec, string dir, CancellationToken ct)
        {
            var staged = IcebergDataWriter.WriteWithDigest(relation, schema, spec, dir, ct,
                new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes });
            return new(staged.Files, staged.InputSha256);
        }
        string Digest(IcebergSchema schema, IcebergPartitionSpec spec, CancellationToken ct) =>
            IcebergDataWriter.ComputeInputDigest(relation, schema, spec, ct,
                new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes });
        await catalog.WriteAsync(write, Stage, token, Digest);
    }

    private static async Task ExecuteStaticInsertAsync(
        InsertStatement insert,
        IcebergLocalCatalog catalog,
        string[] identifier,
        IcebergTable table,
        IReadOnlyList<KeyValuePair<string, SqlStaticPartitionValue>> partition,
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

        if (insert.Mode == SqlInsertMode.Append)
        {
            var write = new IcebergWriteRequest(
                identifier,
                IcebergWriteMode.Append,
                Guid.NewGuid(),
                IcebergDataWriter.SchemaJson(relation.Schema, 3),
                table.Metadata.TableUuid,
                table.Metadata.CurrentSnapshotId,
                RequireExpectedSnapshot: true,
                ExpectedSchemaId: table.Metadata.CurrentSchemaId,
                ExpectedSpecId: table.Metadata.DefaultSpecId);
            IcebergStagedData Stage(IcebergSchema schema, IcebergPartitionSpec spec, string dir, CancellationToken ct)
            {
                var staged = IcebergDataWriter.WriteWithDigest(relation, schema, spec, dir, ct,
                    new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes });
                return new(staged.Files, staged.InputSha256);
            }
            string Digest(IcebergSchema schema, IcebergPartitionSpec spec, CancellationToken ct) =>
                IcebergDataWriter.ComputeInputDigest(relation, schema, spec, ct,
                    new IcebergDataWriteOptions { MaxStageBytes = DefaultMaxStageBytes });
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
            table.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId);
        await IcebergRowMutation.ApplyAsync(catalog, overwriteWrite, incoming: relation,
            JsonSerializer.SerializeToElement(parsedPredicate), Options, DefaultMaxStageBytes, token);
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
        CancellationToken token)
    {
        var (_, identifier, root) = ResolveWritableLocalTarget(delete.Table, localIceberg, remoteIceberg, writableIceberg);
        JsonObject predicate = SqlPlanner.ParsePredicate(delete.Predicate, delete.TargetAlias);
        string ns = string.Join(".", identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        var table = await catalog.LoadTableAsync(identifier, token);
        var write = new IcebergWriteRequest(
            identifier,
            IcebergWriteMode.Overwrite,
            Guid.NewGuid(),
            "delete",
            table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId);
        await IcebergRowMutation.ApplyAsync(catalog, write, incoming: null,
            JsonSerializer.SerializeToElement(predicate), Options, DefaultMaxStageBytes, token);
    }

    private static async Task ExecuteUpdateAsync(
        UpdateStatement update,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        var (_, identifier, root) = ResolveWritableLocalTarget(update.Table, localIceberg, remoteIceberg, writableIceberg);
        var parsed = SqlPlanner.ParseUpdateClause(update.Assignments, update.TargetAlias);
        string ns = string.Join(".", identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        var table = await catalog.LoadTableAsync(identifier, token);
        var write = new IcebergWriteRequest(
            identifier,
            IcebergWriteMode.Overwrite,
            Guid.NewGuid(),
            "update",
            table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId);
        await IcebergRowMutation.UpdateAsync(catalog, write,
            JsonSerializer.SerializeToElement(parsed.Predicate),
            JsonSerializer.SerializeToElement(parsed.Assignments),
            Options, DefaultMaxStageBytes, token);
    }

    private static async Task ExecuteMergeAsync(
        MergeStatement merge,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        BindDmlQuery bindQuery,
        CancellationToken token)
    {
        var (_, identifier, root) = ResolveWritableLocalTarget(merge.Table, localIceberg, remoteIceberg, writableIceberg);
        if (merge.SourceColumnAliases is not null) throw ConnectPlan.Unsupported("MERGE source column aliases");
        string sourceQuery = merge.SourceQuery
            ?? "SELECT * FROM " + string.Join('.', merge.SourceTable!.Select(part => "`" + part.Replace("`", "``") + "`"));
        var (sourceRel, sourcePins) = bindQuery(sourceQuery);
        var mergeSpec = SqlPlanner.ParseMergeClause(merge.Clause, merge.TargetAlias, merge.SourceAlias);
        string ns = string.Join(".", identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        var table = await catalog.LoadTableAsync(identifier, token);
        var write = new IcebergWriteRequest(
            identifier,
            IcebergWriteMode.Overwrite,
            Guid.NewGuid(),
            "sqlMerge",
            table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot: true,
            ExpectedSchemaId: table.Metadata.CurrentSchemaId,
            ExpectedSpecId: table.Metadata.DefaultSpecId);
        await IcebergRowMutation.SqlMergeAsync(catalog, write, sourceRel,
            JsonSerializer.SerializeToElement(mergeSpec), Options, DefaultMaxStageBytes, sourcePins, token);
    }

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));
}
