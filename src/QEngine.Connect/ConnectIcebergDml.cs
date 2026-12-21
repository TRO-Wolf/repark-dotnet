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

    internal static async Task ExecuteAsync(
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        Func<string, (Relation Relation, IReadOnlyList<IcebergScanPin> Pins)> bindQuery,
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
        Func<string, (Relation Relation, IReadOnlyList<IcebergScanPin> Pins)> bindQuery,
        CancellationToken token)
    {
        if (insert.Columns is not null || insert.StaticPartition is not null || insert.ByName || insert.Branch is not null)
            throw ConnectPlan.Unsupported("INSERT column lists, static partitions, BY NAME and branch targets");
        bool overwrite = insert.Mode == SqlInsertMode.Overwrite;
        var (_, identifier, root) = ResolveWritableLocalTarget(insert.Table, localIceberg, remoteIceberg, writableIceberg);
        var (relation, _) = bindQuery(insert.Query);
        string ns = string.Join(".", identifier[..^1]);
        var catalog = IcebergLocalCatalog.OpenWritable(root, [ns]);
        var table = await catalog.LoadTableAsync(identifier, token);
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
        Func<string, (Relation Relation, IReadOnlyList<IcebergScanPin> Pins)> bindQuery,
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
