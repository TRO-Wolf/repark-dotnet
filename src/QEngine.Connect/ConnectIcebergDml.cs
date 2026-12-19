using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Grpc.Core;
using QEngine.Iceberg;

namespace QEngine.Connect;

internal static partial class ConnectIcebergDml
{
    private const long DefaultMaxStageBytes = 1L << 30;
    private static readonly EngineOptions Options = new(BatchSize: 2048);

    [GeneratedRegex(@"^\s*(?:--[^\r\n]*\r?\n\s*)*(INSERT|DELETE|UPDATE|MERGE)\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex DmlLead();

    [GeneratedRegex(@"^\s*(?:--[^\r\n]*\r?\n\s*)*INSERT\s+(INTO|OVERWRITE)\s+(?:TABLE\s+)?(`(?:``|[^`])+`(?:\.`(?:``|[^`])+`)*|[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)\s+(.+)$",
        RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant)]
    private static partial Regex InsertPattern();

    [GeneratedRegex(@"^\s*(?:--[^\r\n]*\r?\n\s*)*DELETE\s+FROM\s+(`(?:``|[^`])+`(?:\.`(?:``|[^`])+`)*|[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)(?:\s+WHERE\s+(.+))?\s*;?\s*$",
        RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant)]
    private static partial Regex DeletePattern();

    [GeneratedRegex(@"^\s*(?:--[^\r\n]*\r?\n\s*)*UPDATE\s+(`(?:``|[^`])+`(?:\.`(?:``|[^`])+`)*|[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)\s+SET\s+(.+?)\s*;?\s*$",
        RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant)]
    private static partial Regex UpdatePattern();

    [GeneratedRegex(@"^\s*(?:--[^\r\n]*\r?\n\s*)*MERGE\s+INTO\s+(`(?:``|[^`])+`(?:\.`(?:``|[^`])+`)*|[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)(?:\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*))?\s+USING\s+(.+?)\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*)\s+ON\s+(.+?)\s*;?\s*$",
        RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant)]
    private static partial Regex MergePattern();

    internal static bool IsDmlStatement(string sql) => DmlLead().IsMatch(sql);

    internal static async Task ExecuteAsync(
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        Func<string, (Relation Relation, IReadOnlyList<IcebergScanPin> Pins)> bindQuery,
        CancellationToken token)
    {
        var lead = DmlLead().Match(sql);
        if (!lead.Success) throw Invalid("Expected an Iceberg SQL DML statement.");
        string verb = lead.Groups[1].Value.ToUpperInvariant();
        switch (verb)
        {
            case "INSERT":
                await ExecuteInsertAsync(sql, localIceberg, remoteIceberg, writableIceberg, bindQuery, token);
                break;
            case "DELETE":
                await ExecuteDeleteAsync(sql, localIceberg, remoteIceberg, writableIceberg, token);
                break;
            case "UPDATE":
                await ExecuteUpdateAsync(sql, localIceberg, remoteIceberg, writableIceberg, token);
                break;
            case "MERGE":
                await ExecuteMergeAsync(sql, localIceberg, remoteIceberg, writableIceberg, bindQuery, token);
                break;
            default:
                throw ConnectPlan.Unsupported($"SQL DML '{verb}'");
        }
    }

    private static (string Alias, string[] Identifier, string Root) ResolveWritableLocalTarget(
        string rawTarget,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg)
    {
        var parts = ConnectPlan.SplitMultipartIdentifier(rawTarget);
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
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        Func<string, (Relation Relation, IReadOnlyList<IcebergScanPin> Pins)> bindQuery,
        CancellationToken token)
    {
        var match = InsertPattern().Match(sql);
        if (!match.Success) throw Invalid("Invalid INSERT statement.");
        bool overwrite = match.Groups[1].Value.Equals("OVERWRITE", StringComparison.OrdinalIgnoreCase);
        var (_, identifier, root) = ResolveWritableLocalTarget(match.Groups[2].Value, localIceberg, remoteIceberg, writableIceberg);
        string query = match.Groups[3].Value.Trim().TrimEnd(';');
        var (relation, _) = bindQuery(query);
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
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        var match = DeletePattern().Match(sql);
        if (!match.Success) throw Invalid("Invalid DELETE statement.");
        var (_, identifier, root) = ResolveWritableLocalTarget(match.Groups[1].Value, localIceberg, remoteIceberg, writableIceberg);
        string where = match.Groups[2].Success ? match.Groups[2].Value.Trim() : "";
        JsonObject predicate = string.IsNullOrEmpty(where)
            ? new JsonObject { ["lit"] = true }
            : SqlPlanner.ParsePredicate(where);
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
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        CancellationToken token)
    {
        var match = UpdatePattern().Match(sql);
        if (!match.Success) throw Invalid("Invalid UPDATE statement.");
        var (_, identifier, root) = ResolveWritableLocalTarget(match.Groups[1].Value, localIceberg, remoteIceberg, writableIceberg);
        var parsed = SqlPlanner.ParseUpdateClause(match.Groups[2].Value);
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
        string sql,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg,
        Func<string, (Relation Relation, IReadOnlyList<IcebergScanPin> Pins)> bindQuery,
        CancellationToken token)
    {
        var match = MergePattern().Match(sql);
        if (!match.Success) throw Invalid("Invalid MERGE statement.");
        string rawTarget = match.Groups[1].Value;
        var (_, identifier, root) = ResolveWritableLocalTarget(rawTarget, localIceberg, remoteIceberg, writableIceberg);
        string targetAlias = match.Groups[2].Success ? match.Groups[2].Value : identifier[^1];
        string rawSource = match.Groups[3].Value.Trim();
        string sourceAlias = match.Groups[4].Value;
        string mergeClause = match.Groups[5].Value.Trim();
        string sourceQuery = rawSource.StartsWith('(') && rawSource.EndsWith(')')
            ? rawSource[1..^1].Trim()
            : $"SELECT * FROM {rawSource}";
        var (sourceRel, sourcePins) = bindQuery(sourceQuery);
        var mergeSpec = SqlPlanner.ParseMergeClause(mergeClause, targetAlias, sourceAlias);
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
