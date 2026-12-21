using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using QEngine.Iceberg;

namespace QEngine.Cli;

/// <summary>
/// Parses and executes one Spark SQL statement for a client session. Each catalog step is the same
/// request the Python client used to send, dispatched in this process to the same guarded handler.
/// </summary>
/// <remarks>
/// Phases: <c>plan</c> runs in the session worker. It binds catalog queries and runs read-only statements
/// whose catalogs share the worker's environment. Otherwise it names the catalog whose environment
/// must host <c>execute</c>. <c>fence</c> runs after a host failure and fences every operation ID the
/// failed statement could have used on a local catalog.
/// </remarks>
/// <summary>Carries one in-process catalog request. Tests substitute it to observe or race each step.</summary>
internal delegate Task<byte[]> SqlStatementTransport(JsonObject request, CancellationToken token);

internal sealed partial class SqlStatementExecutor
{
    private readonly SqlSession session;
    private readonly SqlStatementTransport transport;
    private readonly IcebergRemoteCache? remoteCache;
    private readonly CancellationToken token;
    private readonly bool workerPlan;
    private readonly Guid operation;
    private readonly SqlStatementOutcome outcome = new();
    private int step;

    private SqlStatementExecutor(SqlSession session, IcebergRemoteCache? remoteCache, bool workerPlan, Guid operation,
        CancellationToken token, SqlStatementTransport? transport, MergePhaseProfile? mergeProfile = null)
    {
        this.session = session;
        var send = transport ?? ((request, cancel) => RequestDispatch.InvokeAsync(request, remoteCache, cancel,
            request["action"]?.GetValue<string>() == "icebergRowMutation" ? mergeProfile : null));
        // In-process requests bypass the worker's action allowlist, so a plan enforces its own.
        this.transport = workerPlan ? (request, cancel) => send(RequirePlanAction(request), cancel) : send;
        this.remoteCache = remoteCache;
        this.workerPlan = workerPlan;
        this.operation = operation;
        this.token = token;
    }

    /// <summary>Thrown when a worker prepares a statement: the one guarded commit it would submit, for a dedicated host.</summary>
    private sealed class PreparedCommitException(string alias, JsonObject request, IReadOnlyList<string[]> invalidate) : Exception
    {
        public string Alias { get; } = alias;
        public JsonObject Request { get; } = request;
        public IReadOnlyList<string[]> Invalidate { get; } = invalidate;
    }

    /// <summary>When set, the first commit is captured instead of submitted.</summary>
    private bool prepareOnly;

    /// <summary>Actions a plan may dispatch. A plan only reads; every catalog change runs in a dedicated host.</summary>
    private static readonly HashSet<string> PlanActions = new(StringComparer.Ordinal)
    {
        "analyze", "icebergInspect", "icebergPin", "icebergMetadataTable", "icebergCacheControl", "icebergRemoteCatalog",
    };

    /// <summary>Reject a plan-phase request that could change a catalog: an unlisted action, a write grant or an operation ID.</summary>
    internal static JsonObject RequirePlanAction(JsonObject request)
    {
        string? action = request["action"]?.GetValue<string>();
        if (action is null || !PlanActions.Contains(action) || request["writeNamespaces"] is not null || request["operationId"] is not null)
            throw new InvalidOperationException($"A statement plan cannot dispatch '{action}'; catalog changes run in a dedicated host.");
        return request;
    }

    /// <summary>CALL procedures that commit under the statement's operation ID.</summary>
    private static readonly HashSet<string> CommittingProcedures = new(StringComparer.Ordinal)
    {
        "rewrite_data_files", "rollback_to_snapshot", "set_current_snapshot", "rollback_to_timestamp", "cherrypick_snapshot", "fast_forward",
    };

    /// <summary>The table whose operation IDs a statement commits under, or null if it commits under none.</summary>
    private static string[]? OperationTarget(SqlStatement statement) => statement switch
    {
        CreateTableStatement s => s.Table, AlterWriteOrderStatement s => s.Table, AlterRefStatement s => s.Table,
        AlterSchemaStatement s => s.Table, AlterPartitionStatement s => s.Table, AlterSetPropertiesStatement s => s.Table,
        AlterUnsetPropertiesStatement s => s.Table, TruncateTableStatement s => s.Table, OptimizeStatement s => s.Table,
        DeleteStatement s => s.Table, UpdateStatement s => s.Table, MergeStatement s => s.Table, InsertStatement s => s.Table,
        _ => null,
    };

    /// <summary>
    /// Whether a failed host may have committed under the statement's operation IDs. Only then can a fence
    /// and reconcile resolve the outcome; other failures surface as they are.
    /// </summary>
    private static bool Reconcilable(SqlStatement statement) =>
        OperationTarget(statement) is not null || statement is CallStatement call && CommittingProcedures.Contains(call.Procedure);

    /// <summary>Statements whose only catalog change is their final commit, with no staged files or receipt-derived result.</summary>
    private static bool Preparable(SqlStatement statement) => statement is InsertStatement or DeleteStatement or UpdateStatement
        or MergeStatement or AlterSchemaStatement or AlterPartitionStatement or AlterSetPropertiesStatement
        or AlterUnsetPropertiesStatement or AlterWriteOrderStatement or AlterRefStatement
        || statement is CreateTableStatement { Query: not null, WriteOrder: null or { Count: 0 } };

    /// <summary>Thrown in the plan phase when a read-only statement needs a catalog outside the worker's environment.</summary>
    private sealed class NeedsHostException(string? alias) : Exception
    {
        public string? Alias { get; } = alias;
    }

    public static async Task<string> RunAsync(JsonObject request, bool worker, IcebergRemoteCache? remoteCache, CancellationToken token,
        SqlStatementTransport? transport = null, MergePhaseProfile? mergeProfile = null)
    {
        string phase = request["phase"]?.GetValue<string>() ?? "plan";
        var session = new SqlSession(request);
        bool merge = request.ContainsKey("commitId") || request.ContainsKey("expectedTableUuid");
        if (phase == "plan")
        {
            // Session.sql binds queries only; a statement there fails as query syntax, as it always has.
            // A plan runs in the client's worker environment whether or not this process is a long-lived
            // worker, so it always keeps to the catalogs the request marks as sharing that environment.
            if (request["queryOnly"]?.GetValue<bool>() == true || !SqlStatementParser.IsStatement(session.Text))
            {
                if (merge) throw CommitArgumentsRequireMerge();
                return await new SqlStatementExecutor(session, remoteCache, true, Guid.Empty, token, transport).PlanQueryAsync();
            }
            if (request["boundParameters"]?.GetValue<bool>() == true)
                throw SqlStatementException.Unsupported("SQL parameter binding is unsupported for write statements");
            var statement = SqlStatementParser.Parse(session.Text);
            if (merge && statement is not MergeStatement) throw CommitArgumentsRequireMerge();
            string? keyword = SqlStatementParser.LeadingKeyword(session.Text);
            if (!statement.ReadOnly)
            {
                // A worker does every read warm and hands back the one guarded commit. The dedicated
                // host then only submits it; its expected table, snapshot, schema and spec reject any
                // change made in between. Other statements run entirely in the dedicated host.
                if (!worker || !Preparable(statement) || request["operationId"]?.GetValue<string>() is not { } planned)
                    return Execute(HostAlias(session, statement), keyword, Reconcilable(statement));
                var preparer = new SqlStatementExecutor(session, remoteCache, true, Guid.Parse(planned), token, transport)
                {
                    prepareOnly = true,
                };
                try
                {
                    await preparer.ExecuteAsync(statement, request);
                }
                catch (NeedsHostException)
                {
                    return Execute(HostAlias(session, statement), keyword, Reconcilable(statement));
                }
                catch (PreparedCommitException prepared)
                {
                    return new JsonObject
                    {
                        ["kind"] = "execute", ["catalog"] = prepared.Alias, ["statementKind"] = keyword, ["reconcilable"] = true,
                        ["prepared"] = new JsonObject
                        {
                            ["request"] = prepared.Request,
                            ["invalidate"] = new JsonArray(prepared.Invalidate.Select(parts => (JsonNode?)Parts(parts)).ToArray()),
                        },
                    }.ToJsonString();
                }
                // The statement finished without a commit, e.g. CREATE TABLE IF NOT EXISTS on an existing table.
                return preparer.outcome.ToJson();
            }
            var executor = new SqlStatementExecutor(session, remoteCache, true, Guid.Empty, token, transport);
            try
            {
                await executor.ExecuteAsync(statement, request);
            }
            catch (NeedsHostException needed)
            {
                return Execute(needed.Alias, keyword, false);
            }
            return executor.outcome.ToJson();
        }
        if (worker) throw new ArgumentException("Statement execution and fencing require a dedicated host process.");
        var operationId = Guid.Parse(request["operationId"]?.GetValue<string>() ?? throw new ArgumentException("Missing operationId."));
        if (operationId == Guid.Empty) throw new ArgumentException("operationId must be a nonempty UUID.");
        var parsed = SqlStatementParser.Parse(session.Text);
        if (merge && parsed is not MergeStatement) throw CommitArgumentsRequireMerge();
        var run = new SqlStatementExecutor(session, remoteCache, false, operationId, token, transport, mergeProfile);
        if (phase == "fence")
        {
            await run.FenceAsync(parsed);
            return "{}";
        }
        if (phase == "commit")
        {
            await run.CommitPreparedAsync(parsed, request["prepared"] as JsonObject ?? throw new ArgumentException("Missing prepared commit."));
            return run.outcome.ToJson();
        }
        if (phase != "execute") throw new ArgumentException($"Unknown statement phase '{phase}'.");
        await run.ExecuteAsync(parsed, request);
        return run.outcome.ToJson();

        static string Execute(string? alias, string? keyword, bool reconcilable) =>
            new JsonObject { ["kind"] = "execute", ["catalog"] = alias, ["statementKind"] = keyword, ["reconcilable"] = reconcilable }
                .ToJsonString();
    }

    private static SqlStatementException CommitArgumentsRequireMerge() =>
        SqlStatementException.Invalid("commit_id and expected_table_uuid are supported only for Iceberg MERGE");

    /// <summary>
    /// The catalog whose environment should host a write, chosen without contacting any catalog. It follows
    /// the rules execution uses to resolve the target, so the host's environment is the target catalog's.
    /// </summary>
    private static string? HostAlias(SqlSession session, SqlStatement statement)
    {
        switch (statement)
        {
            case CreateNamespaceStatement s:
                return NamespaceAlias(session, s.Namespace);
            case DropNamespaceStatement s:
                return NamespaceAlias(session, s.Namespace);
            case CallStatement s:
            {
                // As CallAsync resolves its table argument.
                string? alias = s.Catalog ?? session.CurrentCatalog;
                if (CallTableParts(s) is not { Length: > 0 } table) return alias ?? DefaultAlias(session);
                if (alias is not null && !session.Catalogs.ContainsKey(table[0])) return alias;
                return TableAlias(session, table);
            }
        }
        string[]? parts = statement switch
        {
            DropTableStatement s => s.Table,
            CreateTableStatement s => s.Table,
            AlterRenameTableStatement s => s.Table,
            AlterWriteOrderStatement s => s.Table,
            AlterRefStatement s => s.Table,
            AlterSchemaStatement s => s.Table,
            AlterPartitionStatement s => s.Table,
            AlterSetPropertiesStatement s => s.Table,
            AlterUnsetPropertiesStatement s => s.Table,
            TruncateTableStatement s => s.Table,
            OptimizeStatement s => s.Table,
            DeleteStatement s => s.Table,
            UpdateStatement s => s.Table,
            MergeStatement s => s.Table,
            InsertStatement s => s.Table,
            _ => null,
        };
        return parts is null ? DefaultAlias(session) : TableAlias(session, parts);
    }

    /// <summary>The catalog ResolveTableIdentifierAsync resolves a table name against.</summary>
    private static string? TableAlias(SqlSession session, string[] parts)
    {
        if (parts.Length >= 3 && session.Catalogs.ContainsKey(parts[0])) return parts[0];
        if (session.HasCurrentCatalog) return session.CurrentCatalog;
        return DefaultAlias(session);
    }

    /// <summary>The catalog ResolveNamespaceTarget resolves a namespace against.</summary>
    private static string? NamespaceAlias(SqlSession session, string[] parts)
    {
        if (parts.Length >= 2 && session.Catalogs.ContainsKey(parts[0])) return parts[0];
        if (session.HasCurrentCatalog) return session.CurrentCatalog;
        return DefaultAlias(session);
    }

    private static string? DefaultAlias(SqlSession session) => session.Catalogs.Count == 1 ? session.Catalogs.Keys.First() : null;

    /// <summary>The table argument of a CALL, split as written, or null when it is not a nonblank string.</summary>
    private static string[]? CallTableParts(CallStatement call)
    {
        var table = call.Named.TryGetValue("table", out var named) ? named : call.Positional.Count > 0 ? call.Positional[0] : null;
        return table is { Kind: SqlCallValueKind.String, Text: { } text } && text.Trim().Length > 0
            ? text.Trim().Split('.').Select(part => part.Trim().Trim('`')).ToArray()
            : null;
    }

    /// <summary>Resolve a CALL's table argument. A name without a catalog uses the CALL's catalog, else the current one.</summary>
    private async Task<(SqlCatalog Catalog, string[] Parts)> CallTableAsync(CallStatement call)
    {
        var parts = CallTableParts(call)
            ?? throw SqlStatementException.Invalid($"Procedure {call.Procedure} requires a table name string");
        string? alias = call.Catalog ?? session.CurrentCatalog;
        if (alias is not null && !session.Catalogs.ContainsKey(parts[0])) return await ResolveCatalogAsync([alias, .. parts]);
        return await ResolveCatalogAsync(parts);
    }

    private async Task ExecuteAsync(SqlStatement statement, JsonObject request)
    {
        switch (statement)
        {
            case ClearCacheStatement:
                outcome.ClearCache = true;
                return;
            case RefreshTableStatement refresh:
                outcome.RefreshTables.Add(string.Join('.', refresh.Name));
                return;
            case UseStatement use:
                Use(use);
                return;
            case ShowCatalogsStatement:
                ShowCatalogs();
                return;
            case ShowNamespacesStatement show:
                await ShowNamespacesAsync(show);
                return;
            case ShowTablesStatement show:
                await ShowTablesAsync(show);
                return;
            case ShowViewsStatement:
                ShowViews();
                return;
            case ShowTablePropertiesStatement show:
                await ShowTablePropertiesAsync(show);
                return;
            case ShowPartitionsStatement show:
                await ShowPartitionsAsync(show);
                return;
            case ShowCreateTableStatement show:
                await ShowCreateTableAsync(show);
                return;
            case DescribeNamespaceStatement describe:
                await DescribeNamespaceAsync(describe);
                return;
            case DescribeTableStatement describe:
                await DescribeTableAsync(describe);
                return;
            case DropViewStatement drop:
                DropView(drop);
                return;
            case DropNamespaceStatement drop:
                await DropNamespaceAsync(drop);
                return;
            case DropTableStatement drop:
                await DropTableAsync(drop);
                return;
            case CreateNamespaceStatement create:
                await CreateNamespaceAsync(create);
                return;
            case CreateTableStatement create:
                await CreateTableAsync(create);
                return;
            case AlterRenameTableStatement rename:
                await RenameTableAsync(rename);
                return;
            case AlterWriteOrderStatement order:
                await WriteOrderAsync(order);
                return;
            case AlterRefStatement reference:
                await AlterRefAsync(reference);
                return;
            case AlterSchemaStatement or AlterPartitionStatement or AlterSetPropertiesStatement or AlterUnsetPropertiesStatement:
                await AlterTableAsync(statement);
                return;
            case TruncateTableStatement truncate:
                await TruncateAsync(truncate);
                return;
            case OptimizeStatement optimize:
            {
                var (catalog, parts) = await ResolveCatalogAsync(await ResolvePartsAsync(optimize.Table));
                await CompactAsync(catalog, parts);
                return;
            }
            case CallStatement call:
                await CallAsync(call);
                return;
            case DeleteStatement delete:
                await RowMutationAsync(delete.Table, "delete", delete.TargetAlias, delete.Predicate, null);
                return;
            case UpdateStatement update:
                await RowMutationAsync(update.Table, "update", update.TargetAlias, null, update.Assignments);
                return;
            case MergeStatement merge:
                await MergeAsync(merge, request);
                return;
            case InsertStatement insert:
                await InsertAsync(insert);
                return;
            default:
                throw SqlStatementException.Unsupported($"Unsupported SQL statement {statement.GetType().Name}");
        }
    }

    // ---- Operation identity ----------------------------------------------------------------

    /// <summary>
    /// The operation ID of the next commit. The first commit uses the client's ID, so a retried MERGE
    /// keeps its identity. Later commits derive deterministic IDs that the fence phase can reproduce.
    /// </summary>
    private string NextOperation() => DeriveOperation(operation, step++).ToString();

    internal static Guid DeriveOperation(Guid root, int index)
    {
        if (index == 0) return root;
        Span<byte> input = stackalloc byte[20];
        root.TryWriteBytes(input);
        BitConverter.TryWriteBytes(input[16..], index);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(input, hash);
        hash[6] = (byte)((hash[6] & 0x0F) | 0x80); // RFC 9562 version 8 (custom)
        hash[8] = (byte)((hash[8] & 0x3F) | 0x80);
        return new Guid(hash[..16]);
    }

    // ---- Catalog resolution ----------------------------------------------------------------

    /// <summary>Require a catalog this host may use. Worker plan requests stay inside the worker's environment.</summary>
    private SqlCatalog Use(string alias)
    {
        var catalog = session.Catalog(alias);
        if (workerPlan && !catalog.InWorkerEnvironment) throw new NeedsHostException(alias);
        return catalog;
    }

    /// <summary>Resolve written identifier parts to alias-qualified parts where the session can, as the client did.</summary>
    private async Task<string[]> ResolvePartsAsync(string[] parts)
    {
        if (parts.Any(part => part.Contains('.')))
            throw SqlStatementException.Invalid("Expected catalog.namespace.table with separate identifier components");
        if (parts.Length >= 3 && session.Catalogs.ContainsKey(parts[0])) return parts;
        if (session.HasCurrentCatalog)
        {
            string current = session.CurrentCatalog!;
            if (parts.Length == 2) return [current, parts[0], parts[1]];
            if (parts.Length == 1 && session.CurrentNamespace is { Length: > 0 } ns) return [current, .. ns, parts[0]];
            if (parts.Length >= 3)
            {
                try
                {
                    var (alias, resolved) = await ResolveTableIdentifierAsync(parts);
                    return [alias, .. resolved];
                }
                catch (SqlStatementException)
                {
                    return parts;
                }
            }
        }
        if (parts.Length >= 3) return parts;
        throw SqlStatementException.Invalid("Expected catalog.namespace.table with separate identifier components");
    }

    private async Task<(string Alias, string[] Parts)> ResolveTableIdentifierAsync(string[] parts)
    {
        if (parts.Length == 0 || parts.Any(part => part.Length == 0 || part.Contains('.')))
            throw SqlStatementException.Invalid("Expected catalog.namespace.table");
        if (parts.Length >= 3 && session.Catalogs.ContainsKey(parts[0])) return (parts[0], parts[1..]);
        if (session.HasCurrentCatalog)
        {
            string current = session.CurrentCatalog!;
            if (parts.Length == 1)
            {
                if (session.CurrentNamespace is { Length: > 0 } ns) return (current, [.. ns, parts[0]]);
                throw SqlStatementException.Invalid("Expected catalog.namespace.table");
            }
            if (parts.Length == 2) return (current, parts);
            if (!session.Catalogs.ContainsKey(parts[0]))
            {
                try
                {
                    if (await NamespaceExistsAsync(Use(current), parts[..^1])) return (current, parts);
                }
                catch (Exception error) when (error is not (NeedsHostException or OperationCanceledException))
                {
                }
            }
        }
        if (parts.Length < 3) throw SqlStatementException.Invalid("Expected catalog.namespace.table");
        throw SqlStatementException.Invalid($"Unknown catalog {SqlStatementLexer.Repr(parts[0])}");
    }

    private async Task<(SqlCatalog Catalog, string[] Parts)> ResolveCatalogAsync(string[] parts)
    {
        var (alias, resolved) = await ResolveTableIdentifierAsync(parts);
        return (Use(alias), resolved);
    }

    private (string Alias, string[] Namespace) ResolveNamespaceTarget(string[] parts)
    {
        if (parts.Length >= 2 && session.Catalogs.ContainsKey(parts[0])) return (parts[0], parts[1..]);
        if (session.HasCurrentCatalog) return (session.CurrentCatalog!, parts);
        if (session.Catalogs.Count == 1) return (session.Catalogs.Keys.First(), parts);
        throw SqlStatementException.Invalid("Specify catalog.namespace, e.g. CREATE NAMESPACE <catalog>.<namespace>");
    }

    private void RejectView(string[] identifier, string statement)
    {
        if (session.IsView(string.Join('.', identifier)))
            throw SqlStatementException.Unsupported($"{statement} cannot target a temporary view");
    }

    private static string Namespace(string[] parts) => string.Join('.', parts[..^1]);

    private static JsonArray Parts(IEnumerable<string> parts) => new(parts.Select(p => (JsonNode?)JsonValue.Create(p)).ToArray());

    private static bool RemoteWritesEnabled() =>
        Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REMOTE_CATALOG_WRITE") == "1";

    private static void RequireRemoteCatalogWrite(SqlCatalog catalog)
    {
        if (catalog.IsRemote && !RemoteWritesEnabled())
            throw SqlStatementException.Denied("Remote catalog DDL requires QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1");
    }

    // ---- Catalog reads ----------------------------------------------------------------------

    private JsonObject Request(string action, SqlCatalog catalog, IEnumerable<string>? identifier, JsonObject? settings = null)
    {
        var request = new JsonObject { ["version"] = 3, ["action"] = action, ["queryId"] = Guid.NewGuid().ToString(), ["options"] = new JsonObject() };
        foreach (var (key, value) in settings ?? catalog.ReadSettings()) request[key] = value?.DeepClone();
        if (identifier is not null) request["identifier"] = Parts(identifier);
        return request;
    }

    private async Task<string> TextAsync(JsonObject request) =>
        System.Text.Encoding.UTF8.GetString(await transport(Defaults(request), token)).TrimEnd('\r', '\n');

    private async Task<(Schema Schema, List<RecordBatch> Batches)> ArrowAsync(JsonObject request)
    {
        var bytes = await transport(Defaults(request), token);
        using var stream = new MemoryStream(bytes, writable: false);
        using var reader = new ArrowStreamReader(stream);
        var batches = new List<RecordBatch>();
        while (await reader.ReadNextRecordBatchAsync(token) is { } batch) batches.Add(batch);
        return (reader.Schema, batches);
    }

    private static JsonObject Defaults(JsonObject request)
    {
        request["version"] ??= 3;
        request["queryId"] ??= Guid.NewGuid().ToString();
        request["options"] ??= new JsonObject();
        return request;
    }

    private async Task<JsonNode?> InspectAsync(SqlCatalog catalog, IEnumerable<string> identifier, string view, JsonObject? selection = null)
    {
        var request = Request("icebergInspect", catalog, identifier);
        request["view"] = view;
        foreach (var (key, value) in selection ?? []) request[key] = value?.DeepClone();
        return JsonNode.Parse(await TextAsync(request));
    }

    private async Task<JsonObject> HeadAsync(SqlCatalog catalog, string[] parts) =>
        (await InspectAsync(catalog, parts, "table"))!.AsObject();

    private async Task<JsonObject> DescribeAsync(SqlCatalog catalog, string[] parts) =>
        (await InspectAsync(catalog, parts, "describe"))!.AsObject();

    private async Task<bool> TableExistsAsync(SqlCatalog catalog, string[] parts) =>
        (await InspectAsync(catalog, parts, "exists"))!.GetValue<bool>();

    private async Task<List<string>> ListTablesAsync(SqlCatalog catalog, string ns) =>
        (await InspectAsync(catalog, ns.Split('.'), "tables"))!.AsArray().Select(n => n!.GetValue<string>()).ToList();

    private async Task<List<string[]>> ListNamespacesAsync(SqlCatalog catalog, string[]? parent) =>
        (await InspectAsync(catalog, parent ?? [], "namespaces"))!.AsArray()
            .Select(ns => ns!.AsArray().Select(part => part!.GetValue<string>()).ToArray()).ToList();

    private async Task<bool> NamespaceExistsAsync(SqlCatalog catalog, string[] ns)
    {
        if (catalog.IsRemote) return (await RemoteCatalogAsync(catalog, "namespaceExists", ns))?.GetValue<bool>() ?? false;
        return (await InspectAsync(catalog, ns, "namespaceExists"))!.GetValue<bool>();
    }

    private async Task<bool> SafeNamespaceExistsAsync(SqlCatalog catalog, string[] ns)
    {
        try
        {
            return await NamespaceExistsAsync(catalog, ns);
        }
        catch (Exception error) when (error is not (NeedsHostException or OperationCanceledException))
        {
            return false;
        }
    }

    /// <summary>An icebergRemoteCatalog command. Writes carry the grants for the named namespaces.</summary>
    private async Task<JsonNode?> RemoteCatalogAsync(SqlCatalog catalog, string action, string[] identifier,
        string[]? writeNamespaces = null, JsonObject? extra = null)
    {
        if (!catalog.IsRemote)
            throw SqlStatementException.Unsupported($"{action} requires a remote REST, Glue, or S3 Tables catalog");
        JsonObject settings;
        if (writeNamespaces is not null)
        {
            settings = catalog.WriteSettings(writeNamespaces[0]);
            var grants = new List<string> { writeNamespaces[0] };
            foreach (var ns in writeNamespaces.Skip(1))
            {
                catalog.WriteSettings(ns);
                if (!grants.Contains(ns)) grants.Add(ns);
            }
            settings["writeNamespaces"] = Parts(grants);
        }
        else settings = catalog.ReadSettings();
        var request = Request("icebergRemoteCatalog", catalog, identifier, settings);
        request["catalogAction"] = action;
        foreach (var (key, value) in extra ?? []) request[key] = value?.DeepClone();
        return JsonNode.Parse(await TextAsync(request));
    }

    // ---- Commits ----------------------------------------------------------------------------

    private static readonly Dictionary<string, string> ReceiptKinds = new(StringComparer.Ordinal)
    {
        ["icebergWrite"] = "data", ["icebergWriteChecked"] = "data", ["icebergRowMutation"] = "data",
        ["icebergCreateEmpty"] = "data", ["icebergDelete"] = "delete",
        ["icebergEvolve"] = "schema", ["icebergPartition"] = "partition", ["icebergSortOrder"] = "sort",
        ["icebergProperties"] = "properties", ["icebergCompact"] = "compaction", ["icebergRef"] = "ref",
    };

    /// <summary>Submit one commit, then validate its receipt as the client did before trusting it.</summary>
    private async Task<JsonObject> CommitAsync(SqlCatalog catalog, JsonObject request, string[] invalidate)
    {
        string action = request["action"]!.GetValue<string>();
        string op = request["operationId"]!.GetValue<string>();
        outcome.Invalidate.Add(invalidate);
        if (prepareOnly) throw new PreparedCommitException(catalog.Alias, (JsonObject)request.DeepClone(), outcome.Invalidate.ToList());
        string text;
        try
        {
            text = await TextAsync(request);
        }
        catch (Exception error) when (action is "icebergCompact" or "icebergEvolve" or "icebergPartition" or "icebergSortOrder"
            && (error is StateLimitException or FormatException or JsonException or ArgumentException or KeyNotFoundException
                or NotSupportedException or InvalidDataException
                || (error is InvalidOperationException && error is not IcebergConflictException)))
        {
            throw SqlStatementException.Invalid(error.Message);
        }
        JsonObject receipt;
        try
        {
            receipt = JsonNode.Parse(text) as JsonObject ?? throw new InvalidDataException("Expected an Iceberg receipt object");
            SqlReceipt.Validate(request, receipt, op, ReceiptKinds.GetValueOrDefault(action));
        }
        catch (Exception error) when (error is InvalidDataException or JsonException or KeyNotFoundException
            or InvalidOperationException or FormatException)
        {
            await FenceAsync(catalog, request);
            throw new IcebergCommitUnknownException(Guid.Parse(op), error);
        }
        outcome.Receipts.Add((JsonObject)receipt.DeepClone());
        return receipt;
    }

    private static readonly HashSet<string> PreparedActions = new(StringComparer.Ordinal)
    {
        "icebergWrite", "icebergWriteChecked", "icebergRowMutation", "icebergDelete", "icebergReplaceTable",
        "icebergEvolve", "icebergPartition", "icebergProperties", "icebergSortOrder", "icebergRef",
    };

    /// <summary>
    /// Submit a commit that a worker prepared for this statement. The request must be one guarded commit
    /// on the statement's own target, under this statement's first operation ID; the handler enforces
    /// the namespace grant and every expected revision as for any client request.
    /// </summary>
    private async Task CommitPreparedAsync(SqlStatement statement, JsonObject prepared)
    {
        if (!Preparable(statement)) throw new ArgumentException("This statement cannot use a prepared commit.");
        var request = prepared["request"] as JsonObject ?? throw new ArgumentException("Missing prepared request.");
        string action = request["action"]?.GetValue<string>() ?? "";
        if (!PreparedActions.Contains(action)) throw new ArgumentException($"A prepared commit cannot run '{action}'.");
        if (request["operationId"]?.GetValue<string>() != DeriveOperation(operation, 0).ToString())
            throw new ArgumentException("A prepared commit must use the statement's operation ID.");
        var target = PreparedTarget(statement);
        var (catalog, parts) = await ResolveCatalogAsync(await ResolvePartsAsync(target));
        var identifier = request["identifier"]?.AsArray().Select(n => n!.GetValue<string>()).ToArray();
        if (identifier is null || !identifier.SequenceEqual(parts, StringComparer.Ordinal))
            throw new ArgumentException("A prepared commit must target the statement's table.");
        // Recheck the grant and remote creation switch in this host's environment, not the worker's.
        string ns = Namespace(parts);
        if (statement is MergeStatement || (catalog.IsRemote && statement is UpdateStatement)) catalog.MergeWriteSettings(ns);
        else catalog.WriteSettings(ns);
        if (statement is CreateTableStatement && catalog.IsRemote && !RemoteWritesEnabled())
            throw SqlStatementException.Denied("Remote writes require a pre-existing table");
        // A worker runs each action in its own spill subdirectory and removes it afterwards, so a commit
        // that carried session options gets this host's copy, as the earlier client sent them.
        if (request["options"] is JsonObject { Count: > 0 }) request["options"] = session.Options.DeepClone();
        step = 1;
        await CommitAsync(catalog, request, parts);
    }

    private static string[] PreparedTarget(SqlStatement statement) => statement switch
    {
        InsertStatement s => s.Table, DeleteStatement s => s.Table, UpdateStatement s => s.Table, MergeStatement s => s.Table,
        AlterSchemaStatement s => s.Table, AlterPartitionStatement s => s.Table, AlterSetPropertiesStatement s => s.Table,
        AlterUnsetPropertiesStatement s => s.Table, AlterWriteOrderStatement s => s.Table, AlterRefStatement s => s.Table,
        CreateTableStatement s => s.Table,
        _ => throw new ArgumentException("This statement cannot use a prepared commit."),
    };

    /// <summary>Fence a local operation so a late publication cannot land. Remote catalogs recover through their journal.</summary>
    private async Task FenceAsync(SqlCatalog catalog, JsonObject request)
    {
        if (catalog.IsRemote || request["writeNamespaces"] is null) return;
        var fence = new JsonObject
        {
            ["version"] = 3, ["action"] = "icebergFence", ["queryId"] = Guid.NewGuid().ToString(), ["options"] = new JsonObject(),
            ["root"] = request["root"]?.DeepClone(), ["catalog"] = request["catalog"]?.DeepClone(),
            ["writeNamespaces"] = request["writeNamespaces"]?.DeepClone(), ["identifier"] = request["identifier"]?.DeepClone(),
            ["operationId"] = request["operationId"]?.DeepClone(),
        };
        try
        {
            await TextAsync(fence);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            // The original outcome remains unknown even if the catalog itself cannot be reached.
        }
    }

    /// <summary>After a host failure, fence each operation ID the statement could have used on its local target.</summary>
    private async Task FenceAsync(SqlStatement statement)
    {
        if (!Reconcilable(statement)) return;
        SqlCatalog catalog;
        string[] parts;
        try
        {
            (catalog, parts) = statement is CallStatement call
                ? await CallTableAsync(call)
                : await ResolveCatalogAsync(await ResolvePartsAsync(OperationTarget(statement)!));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return;
        }
        if (catalog.IsRemote) return;
        JsonObject settings;
        try
        {
            settings = catalog.WriteSettings(Namespace(parts));
        }
        catch (SqlStatementException)
        {
            return;
        }
        int steps = statement is CreateTableStatement ? 2 : 1;
        for (int i = 0; i < steps; i++)
        {
            var request = Request("icebergFence", catalog, parts, settings);
            request["operationId"] = DeriveOperation(operation, i).ToString();
            await FenceAsync(catalog, request);
        }
    }

    // ---- Results ----------------------------------------------------------------------------

    private void Result(params (string Name, IArrowArray Values)[] columns)
    {
        var fields = columns.Select(c => new Field(c.Name, c.Values.Data.DataType, true)).ToList();
        int length = columns.Length == 0 ? 0 : columns[0].Values.Length;
        using var batch = new RecordBatch(new Schema(fields, null), columns.Select(c => c.Values), length);
        ResultBatches(batch.Schema, [batch]);
    }

    private void ResultBatches(Schema schema, IEnumerable<RecordBatch> batches)
    {
        using var stream = new MemoryStream();
        using (var writer = new ArrowStreamWriter(stream, schema, leaveOpen: true))
        {
            writer.WriteStart();
            foreach (var batch in batches) writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        outcome.Arrow = stream.ToArray();
    }

    private static StringArray Strings(IEnumerable<string?> values)
    {
        var builder = new StringArray.Builder();
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull();
            else builder.Append(value);
        }
        return builder.Build();
    }

    private static Int64Array Longs(IEnumerable<long?> values)
    {
        var builder = new Int64Array.Builder();
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull();
            else builder.Append(value.Value);
        }
        return builder.Build();
    }

    private static BooleanArray Booleans(IEnumerable<bool> values)
    {
        var builder = new BooleanArray.Builder();
        foreach (var value in values) builder.Append(value);
        return builder.Build();
    }
}

/// <summary>What the client must apply after a statement: a result, session changes and cache maintenance.</summary>
internal sealed class SqlStatementOutcome
{
    public byte[]? Arrow;
    public bool SessionChanged;
    public string? CurrentCatalog;
    public string[]? CurrentNamespace;
    public bool ClearCache;
    public readonly List<string> DropViews = [];
    public readonly List<string> RefreshTables = [];
    public readonly List<string[]> Invalidate = [];
    /// <summary>Validated commit receipts, in commit order, for recovery tooling and diagnostics.</summary>
    public readonly List<JsonObject> Receipts = [];

    public string ToJson()
    {
        var json = new JsonObject { ["kind"] = "done" };
        if (Arrow is not null) json["result"] = Convert.ToBase64String(Arrow);
        if (SessionChanged)
        {
            json["session"] = new JsonObject
            {
                ["currentCatalog"] = CurrentCatalog,
                ["currentNamespace"] = CurrentNamespace is null ? null
                    : new JsonArray(CurrentNamespace.Select(p => (JsonNode?)JsonValue.Create(p)).ToArray()),
            };
        }
        if (ClearCache) json["clearCache"] = true;
        if (DropViews.Count > 0) json["dropViews"] = new JsonArray(DropViews.Select(v => (JsonNode?)JsonValue.Create(v)).ToArray());
        if (RefreshTables.Count > 0)
            json["refreshTables"] = new JsonArray(RefreshTables.Select(v => (JsonNode?)JsonValue.Create(v)).ToArray());
        if (Receipts.Count > 0) json["receipts"] = new JsonArray(Receipts.Select(r => (JsonNode?)r.DeepClone()).ToArray());
        if (Invalidate.Count > 0)
        {
            json["invalidateTables"] = new JsonArray(Invalidate.Select(parts =>
                (JsonNode?)new JsonArray(parts.Select(p => (JsonNode?)JsonValue.Create(p)).ToArray())).ToArray());
        }
        return json.ToJsonString();
    }
}
