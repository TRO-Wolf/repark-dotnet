using System.Collections.Concurrent;
using Apache.Arrow.Ipc;
using Google.Protobuf;
using Grpc.Core;
using System.Text.Json;
using Spark.Connect;

namespace RePark.Connect;

/// <summary>Loopback-only Spark Connect endpoint over server-mounted Parquet and Iceberg catalogs (read-only by default).</summary>
internal sealed class ConnectService(
    IReadOnlyDictionary<string, string> tables,
    IReadOnlyDictionary<string, string>? icebergCatalogs = null,
    IReadOnlyDictionary<string, JsonElement>? remoteIcebergCatalogs = null,
    IReadOnlySet<string>? writableIcebergCatalogs = null,
    EngineOptions? engineOptions = null) : SparkConnectService.SparkConnectServiceBase
{
    private readonly EngineOptions options = engineOptions ?? new EngineOptions(BatchSize: 2048);
    internal static readonly object Principal = new();
    private const int SessionLimit = 64;
    private const int IdentityLimit = 1024;
    private const int ViewLimit = 64;
    private const long IdleMilliseconds = 900_000;
    private static readonly TimeSpan QueryTimeout = TimeSpan.FromMinutes(2);
    private static readonly IReadOnlyDictionary<string, string> EmptyCatalogs = new Dictionary<string, string>(StringComparer.Ordinal);
    private static readonly IReadOnlyDictionary<string, JsonElement> EmptyRemoteCatalogs = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
    private static readonly IReadOnlySet<string> EmptyWritableCatalogs = new HashSet<string>(StringComparer.Ordinal);
    private readonly IReadOnlyDictionary<string, string> localIceberg = icebergCatalogs ?? EmptyCatalogs;
    private readonly IReadOnlyDictionary<string, JsonElement> remoteIceberg = remoteIcebergCatalogs ?? EmptyRemoteCatalogs;
    private readonly IReadOnlySet<string> writableIceberg = writableIcebergCatalogs ?? EmptyWritableCatalogs;
    private readonly object sessionLock = new();
    private readonly Dictionary<(int Principal, Guid Id), Session> sessions = new();
    private readonly Dictionary<(int Principal, Guid Id), (string ServerId, long Expires)> released = new();
    private readonly SemaphoreSlim slots = new(4);

    internal static bool IsValidCatalogAlias(string alias) =>
        alias.Length is >= 1 and <= 64 &&
        (char.IsAsciiLetter(alias[0]) || alias[0] == '_') &&
        alias.All(c => char.IsAsciiLetterOrDigit(c) || c == '_');

    private sealed class Session
    {
        public readonly string Id = Guid.NewGuid().ToString();
        public readonly ConcurrentDictionary<string, Operation> Running = new(StringComparer.OrdinalIgnoreCase);
        public readonly Dictionary<string, ConnectPlan.SavedView> Views = new(StringComparer.Ordinal);
        public readonly object ViewLock = new();
        public readonly CancellationTokenSource Lifetime = new();
        public long LastUsed = Environment.TickCount64;
    }

    private sealed class Operation(CancellationTokenSource cancellation)
    {
        public readonly TaskCompletionSource Finished = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool Cancel()
        {
            try { cancellation.Cancel(); }
            catch (ObjectDisposedException) { return false; }
            return true;
        }
    }

    private static RpcException Error(StatusCode code, string message) => new(new Status(code, message));

    private static (int Principal, Guid Id) Key(ServerCallContext context, string id)
    {
        if (context.GetHttpContext().Items[Principal] is not int principal)
            throw Error(StatusCode.Unauthenticated, "A Connect access token is required.");
        if (!Guid.TryParseExact(id, "D", out Guid parsed) || parsed == Guid.Empty)
            throw Error(StatusCode.InvalidArgument, "Invalid session ID.");
        return (principal, parsed);
    }

    private void Expire(long now)
    {
        foreach (var (key, session) in sessions.ToArray())
            if (now - session.LastUsed > IdleMilliseconds && session.Running.IsEmpty)
                sessions.Remove(key);
        foreach (var (key, entry) in released.ToArray())
            if (entry.Expires <= now) released.Remove(key);
    }

    private Session Get(ServerCallContext context, string id, string observed, bool create = true)
    {
        var key = Key(context, id);
        lock (sessionLock)
        {
            long now = Environment.TickCount64;
            Expire(now);
            if (!sessions.TryGetValue(key, out var session))
            {
                if (!create || observed.Length > 0 || released.ContainsKey(key))
                    throw Error(StatusCode.NotFound, "Session is unavailable.");
                if (sessions.Count >= SessionLimit || sessions.Count + released.Count >= IdentityLimit)
                    throw Error(StatusCode.ResourceExhausted, "Session limit reached.");
                sessions.Add(key, session = new Session());
            }
            if (observed.Length > 0 && observed != session.Id)
                throw Error(StatusCode.FailedPrecondition, "Session identity mismatch.");
            session.LastUsed = now;
            return session;
        }
    }

    private void Admit(ServerCallContext context)
    {
        context.CancellationToken.ThrowIfCancellationRequested();
        if (!slots.Wait(0)) throw Error(StatusCode.ResourceExhausted, "Connect query concurrency limit reached.");
    }

    private void Register(ServerCallContext context, string sessionId, Session session, string id, Operation operation)
    {
        var key = Key(context, sessionId);
        lock (sessionLock)
        {
            if (!sessions.TryGetValue(key, out var active) || !ReferenceEquals(active, session))
                throw Error(StatusCode.NotFound, "Session is unavailable.");
            if (!session.Running.TryAdd(id, operation))
                throw Error(StatusCode.AlreadyExists, "Operation already running.");
        }
    }

    private static RpcException Translate(Exception error, CancellationToken timeout, ServerCallContext context) => error switch
    {
        RpcException rpc => rpc,
        OperationCanceledException when timeout.IsCancellationRequested ||
            context.Deadline <= DateTime.UtcNow => Error(StatusCode.DeadlineExceeded, "Connect query exceeded its deadline."),
        OperationCanceledException => Error(StatusCode.Cancelled, "Connect query cancelled."),
        StateLimitException => Error(StatusCode.ResourceExhausted, "Connect query exceeded its execution limits."),
        OverflowException => Error(StatusCode.OutOfRange, "Connect query produced a numeric overflow."),
        InvalidDataException => Error(StatusCode.DataLoss, "Connect could not read the mounted table."),
        IOException or UnauthorizedAccessException => Error(StatusCode.Unavailable, "A mounted table is unavailable."),
        NotSupportedException => Error(StatusCode.Unimplemented, "The query requires an unsupported operation."),
        ArgumentException or FormatException or JsonException or InvalidOperationException or KeyNotFoundException =>
            Error(StatusCode.InvalidArgument, "Invalid Connect query."),
        _ => Error(StatusCode.Internal, "Connect execution failed.")
    };

    private Dictionary<string, ConnectPlan.SavedView> SnapshotViews(Session session)
    {
        lock (session.ViewLock) return new(session.Views, StringComparer.Ordinal);
    }

    private ConnectPlan CreatePlanner(Session session, CancellationToken token, Func<string, bool>? dropView = null) =>
        new(tables, SnapshotViews(session), localIceberg, remoteIceberg, options, token, dropView);

    private ConnectPlan.Query Bind(Session session, Spark.Connect.Relation input, CancellationToken token,
        bool execute = false)
    {
        token.ThrowIfCancellationRequested();
        Func<string, bool>? dropView = execute
            ? name => { lock (session.ViewLock) return session.Views.Remove(name); }
            : null;
        var result = CreatePlanner(session, token, dropView).Bind(input);
        token.ThrowIfCancellationRequested();
        return result;
    }

    private ConnectPlan.SavedView CaptureView(Session session, Spark.Connect.Relation input, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var view = CreatePlanner(session, token).CaptureView(input);
        token.ThrowIfCancellationRequested();
        return view;
    }

    public override Task<AnalyzePlanResponse> AnalyzePlan(AnalyzePlanRequest request, ServerCallContext context)
    {
        using var timeout = new CancellationTokenSource(QueryTimeout);
        try
        {
            Admit(context);
            try
            {
                var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId);
                using var cancel = CancellationTokenSource.CreateLinkedTokenSource(
                    context.CancellationToken, timeout.Token, session.Lifetime.Token);
                var response = new AnalyzePlanResponse { SessionId = request.SessionId, ServerSideSessionId = session.Id };
                if (request.SparkVersion != null)
                    response.SparkVersion = new() { Version = "4.3.0" };
                else if (request.Schema?.Plan?.Root is { } root)
                    response.Schema = new() { Schema_ = ConnectPlan.Schema(Bind(session, root, cancel.Token).Schema) };
                else if (request.Explain?.Plan?.Root is { } query)
                    response.Explain = new() { ExplainString = CreatePlanner(session, cancel.Token).Explain(query) };
                else if (request.IsStreaming?.Plan?.Root is { } streamingCheck)
                {
                    Bind(session, streamingCheck, cancel.Token);
                    response.IsStreaming = new() { IsStreaming_ = false };
                }
                else if (request.DdlParse is { } ddlParse)
                    response.DdlParse = new() { Parsed = ConnectPlan.ParseDdlToConnectType(ddlParse.DdlString) };
                else throw ConnectPlan.Unsupported(request.AnalyzeCase.ToString());
                cancel.Token.ThrowIfCancellationRequested();
                return Task.FromResult(response);
            }
            finally { slots.Release(); }
        }
        catch (Exception error) { throw Translate(error, timeout.Token, context); }
    }

    public override async Task ExecutePlan(ExecutePlanRequest request, IServerStreamWriter<ExecutePlanResponse> output,
        ServerCallContext context)
    {
        using var timeout = new CancellationTokenSource(QueryTimeout);
        try
        {
            Admit(context);
            Operation? operation = null;
            try
            {
                var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId);
                string id = request.HasOperationId ? request.OperationId : Guid.NewGuid().ToString();
                if (!Guid.TryParseExact(id, "D", out var parsed) || parsed == Guid.Empty)
                    throw Error(StatusCode.InvalidArgument, "Invalid operation ID.");
                using var cancel = CancellationTokenSource.CreateLinkedTokenSource(
                    context.CancellationToken, timeout.Token, session.Lifetime.Token);
                operation = new Operation(cancel);
                Register(context, request.SessionId, session, id, operation);
                try { await Execute(request, output, session, id, cancel.Token); }
                finally { session.Running.TryRemove(id, out _); }
            }
            finally
            {
                slots.Release();
                operation?.Finished.TrySetResult();
            }
        }
        catch (Exception error) { throw Translate(error, timeout.Token, context); }
    }

    private async Task Execute(ExecutePlanRequest request, IServerStreamWriter<ExecutePlanResponse> output, Session session,
        string id, CancellationToken token)
    {
        // Cancelling a partially written HTTP/2 message resets the stream and
        // hides the gRPC cancellation status. Finish the in-flight frame first,
        // with a bounded grace period if a client stops consuming altogether.
        using var writeAbort = new CancellationTokenSource();
        using var cancelWrite = token.Register(() => writeAbort.CancelAfter(TimeSpan.FromSeconds(3)));
        async Task Send(ExecutePlanResponse value)
        {
            token.ThrowIfCancellationRequested();
            await output.WriteAsync(value, writeAbort.Token);
            token.ThrowIfCancellationRequested();
        }

        ExecutePlanResponse Response() => new()
        {
            SessionId = request.SessionId, ServerSideSessionId = session.Id, OperationId = id,
            ResponseId = Guid.NewGuid().ToString()
        };
        if (request.Plan?.Command?.CreateDataframeView is { } view)
        {
            if (view.IsGlobal) throw ConnectPlan.Unsupported("global temp views");
            if (view.Name.Length is 0 or > 128 || view.Name.Contains('.') ||
                view.Name.Any(c => char.IsControl(c) || char.IsWhiteSpace(c)))
                throw Error(StatusCode.InvalidArgument, "Invalid temporary view name.");
            if (view.Input is null) throw Error(StatusCode.InvalidArgument, "A view input relation is required.");
            var captured = CaptureView(session, view.Input, token);
            lock (session.ViewLock)
            {
                bool exists = session.Views.ContainsKey(view.Name);
                if (exists && !view.Replace)
                    throw Error(StatusCode.AlreadyExists, $"Temporary view '{view.Name}' already exists.");
                if (!exists && session.Views.Count >= ViewLimit)
                    throw Error(StatusCode.ResourceExhausted, "Session temporary view limit reached.");
                session.Views[view.Name] = captured;
            }
        }
        else if (request.Plan?.Command?.SqlCommand is { } sqlCommand)
        {
#pragma warning disable CS0612
            if (sqlCommand.Sql.Length != 0 || sqlCommand.Input is not { Sql: not null } sql)
                throw ConnectPlan.Unsupported("legacy SQL command");
            string rawQuery = ConnectPlan.BindSqlParameters(sql.Sql, sqlCommand);
#pragma warning restore CS0612
            if (ConnectIcebergDml.IsStatement(rawQuery))
            {
                var statementResult = await ConnectIcebergDml.ExecuteAsync(
                    rawQuery,
                    localIceberg,
                    remoteIceberg,
                    writableIceberg,
                    options,
                    (query, rewrite) => CreatePlanner(session, token).BindSqlForDml(query, rewrite),
                    token);
                var dmlResult = Response();
                dmlResult.SqlCommandResult = new()
                {
                    Relation = statementResult ?? new Spark.Connect.Relation
                    {
                        Sql = new SQL { Query = "SELECT 1 WHERE FALSE" }
                    }
                };
                await Send(dmlResult);
            }
            else
            {
                var boundSql = new Spark.Connect.Relation { Sql = new SQL { Query = rawQuery } };
                Bind(session, boundSql, token);
                var command = Response();
                command.SqlCommandResult = new() { Relation = boundSql };
                await Send(command);
            }
        }
        else if (request.Plan?.Root is { } root)
        {
            var bound = Bind(session, root, token, execute: true);
            var header = Response();
            header.Schema = ConnectPlan.Schema(bound.Schema);
            await Send(header);
            long offset = 0;
            foreach (var resultBatch in bound.Relation.Read(token).DefaultIfEmpty())
            {
                using var batch = resultBatch ?? bound.Relation.EmptyBatch();
                using var bytes = new ResultBuffer();
                using (var writer = new ArrowStreamWriter(bytes, bound.Schema, leaveOpen: true))
                {
                    await writer.WriteRecordBatchAsync(batch, token);
                    await writer.WriteEndAsync(token);
                }
                var response = Response();
                response.ArrowBatch = new()
                {
                    RowCount = batch.Length, StartOffset = offset,
                    Data = ByteString.CopyFrom(bytes.GetBuffer(), 0, checked((int)bytes.Length))
                };
                await Send(response);
                offset += batch.Length;
            }
        }
        else throw ConnectPlan.Unsupported("command or compressed plan");
        var end = Response();
        end.ResultComplete = new();
        await Send(end);
    }

    private static readonly Dictionary<string, string> Settings = new()
    {
        ["spark.sql.session.timeZone"] = "UTC",
        ["spark.sql.ansi.enabled"] = "true",
        ["spark.sql.caseSensitive"] = "true",
        ["spark.sql.timestampType"] = "TIMESTAMP_LTZ",
        ["spark.sql.execution.arrow.useLargeVarTypes"] = "false",
        ["spark.sql.session.localRelationCacheThreshold"] = "67108864",
        ["spark.sql.session.localRelationSizeLimit"] = "4194304",
        ["spark.sql.session.localRelationChunkSizeRows"] = "1000000",
        ["spark.sql.session.localRelationChunkSizeBytes"] = "4194304",
        ["spark.sql.session.localRelationBatchOfChunksSizeBytes"] = "4194304",
        ["spark.sql.execution.pandas.convertToArrowArraySafely"] = "false",
        ["spark.sql.execution.pandas.inferPandasDictAsMap"] = "false",
        ["spark.sql.pyspark.inferNestedDictAsStruct.enabled"] = "false",
        ["spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled"] = "false",
        ["spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled"] = "false"
    };

    public override Task<ConfigResponse> Config(ConfigRequest request, ServerCallContext context)
    {
        var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId);
        var response = new ConfigResponse { SessionId = request.SessionId, ServerSideSessionId = session.Id };
        var op = request.Operation ?? throw Error(StatusCode.InvalidArgument, "A configuration operation is required.");
        void Add(string key, string? value)
        {
            var pair = new KeyValue { Key = key };
            if (value != null) pair.Value = value;
            response.Pairs.Add(pair);
        }
        if (op.GetAll != null)
        {
            foreach (var (key, value) in Settings)
                if (key.StartsWith(op.GetAll.Prefix, StringComparison.Ordinal)) Add(key, value);
        }
        else if (op.Get != null || op.GetOption != null)
        {
            foreach (var key in op.Get?.Keys ?? op.GetOption.Keys) Add(key, Settings.GetValueOrDefault(key));
        }
        else if (op.GetWithDefault != null)
        {
            foreach (var p in op.GetWithDefault.Pairs) Add(p.Key, Settings.GetValueOrDefault(p.Key, p.Value));
        }
        else if (op.Set != null)
        {
            foreach (var p in op.Set.Pairs)
                if (p.Key != "spark.app.name" && Settings.GetValueOrDefault(p.Key) != p.Value)
                    throw ConnectPlan.Unsupported($"runtime setting {p.Key}");
        }
        else if (op.IsModifiable != null)
        {
            foreach (var key in op.IsModifiable.Keys) Add(key, "false");
        }
        else throw ConnectPlan.Unsupported("config");
        return Task.FromResult(response);
    }

    public override Task<InterruptResponse> Interrupt(InterruptRequest request, ServerCallContext context)
    {
        var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId, create: false);
        var response = new InterruptResponse { SessionId = request.SessionId, ServerSideSessionId = session.Id };
        if ((int)request.InterruptType is not (1 or 3)) throw ConnectPlan.Unsupported("interrupt by tag");
        foreach (var (id, operation) in session.Running)
        {
            if ((int)request.InterruptType == 3 && !string.Equals(request.OperationId, id, StringComparison.OrdinalIgnoreCase))
                continue;
            if (operation.Cancel()) response.InterruptedIds.Add(id);
        }
        return Task.FromResult(response);
    }

    public override async Task<ReleaseExecuteResponse> ReleaseExecute(ReleaseExecuteRequest request, ServerCallContext context)
    {
        var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId, create: false);
        var response = new ReleaseExecuteResponse { SessionId = request.SessionId, ServerSideSessionId = session.Id };
        if (session.Running.TryGetValue(request.OperationId, out var operation))
        {
            response.OperationId = request.OperationId;
            if (request.ReleaseAll is not null)
            {
                operation.Cancel();
                await operation.Finished.Task.WaitAsync(context.CancellationToken);
            }
        }
        return response;
    }

    public override async Task<ReleaseSessionResponse> ReleaseSession(ReleaseSessionRequest request, ServerCallContext context)
    {
        var key = Key(context, request.SessionId);
        Session? session;
        string id;
        lock (sessionLock)
        {
            long now = Environment.TickCount64;
            Expire(now);
            if (sessions.Remove(key, out session))
            {
                id = session.Id;
                if (!request.AllowReconnect) released.Add(key, (id, now + IdleMilliseconds));
            }
            else if (released.TryGetValue(key, out var entry)) id = entry.ServerId;
            else throw Error(StatusCode.NotFound, "Session is unavailable.");
        }
        if (session is not null)
        {
            session.Lifetime.Cancel();
            await Task.WhenAll(session.Running.Values.Select(operation => operation.Finished.Task))
                .WaitAsync(context.CancellationToken);
        }
        return new ReleaseSessionResponse { SessionId = request.SessionId, ServerSideSessionId = id };
    }
}
