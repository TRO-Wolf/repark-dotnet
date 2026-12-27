using System.Collections.Concurrent;
using Apache.Arrow.Ipc;
using Google.Protobuf;
using Grpc.Core;
using System.Text.Json;
using Spark.Connect;

namespace RePark.Connect;

/// <summary>Spark Connect endpoint over server-mounted Parquet and Iceberg catalogs (loopback plaintext or TLS, fail-closed RBAC).</summary>
internal sealed class ConnectService : SparkConnectService.SparkConnectServiceBase
{
    private readonly ConnectAccessPolicy policy;
    private readonly EngineOptions options;
    internal static readonly object Principal = new();
    private const int SessionLimit = 64;
    private const int IdentityLimit = 1024;
    private const int ViewLimit = 64;
    private const int MaxTagsPerOperation = 32;
    private const int MaxTagLength = 128;
    private const int MaxReattachPerSession = 16;
    private const int MaxConcurrentSlots = 4;
    private const int MaxConcurrentReattachProducers = 2;
    internal const long MaxReattachBufferBytes = 16L << 20;
    private const long IdleMilliseconds = 900_000;
    private const long DetachedReattachIdleMilliseconds = 60_000;
    private static readonly TimeSpan QueryTimeout = TimeSpan.FromMinutes(2);
    private readonly object sessionLock = new();
    private readonly Dictionary<(int Principal, Guid Id), Session> sessions = new();
    private readonly Dictionary<(int Principal, Guid Id), (string ServerId, long Expires)> released = new();
    private readonly SemaphoreSlim slots = new(MaxConcurrentSlots);
    private readonly SemaphoreSlim reattachSlots = new(MaxConcurrentReattachProducers);
    private readonly ReattachBudget reattachBudget;

    internal ConnectService(ConnectAccessPolicy policy, EngineOptions? engineOptions = null)
    {
        this.policy = policy;
        options = engineOptions ?? new EngineOptions(BatchSize: 2048);
        reattachBudget = new ReattachBudget(Math.Max(MaxReattachBufferBytes, options.MaxMemoryBytes / 2));
    }

    internal ConnectService(
        IReadOnlyDictionary<string, string> tables,
        IReadOnlyDictionary<string, string>? icebergCatalogs = null,
        IReadOnlyDictionary<string, JsonElement>? remoteIcebergCatalogs = null,
        IReadOnlySet<string>? writableIcebergCatalogs = null,
        EngineOptions? engineOptions = null,
        int principalCount = 32)
        : this(
            ConnectAccessPolicy.CreateDefault(
                principalCount,
                tables,
                icebergCatalogs ?? new Dictionary<string, string>(StringComparer.Ordinal),
                remoteIcebergCatalogs ?? new Dictionary<string, JsonElement>(StringComparer.Ordinal),
                writableIcebergCatalogs ?? new HashSet<string>(StringComparer.Ordinal)),
            engineOptions)
    {
    }

    internal static bool IsValidCatalogAlias(string alias) =>
        alias.Length is >= 1 and <= 64 &&
        (char.IsAsciiLetter(alias[0]) || alias[0] == '_') &&
        alias.All(c => char.IsAsciiLetterOrDigit(c) || c == '_');

    internal static HashSet<string> ValidateTags(IEnumerable<string> rawTags)
    {
        var tags = new HashSet<string>(StringComparer.Ordinal);
        foreach (string tag in rawTags)
        {
            if (string.IsNullOrEmpty(tag) || tag.Length > MaxTagLength || tag.Contains(',') || tag.Any(char.IsControl))
                throw Error(StatusCode.InvalidArgument, "Invalid operation tag.");
            tags.Add(tag);
            if (tags.Count > MaxTagsPerOperation)
                throw Error(StatusCode.InvalidArgument, "Too many operation tags.");
        }
        return tags;
    }

    private sealed class Session
    {
        public readonly string Id = Guid.NewGuid().ToString();
        public readonly ConcurrentDictionary<string, Operation> Running = new(StringComparer.OrdinalIgnoreCase);
        public readonly ConcurrentDictionary<string, ReattachableExecution> Reattachable = new(StringComparer.OrdinalIgnoreCase);
        public readonly Dictionary<string, ConnectPlan.SavedView> Views = new(StringComparer.Ordinal);
        public readonly object ViewLock = new();
        public readonly CancellationTokenSource Lifetime = new();
        public long LastUsed = Environment.TickCount64;
    }

    internal sealed class Operation(CancellationTokenSource cancellation, HashSet<string> tags)
    {
        public readonly TaskCompletionSource Finished = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly HashSet<string> Tags = tags;

        public bool HasTag(string tag) => Tags.Contains(tag);

        public bool Cancel()
        {
            try { cancellation.Cancel(); }
            catch (ObjectDisposedException) { return false; }
            return true;
        }
    }

    internal sealed class ReattachBudget(long maxBytes)
    {
        private readonly object gate = new();
        private long usedBytes;
        private TaskCompletionSource spaceReady = NewSignal();

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool TryReserve(long bytes, out Task? waitTask)
        {
            if (bytes > maxBytes)
                throw new StateLimitException("Connect reattach response exceeds global reattach buffer budget.");
            lock (gate)
            {
                if (usedBytes + bytes <= maxBytes)
                {
                    usedBytes += bytes;
                    waitTask = null;
                    return true;
                }
                if (spaceReady.Task.IsCompleted) spaceReady = NewSignal();
                waitTask = spaceReady.Task;
                return false;
            }
        }

        public void Release(long bytes)
        {
            if (bytes <= 0) return;
            lock (gate)
            {
                usedBytes = Math.Max(0L, usedBytes - bytes);
                spaceReady.TrySetResult();
            }
        }
    }

    internal sealed class ReattachableExecution(Operation operation, ReattachBudget budget, long maxBufferBytes = MaxReattachBufferBytes)
    {
        private readonly object gate = new();
        private readonly List<(ExecutePlanResponse Response, long Size)> buffer = [];
        private long bufferedBytes;
        private long releasedCount;
        private string? lastReleasedResponseId;
        private bool producerDone;
        private Exception? terminalError;
        private TaskCompletionSource dataReady = NewSignal();
        private TaskCompletionSource spaceReady = NewSignal();
        private CancellationTokenSource? activeConsumer;
        private long detachedAtTick = Environment.TickCount64;

        public Operation Operation { get; } = operation;

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool IsDetachedIdle(long now, long idleMs)
        {
            lock (gate)
                return activeConsumer is null && detachedAtTick > 0 && now - detachedAtTick > idleMs;
        }

        public async Task PublishAsync(ExecutePlanResponse response, CancellationToken token)
        {
            long size = Math.Max(64L, response.CalculateSize());
            if (size > maxBufferBytes)
                throw new StateLimitException("Connect reattach response exceeds per-operation buffer limit.");
            while (true)
            {
                Task? waitSpace = null;
                lock (gate)
                {
                    if (producerDone) return;
                    if (bufferedBytes + size <= maxBufferBytes)
                    {
                        if (budget.TryReserve(size, out waitSpace))
                        {
                            buffer.Add((response, size));
                            bufferedBytes += size;
                            dataReady.TrySetResult();
                            return;
                        }
                    }
                    else
                    {
                        if (spaceReady.Task.IsCompleted) spaceReady = NewSignal();
                        waitSpace = spaceReady.Task;
                    }
                }
                await waitSpace!.WaitAsync(token);
            }
        }

        public void Complete(Exception? error = null)
        {
            lock (gate)
            {
                if (producerDone) return;
                producerDone = true;
                terminalError = error;
                dataReady.TrySetResult();
                spaceReady.TrySetResult();
            }
        }

        public bool ReleaseUntil(string responseId, out bool canRemove)
        {
            if (string.IsNullOrEmpty(responseId))
                throw Error(StatusCode.InvalidArgument, "ReleaseUntil requires a non-empty response ID.");
            long freed = 0;
            bool matched;
            lock (gate)
            {
                if (string.Equals(lastReleasedResponseId, responseId, StringComparison.Ordinal))
                {
                    matched = true;
                    canRemove = producerDone && buffer.Count == 0 && terminalError is null;
                }
                else
                {
                    int idx = buffer.FindIndex(item => string.Equals(item.Response.ResponseId, responseId, StringComparison.Ordinal));
                    if (idx < 0)
                    {
                        matched = false;
                        canRemove = false;
                    }
                    else
                    {
                        for (int i = 0; i <= idx; i++) freed += buffer[i].Size;
                        buffer.RemoveRange(0, idx + 1);
                        bufferedBytes -= freed;
                        releasedCount += idx + 1;
                        lastReleasedResponseId = responseId;
                        spaceReady.TrySetResult();
                        matched = true;
                        canRemove = producerDone && buffer.Count == 0 && terminalError is null;
                    }
                }
            }
            if (freed > 0) budget.Release(freed);
            return matched;
        }

        public void ReleaseAll()
        {
            Operation.Cancel();
            long freed;
            lock (gate)
            {
                try { activeConsumer?.Cancel(); } catch (ObjectDisposedException) { }
                freed = bufferedBytes;
                buffer.Clear();
                bufferedBytes = 0;
                producerDone = true;
                terminalError ??= Error(StatusCode.Cancelled, "Connect operation was released.");
                dataReady.TrySetResult();
                spaceReady.TrySetResult();
            }
            if (freed > 0) budget.Release(freed);
        }

        public async Task StreamAsync(
            string? lastResponseId,
            IServerStreamWriter<ExecutePlanResponse> output,
            CancellationToken clientToken,
            CancellationToken sessionToken)
        {
            using var consumerCts = CancellationTokenSource.CreateLinkedTokenSource(clientToken, sessionToken);
            lock (gate)
            {
                try { activeConsumer?.Cancel(); } catch (ObjectDisposedException) { }
                activeConsumer = consumerCts;
                detachedAtTick = 0;
            }
            var token = consumerCts.Token;
            try
            {
                long nextSeq;
                lock (gate)
                {
                    if (string.IsNullOrEmpty(lastResponseId))
                    {
                        if (releasedCount > 0)
                            throw Error(StatusCode.FailedPrecondition, "Initial responses were already released.");
                        nextSeq = 0;
                    }
                    else if (string.Equals(lastReleasedResponseId, lastResponseId, StringComparison.Ordinal))
                    {
                        nextSeq = releasedCount;
                    }
                    else
                    {
                        int found = buffer.FindIndex(item => string.Equals(item.Response.ResponseId, lastResponseId, StringComparison.Ordinal));
                        if (found < 0)
                            throw Error(StatusCode.FailedPrecondition, "Requested LastResponseId is unavailable or already released.");
                        nextSeq = releasedCount + found + 1;
                    }
                }

                while (true)
                {
                    ExecutePlanResponse? next = null;
                    Exception? doneError = null;
                    bool done = false;
                    Task? waitData = null;

                    lock (gate)
                    {
                        long localIndex = nextSeq - releasedCount;
                        if (localIndex < 0)
                            throw Error(StatusCode.FailedPrecondition, "Response cursor was released while streaming.");
                        if (localIndex < buffer.Count)
                        {
                            next = buffer[(int)localIndex].Response;
                            nextSeq++;
                        }
                        else if (producerDone)
                        {
                            done = true;
                            doneError = terminalError;
                        }
                        else
                        {
                            if (dataReady.Task.IsCompleted) dataReady = NewSignal();
                            waitData = dataReady.Task;
                        }
                    }

                    if (next is not null)
                    {
                        if (clientToken.IsCancellationRequested && !sessionToken.IsCancellationRequested)
                            return;
                        if (token.IsCancellationRequested)
                            throw Error(StatusCode.Cancelled, "Connect stream was cancelled.");
                        try { await output.WriteAsync(next, token); }
                        catch (OperationCanceledException) when (clientToken.IsCancellationRequested && !sessionToken.IsCancellationRequested)
                        {
                            // Client detached from reattachable stream; leave producer alive.
                            return;
                        }
                        continue;
                    }
                    if (done)
                    {
                        if (doneError is not null) throw doneError;
                        return;
                    }
                    try { await waitData!.WaitAsync(token); }
                    catch (OperationCanceledException) when (clientToken.IsCancellationRequested && !sessionToken.IsCancellationRequested)
                    {
                        return;
                    }
                }
            }
            finally
            {
                lock (gate)
                {
                    if (ReferenceEquals(activeConsumer, consumerCts))
                    {
                        activeConsumer = null;
                        detachedAtTick = Environment.TickCount64;
                    }
                }
            }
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

    private PrincipalGrant GrantFor(ServerCallContext context)
    {
        if (context.GetHttpContext().Items[Principal] is not int principal)
            throw Error(StatusCode.Unauthenticated, "A Connect access token is required.");
        return policy.ForPrincipal(principal);
    }

    private void Expire(long now)
    {
        foreach (var (key, session) in sessions.ToArray())
        {
            foreach (var (opId, reattach) in session.Reattachable.ToArray())
            {
                if (reattach.IsDetachedIdle(now, DetachedReattachIdleMilliseconds) &&
                    session.Reattachable.TryRemove(KeyValuePair.Create(opId, reattach)))
                {
                    reattach.ReleaseAll();
                }
            }
            if (now - session.LastUsed > IdleMilliseconds && session.Running.IsEmpty)
            {
                foreach (var r in session.Reattachable.Values) r.ReleaseAll();
                session.Reattachable.Clear();
                session.Lifetime.Cancel();
                sessions.Remove(key);
            }
        }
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
        lock (sessionLock) Expire(Environment.TickCount64);
        if (!slots.Wait(0)) throw Error(StatusCode.ResourceExhausted, "Connect query concurrency limit reached.");
    }

    private void Register(ServerCallContext context, string sessionId, Session session, string id, Operation operation,
        ReattachableExecution? reattachable = null)
    {
        var key = Key(context, sessionId);
        lock (sessionLock)
        {
            if (!sessions.TryGetValue(key, out var active) || !ReferenceEquals(active, session))
                throw Error(StatusCode.NotFound, "Session is unavailable.");
            if (reattachable is not null)
            {
                if (session.Reattachable.Count >= MaxReattachPerSession)
                    throw Error(StatusCode.ResourceExhausted, "Reattachable operation limit reached.");
                if (session.Reattachable.ContainsKey(id))
                    throw Error(StatusCode.AlreadyExists, "Operation already exists.");
            }
            if (!session.Running.TryAdd(id, operation))
                throw Error(StatusCode.AlreadyExists, "Operation already running.");
            if (reattachable is not null)
                session.Reattachable[id] = reattachable;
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
        UnauthorizedAccessException => Error(StatusCode.PermissionDenied, "Connect principal is not authorized for this resource."),
        IOException => Error(StatusCode.Unavailable, "A mounted table is unavailable."),
        NotSupportedException => Error(StatusCode.Unimplemented, "The query requires an unsupported operation."),
        ArgumentException or FormatException or JsonException or InvalidOperationException or KeyNotFoundException =>
            Error(StatusCode.InvalidArgument, "Invalid Connect query."),
        _ => Error(StatusCode.Internal, "Connect execution failed.")
    };

    private static RpcException TranslateBackground(Exception error, CancellationToken timeout) => error switch
    {
        RpcException rpc => rpc,
        OperationCanceledException when timeout.IsCancellationRequested => Error(StatusCode.DeadlineExceeded, "Connect query exceeded its deadline."),
        OperationCanceledException => Error(StatusCode.Cancelled, "Connect query cancelled."),
        StateLimitException => Error(StatusCode.ResourceExhausted, "Connect query exceeded its execution limits."),
        OverflowException => Error(StatusCode.OutOfRange, "Connect query produced a numeric overflow."),
        InvalidDataException => Error(StatusCode.DataLoss, "Connect could not read the mounted table."),
        UnauthorizedAccessException => Error(StatusCode.PermissionDenied, "Connect principal is not authorized for this resource."),
        IOException => Error(StatusCode.Unavailable, "A mounted table is unavailable."),
        NotSupportedException => Error(StatusCode.Unimplemented, "The query requires an unsupported operation."),
        ArgumentException or FormatException or JsonException or InvalidOperationException or KeyNotFoundException =>
            Error(StatusCode.InvalidArgument, "Invalid Connect query."),
        _ => Error(StatusCode.Internal, "Connect execution failed.")
    };

    private Dictionary<string, ConnectPlan.SavedView> SnapshotViews(Session session)
    {
        lock (session.ViewLock) return new(session.Views, StringComparer.Ordinal);
    }

    private ConnectPlan CreatePlanner(PrincipalGrant grant, Session session, CancellationToken token, Func<string, bool>? dropView = null) =>
        new(grant.Tables, SnapshotViews(session), grant.LocalIceberg, grant.RemoteIceberg, options, token, dropView);

    private ConnectPlan.Query Bind(PrincipalGrant grant, Session session, Spark.Connect.Relation input, CancellationToken token,
        bool execute = false)
    {
        token.ThrowIfCancellationRequested();
        Func<string, bool>? dropView = execute
            ? name => { lock (session.ViewLock) return session.Views.Remove(name); }
            : null;
        var result = CreatePlanner(grant, session, token, dropView).Bind(input);
        token.ThrowIfCancellationRequested();
        return result;
    }

    private ConnectPlan.SavedView CaptureView(PrincipalGrant grant, Session session, Spark.Connect.Relation input, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var view = CreatePlanner(grant, session, token).CaptureView(input);
        token.ThrowIfCancellationRequested();
        return view;
    }

    private Relation BindForWrite(PrincipalGrant grant, Session session, Spark.Connect.Relation input, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var relation = CreatePlanner(grant, session, token).BindForWrite(input);
        token.ThrowIfCancellationRequested();
        return relation;
    }

    public override Task<AnalyzePlanResponse> AnalyzePlan(AnalyzePlanRequest request, ServerCallContext context)
    {
        using var timeout = new CancellationTokenSource(QueryTimeout);
        try
        {
            Admit(context);
            try
            {
                var grant = GrantFor(context);
                var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId);
                using var cancel = CancellationTokenSource.CreateLinkedTokenSource(
                    context.CancellationToken, timeout.Token, session.Lifetime.Token);
                var response = new AnalyzePlanResponse { SessionId = request.SessionId, ServerSideSessionId = session.Id };
                if (request.SparkVersion != null)
                    response.SparkVersion = new() { Version = "4.3.0" };
                else if (request.Schema?.Plan?.Root is { } root)
                    response.Schema = new() { Schema_ = ConnectPlan.Schema(Bind(grant, session, root, cancel.Token).Schema) };
                else if (request.Explain?.Plan?.Root is { } query)
                    response.Explain = new() { ExplainString = CreatePlanner(grant, session, cancel.Token).Explain(query) };
                else if (request.IsStreaming?.Plan?.Root is { } streamingCheck)
                {
                    Bind(grant, session, streamingCheck, cancel.Token);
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
        bool reattachable = request.RequestOptions.Any(o => o.ReattachOptions is { Reattachable: true });
        if (reattachable)
        {
            await ExecuteReattachablePlanAsync(request, output, context);
            return;
        }

        using var timeout = new CancellationTokenSource(QueryTimeout);
        try
        {
            Admit(context);
            Operation? operation = null;
            try
            {
                var grant = GrantFor(context);
                var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId);
                string id = request.HasOperationId ? request.OperationId : Guid.NewGuid().ToString();
                if (!Guid.TryParseExact(id, "D", out var parsed) || parsed == Guid.Empty)
                    throw Error(StatusCode.InvalidArgument, "Invalid operation ID.");
                var tags = ValidateTags(request.Tags);
                using var cancel = CancellationTokenSource.CreateLinkedTokenSource(
                    context.CancellationToken, timeout.Token, session.Lifetime.Token);
                operation = new Operation(cancel, tags);
                Register(context, request.SessionId, session, id, operation);
                try
                {
                    // Cancelling a partially written HTTP/2 message resets the stream and
                    // hides the gRPC cancellation status. Finish the in-flight frame first,
                    // with a bounded grace period if a client stops consuming altogether.
                    using var writeAbort = new CancellationTokenSource();
                    using var cancelWrite = cancel.Token.Register(() => writeAbort.CancelAfter(TimeSpan.FromSeconds(3)));
                    async Task Send(ExecutePlanResponse value)
                    {
                        cancel.Token.ThrowIfCancellationRequested();
                        await output.WriteAsync(value, writeAbort.Token);
                        cancel.Token.ThrowIfCancellationRequested();
                    }
                    await ExecuteCoreAsync(request, grant, session, id, Send, cancel.Token);
                }
                finally { session.Running.TryRemove(KeyValuePair.Create(id, operation)); }
            }
            finally
            {
                slots.Release();
                operation?.Finished.TrySetResult();
            }
        }
        catch (Exception error) { throw Translate(error, timeout.Token, context); }
    }

    private async Task ExecuteReattachablePlanAsync(ExecutePlanRequest request,
        IServerStreamWriter<ExecutePlanResponse> output, ServerCallContext context)
    {
        var timeout = new CancellationTokenSource(QueryTimeout);
        bool slotAcquired = false;
        bool reattachSlotAcquired = false;
        bool registered = false;
        bool producerStarted = false;
        CancellationTokenSource? cancel = null;
        Operation? operation = null;
        ReattachableExecution? reattach = null;
        Session? session = null;
        string id = "";
        try
        {
            Admit(context);
            slotAcquired = true;
            if (!reattachSlots.Wait(0))
                throw Error(StatusCode.ResourceExhausted, "Connect reattachable execution concurrency limit reached.");
            reattachSlotAcquired = true;
            var grant = GrantFor(context);
            session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId);
            id = request.HasOperationId ? request.OperationId : Guid.NewGuid().ToString();
            if (!Guid.TryParseExact(id, "D", out var parsed) || parsed == Guid.Empty)
                throw Error(StatusCode.InvalidArgument, "Invalid operation ID.");
            var tags = ValidateTags(request.Tags);
            cancel = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, session.Lifetime.Token);
            operation = new Operation(cancel, tags);
            reattach = new ReattachableExecution(operation, reattachBudget);
            Register(context, request.SessionId, session, id, operation, reattach);
            registered = true;

            var capturedSession = session;
            var capturedOp = operation;
            var capturedReattach = reattach;
            var capturedCancel = cancel;
            var capturedId = id;
            producerStarted = true;
            slotAcquired = false; // Owned by background producer now.
            reattachSlotAcquired = false;
            _ = Task.Run(async () =>
            {
                try
                {
                    await ExecuteCoreAsync(request, grant, capturedSession, capturedId,
                        resp => capturedReattach.PublishAsync(resp, capturedCancel.Token), capturedCancel.Token);
                    capturedReattach.Complete();
                }
                catch (Exception ex)
                {
                    capturedReattach.Complete(TranslateBackground(ex, timeout.Token));
                }
                finally
                {
                    capturedSession.Running.TryRemove(KeyValuePair.Create(capturedId, capturedOp));
                    reattachSlots.Release();
                    slots.Release();
                    capturedOp.Finished.TrySetResult();
                    capturedCancel.Dispose();
                    timeout.Dispose();
                }
            });
        }
        catch (Exception error)
        {
            if (reattachSlotAcquired) reattachSlots.Release();
            if (slotAcquired) slots.Release();
            if (registered && session is not null && !string.IsNullOrEmpty(id))
            {
                if (operation is not null)
                    session.Running.TryRemove(KeyValuePair.Create(id, operation));
                if (reattach is not null)
                    session.Reattachable.TryRemove(KeyValuePair.Create(id, reattach));
            }
            reattach?.ReleaseAll();
            operation?.Finished.TrySetResult();
            if (!producerStarted)
            {
                cancel?.Dispose();
                timeout.Dispose();
            }
            throw Translate(error, CancellationToken.None, context);
        }

        try
        {
            await reattach.StreamAsync(null, output, context.CancellationToken, session.Lifetime.Token);
        }
        catch (Exception error)
        {
            throw Translate(error, CancellationToken.None, context);
        }
    }

    public override async Task ReattachExecute(ReattachExecuteRequest request,
        IServerStreamWriter<ExecutePlanResponse> output, ServerCallContext context)
    {
        try
        {
            var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId, create: false);
            if (!Guid.TryParseExact(request.OperationId, "D", out var parsed) || parsed == Guid.Empty)
                throw Error(StatusCode.InvalidArgument, "Invalid operation ID.");
            if (!session.Reattachable.TryGetValue(request.OperationId, out var reattach))
                throw Error(StatusCode.NotFound, "Reattachable operation is unavailable.");
            string? lastId = request.HasLastResponseId ? request.LastResponseId : null;
            await reattach.StreamAsync(lastId, output, context.CancellationToken, session.Lifetime.Token);
        }
        catch (Exception error) { throw Translate(error, CancellationToken.None, context); }
    }

    private async Task ExecuteCoreAsync(ExecutePlanRequest request, PrincipalGrant grant, Session session,
        string id, Func<ExecutePlanResponse, Task> send, CancellationToken token)
    {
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
            var captured = CaptureView(grant, session, view.Input, token);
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
        else if (request.Plan?.Command?.WriteOperationV2 is { } writeV2)
        {
            if (writeV2.Input is null) throw Error(StatusCode.InvalidArgument, "WriteOperationV2 requires an input relation.");
            var boundInput = BindForWrite(grant, session, writeV2.Input, token);
            await ConnectIcebergDml.ExecuteWriteV2Async(
                writeV2,
                boundInput,
                Guid.Parse(id),
                grant.LocalIceberg,
                grant.RemoteIceberg,
                grant.WritableIceberg,
                options,
                (expr, cols) => CreatePlanner(grant, session, token).LowerPredicateForColumns(expr, cols),
                token);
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
                    Guid.Parse(id),
                    grant.LocalIceberg,
                    grant.RemoteIceberg,
                    grant.WritableIceberg,
                    options,
                    (query, rewrite) => CreatePlanner(grant, session, token).BindSqlForDml(query, rewrite),
                    token);
                var dmlResult = Response();
                dmlResult.SqlCommandResult = new()
                {
                    Relation = statementResult ?? new Spark.Connect.Relation
                    {
                        Sql = new SQL { Query = "SELECT 1 WHERE FALSE" }
                    }
                };
                await send(dmlResult);
            }
            else
            {
                var boundSql = new Spark.Connect.Relation { Sql = new SQL { Query = rawQuery } };
                Bind(grant, session, boundSql, token);
                var command = Response();
                command.SqlCommandResult = new() { Relation = boundSql };
                await send(command);
            }
        }
        else if (request.Plan?.Root is { } root)
        {
            var bound = Bind(grant, session, root, token, execute: true);
            var header = Response();
            header.Schema = ConnectPlan.Schema(bound.Schema);
            await send(header);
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
                await send(response);
                offset += batch.Length;
            }
        }
        else throw ConnectPlan.Unsupported("command or compressed plan");
        var end = Response();
        end.ResultComplete = new();
        await send(end);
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
        int kind = (int)request.InterruptType;
        if (kind is not (1 or 2 or 3)) throw ConnectPlan.Unsupported($"interrupt type {request.InterruptType}");
        if (kind == 2)
        {
            if (string.IsNullOrEmpty(request.OperationTag) || request.OperationTag.Contains(',') ||
                request.OperationTag.Length > MaxTagLength || request.OperationTag.Any(char.IsControl))
                throw Error(StatusCode.InvalidArgument, "Invalid operation tag.");
        }
        foreach (var (id, operation) in session.Running)
        {
            if (kind == 3 && !string.Equals(request.OperationId, id, StringComparison.OrdinalIgnoreCase))
                continue;
            if (kind == 2 && !operation.HasTag(request.OperationTag))
                continue;
            if (operation.Cancel()) response.InterruptedIds.Add(id);
        }
        return Task.FromResult(response);
    }

    public override async Task<ReleaseExecuteResponse> ReleaseExecute(ReleaseExecuteRequest request, ServerCallContext context)
    {
        var session = Get(context, request.SessionId, request.ClientObservedServerSideSessionId, create: false);
        var response = new ReleaseExecuteResponse { SessionId = request.SessionId, ServerSideSessionId = session.Id };
        if (request.ReleaseAll is not null)
        {
            bool hadReattach = session.Reattachable.TryRemove(request.OperationId, out var reattach);
            Operation? op = reattach?.Operation;
            if (op is null) session.Running.TryGetValue(request.OperationId, out op);
            if (op is not null || hadReattach)
            {
                response.OperationId = request.OperationId;
                reattach?.ReleaseAll();
                op?.Cancel();
                if (op is not null)
                    await op.Finished.Task.WaitAsync(context.CancellationToken);
            }
        }
        else if (request.ReleaseUntil is { } until)
        {
            if (session.Reattachable.TryGetValue(request.OperationId, out var reattach))
            {
                response.OperationId = request.OperationId;
                reattach.ReleaseUntil(until.ResponseId, out bool canRemove);
                if (canRemove)
                    session.Reattachable.TryRemove(KeyValuePair.Create(request.OperationId, reattach));
            }
        }
        else
        {
            if (session.Running.ContainsKey(request.OperationId) || session.Reattachable.ContainsKey(request.OperationId))
                response.OperationId = request.OperationId;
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
            foreach (var r in session.Reattachable.Values) r.ReleaseAll();
            session.Reattachable.Clear();
            session.Lifetime.Cancel();
            await Task.WhenAll(session.Running.Values.Select(operation => operation.Finished.Task))
                .WaitAsync(context.CancellationToken);
        }
        return new ReleaseSessionResponse { SessionId = request.SessionId, ServerSideSessionId = id };
    }
}
