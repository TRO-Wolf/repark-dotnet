using QEngine.Iceberg;
using System.Text.Json;
using Apache.Arrow;

namespace QEngine;

public static partial class QueryEngine
{
    /// <summary>Load a REST catalog revision and bind its native scan without staging Parquet data.</summary>
    public static async ValueTask<Relation> BindIcebergAsync(IcebergRestCatalog catalog, IReadOnlyList<string> identifier,
        EngineOptions? options = null, long? snapshotId = null, string? reference = null,
        long? asOfTimestampMs = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        var table = await catalog.LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        return BindIceberg(table, options, snapshotId, reference, asOfTimestampMs);
    }

    /// <summary>Reopen exactly the immutable pin with current authorized storage access; never reload a catalog head.</summary>
    public static async ValueTask<Relation> BindIcebergAsync(IcebergScanPin pin, IIcebergFileIO files,
        EngineOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(pin);
        var table = await pin.ReopenAsync(files, cancellationToken).ConfigureAwait(false);
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        var plan = NativeIcebergScan.Bind(table, pin, options);
        return new(plan.Schema, token => QueryResources.Execute(plan, options, token, null));
    }
}

internal sealed class IcebergExecutionContextScope : IDisposable
{
    private readonly Lock gate = new();
    private readonly Dictionary<string, (IcebergRemoteReadContext Context, IcebergTable Table)> opened = new(StringComparer.Ordinal);
    private bool disposed;

    internal static string BuildKey(string remoteKey, IcebergScanPin pin, string[]? identifier) =>
        $"{remoteKey}\0{pin.MetadataLocation}\0{pin.MetadataSha256}\0{pin.TableUuid}\0{pin.SnapshotId}\0{pin.SchemaId}\0{(identifier is null ? "" : string.Join('\x1f', identifier))}";

    internal IcebergTable GetOrOpen(string key, IcebergRemoteReadSettings settings, IcebergScanPin pin,
        string[]? identifier, IcebergRemoteCache? cache, CancellationToken token = default)
    {
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            if (opened.TryGetValue(key, out var existing))
                return existing.Table;
        }
        var context = IcebergRemoteReadFactory.Open(settings, cache);
        try
        {
            var table = context.ReopenPinnedTableAsync(pin, identifier, token).AsTask().GetAwaiter().GetResult();
            lock (gate)
            {
                if (disposed)
                {
                    context.Dispose();
                    throw new ObjectDisposedException(nameof(IcebergExecutionContextScope));
                }
                if (opened.TryGetValue(key, out var raced))
                {
                    context.Dispose();
                    return raced.Table;
                }
                opened.Add(key, (context, table));
                return table;
            }
        }
        catch
        {
            context.Dispose();
            throw;
        }
    }

    internal bool TryGet(string key, out IcebergTable table)
    {
        lock (gate)
        {
            if (!disposed && opened.TryGetValue(key, out var existing))
            {
                table = existing.Table;
                return true;
            }
        }
        table = null!;
        return false;
    }

    public void Dispose()
    {
        List<IcebergRemoteReadContext> toDispose;
        lock (gate)
        {
            if (disposed) return;
            disposed = true;
            toDispose = new List<IcebergRemoteReadContext>(opened.Count);
            foreach (var entry in opened.Values) toDispose.Add(entry.Context);
            opened.Clear();
        }
        List<Exception>? errors = null;
        for (int i = toDispose.Count - 1; i >= 0; i--)
        {
            try { toDispose[i].Dispose(); }
            catch (Exception error) { (errors ??= []).Add(error); }
        }
        if (errors is not null)
            throw new AggregateException("One or more Iceberg remote contexts could not be disposed.", errors);
    }
}

internal static partial class NativeIcebergScan
{
    private static PreparedScan PrepareRemote(JsonElement node, JsonElement remote, EngineOptions options)
    {
        var settings = IcebergRemoteReadFactory.Parse(remote);
        var pin = node.GetProperty("pin").Deserialize<IcebergScanPin>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg scan pin.");
        string[]? identifier = node.TryGetProperty("identifier", out var idProp) && idProp.ValueKind == JsonValueKind.Array
            ? idProp.Deserialize<string[]>(JsonSerializerOptions.Web) : null;
        string remoteKey = remote.GetRawText();
        IcebergRemoteReadContext? ownedContext = null;
        IcebergTable table;
        if (options.ExecutionRemoteScope is { } scope)
        {
            string scopeKey = IcebergExecutionContextScope.BuildKey(remoteKey, pin, identifier);
            table = scope.GetOrOpen(scopeKey, settings, pin, identifier, options.RemoteCache);
        }
        else
        {
            ownedContext = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
            try
            {
                table = ownedContext.ReopenPinnedTableAsync(pin, identifier).AsTask().GetAwaiter().GetResult();
            }
            catch
            {
                ownedContext.Dispose();
                throw;
            }
        }
        try
        {
            IcebergAppendRange? appends = null;
            if (node.TryGetProperty("appendRange", out var range) && range.ValueKind != JsonValueKind.Null)
            {
                appends = new IcebergIncrementalPlanner().BindAppendRange(table, range.GetProperty("tableUuid").GetString()!,
                    range.GetProperty("start").GetInt64(), range.GetProperty("end").GetInt64(),
                    range.GetProperty("reference").GetString()!);
                if (pin != appends.Pin) throw new InvalidDataException("Append range does not match the pinned endpoint.");
            }
            string? metadataTable = node.TryGetProperty("metadataTable", out var metaProp) && metaProp.ValueKind == JsonValueKind.String
                ? metaProp.GetString() : null;
            return new(table, pin, options, appends: appends, remote: settings, context: ownedContext,
                metadataTable: metadataTable, remoteIdentifier: identifier, remoteKey: remoteKey);
        }
        catch
        {
            ownedContext?.Dispose();
            throw;
        }
    }

    // Keep long-lived bindings out of the iterator so standalone QueryEngine.Bind callers
    // reauthorize on every execution. Request-scoped executions reuse their authorized context once.
    private static Relation BindRemote(IcebergTable table, IcebergScanPin pin, IcebergRemoteReadSettings settings,
        EngineOptions options, HashSet<string>? required, JsonElement? predicate, bool preflightOnly,
        IcebergFieldSelection? selection, string[]? identifier, HashSet<string>? extraVirtuals = null,
        IcebergAppendRange? appends = null, string? remoteKey = null)
    {
        var schema = Bind(table, pin, options, required, predicate, appends, preflightOnly: preflightOnly, selection: selection,
            extraVirtuals: extraVirtuals).Schema;
        return new(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            if (options.ExecutionRemoteScope is { } scope && remoteKey is not null &&
                scope.TryGet(IcebergExecutionContextScope.BuildKey(remoteKey, pin, identifier), out var sharedTable))
            {
                var sharedScan = Bind(sharedTable, pin, options, required, predicate, appends, preflightOnly: preflightOnly,
                    selection: selection, extraVirtuals: extraVirtuals);
                foreach (var batch in sharedScan.Read(token)) yield return batch;
                yield break;
            }
            using var execution = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
            var current = execution.ReopenPinnedTableAsync(pin, identifier, token).AsTask().GetAwaiter().GetResult();
            var scan = Bind(current, pin, options, required, predicate, appends, preflightOnly: preflightOnly, selection: selection,
                extraVirtuals: extraVirtuals);
            foreach (var batch in scan.Read(token)) yield return batch;
        }
    }

    private static Relation BindRemoteMetadataTable(IcebergTable table, IcebergScanPin pin,
        IcebergRemoteReadSettings settings, EngineOptions options, string metadataTable, string[]? identifier, string? remoteKey = null)
    {
        var schema = IcebergMetadataTableRelation.Bind(table, metadataTable, pin.SnapshotId).Schema;
        return new(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            if (options.ExecutionRemoteScope is { } scope && remoteKey is not null &&
                scope.TryGet(IcebergExecutionContextScope.BuildKey(remoteKey, pin, identifier), out var sharedTable))
            {
                var sharedRel = IcebergMetadataTableRelation.Bind(sharedTable, metadataTable, pin.SnapshotId);
                foreach (var batch in sharedRel.Read(token)) yield return batch;
                yield break;
            }
            using var execution = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
            var current = execution.ReopenPinnedTableAsync(pin, identifier, token).AsTask().GetAwaiter().GetResult();
            var rel = IcebergMetadataTableRelation.Bind(current, metadataTable, pin.SnapshotId);
            foreach (var batch in rel.Read(token)) yield return batch;
        }
    }
}
