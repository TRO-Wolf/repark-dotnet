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

internal static partial class NativeIcebergScan
{
    private static PreparedScan PrepareRemote(JsonElement node, JsonElement remote, EngineOptions options)
    {
        var settings = IcebergRemoteReadFactory.Parse(remote);
        var pin = node.GetProperty("pin").Deserialize<IcebergScanPin>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg scan pin.");
        string[]? identifier = node.TryGetProperty("identifier", out var idProp) && idProp.ValueKind == JsonValueKind.Array
            ? idProp.Deserialize<string[]>(JsonSerializerOptions.Web) : null;
        var context = IcebergRemoteReadFactory.Open(settings);
        try
        {
            var table = context.ReopenPinnedTableAsync(pin, identifier).AsTask().GetAwaiter().GetResult();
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
            return new(table, pin, options, appends: appends, remote: settings, context: context, metadataTable: metadataTable, remoteIdentifier: identifier);
        }
        catch
        {
            context.Dispose();
            throw;
        }
    }

    // Keep the binding context out of the iterator. Each execution must
    // reauthorize access and verify the immutable metadata digest again.
    private static Relation BindRemote(IcebergTable table, IcebergScanPin pin, IcebergRemoteReadSettings settings,
        EngineOptions options, HashSet<string>? required, JsonElement? predicate, bool preflightOnly,
        IcebergFieldSelection? selection, string[]? identifier, HashSet<string>? extraVirtuals = null,
        IcebergAppendRange? appends = null)
    {
        var schema = Bind(table, pin, options, required, predicate, appends, preflightOnly: preflightOnly, selection: selection,
            extraVirtuals: extraVirtuals).Schema;
        return new(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var execution = IcebergRemoteReadFactory.Open(settings);
            var current = execution.ReopenPinnedTableAsync(pin, identifier, token).AsTask().GetAwaiter().GetResult();
            var scan = Bind(current, pin, options, required, predicate, appends, preflightOnly: preflightOnly, selection: selection,
                extraVirtuals: extraVirtuals);
            foreach (var batch in scan.Read(token)) yield return batch;
        }
    }

    private static Relation BindRemoteMetadataTable(IcebergTable table, IcebergScanPin pin,
        IcebergRemoteReadSettings settings, string metadataTable, string[]? identifier)
    {
        var schema = IcebergMetadataTableRelation.Bind(table, metadataTable, pin.SnapshotId).Schema;
        return new(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var execution = IcebergRemoteReadFactory.Open(settings);
            var current = execution.ReopenPinnedTableAsync(pin, identifier, token).AsTask().GetAwaiter().GetResult();
            var rel = IcebergMetadataTableRelation.Bind(current, metadataTable, pin.SnapshotId);
            foreach (var batch in rel.Read(token)) yield return batch;
        }
    }
}
