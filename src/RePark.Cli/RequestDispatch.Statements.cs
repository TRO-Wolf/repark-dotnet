using System.Text;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static partial class RequestDispatch
{
    /// <summary>
    /// Run one protocol request in this process and return its unframed output. SQL statements
    /// use this to reach exactly the guarded handlers that separate client requests reach.
    /// </summary>
    internal static async Task<byte[]> InvokeAsync(JsonObject request, IcebergRemoteCache? remoteCache, CancellationToken token,
        MergePhaseProfile? mergeProfile = null)
    {
        request["version"] ??= 3;
        request["queryId"] ??= Guid.NewGuid().ToString();
        request["options"] ??= new JsonObject();
        // Handlers read numbers with GetValue<int> or GetValue<long> as the wire allows. Values built
        // in-process keep their CLR type, so re-parse to hand each handler exactly what a client sends.
        request = JsonNode.Parse(request.ToJsonString())!.AsObject();
        var queryId = Guid.Parse(request["queryId"]!.GetValue<string>());
        using var output = new MemoryStream();
        await Dispatch(request, Stream.Null, output, RequestMode.OneShot, queryId, token, null, null, mergeProfile, remoteCache);
        return output.ToArray();
    }

    internal static async Task<string> InvokeTextAsync(JsonObject request, IcebergRemoteCache? remoteCache, CancellationToken token) =>
        Encoding.UTF8.GetString(await InvokeAsync(request, remoteCache, token)).TrimEnd('\r', '\n');

    /// <summary>Read an in-process Arrow response into memory. Statement results are small catalog listings.</summary>
    internal static async Task<(Schema Schema, List<RecordBatch> Batches)> InvokeArrowAsync(JsonObject request,
        IcebergRemoteCache? remoteCache, CancellationToken token)
    {
        var bytes = await InvokeAsync(request, remoteCache, token);
        using var stream = new MemoryStream(bytes, writable: false);
        using var reader = new ArrowStreamReader(stream);
        var batches = new List<RecordBatch>();
        while (await reader.ReadNextRecordBatchAsync(token) is { } batch) batches.Add(batch);
        return (reader.Schema, batches);
    }

    /// <summary>Parquet source names in a request's source map, as plan preparation expects them.</summary>
    internal static IReadOnlySet<string> ParquetSourceNames(JsonNode? sources) =>
        sources is null ? new HashSet<string>(StringComparer.Ordinal) : ReadSources(sources).ParquetSources;
}
