using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Cli;

// One entry per sequential worker. Cache only the expanded logical tree.
// Each action still validates options and opens and binds its current sources.
internal sealed class WorkerPlanCache
{
    public const int MaxRequestBytes = 32 * 1024;
    private const int MaxPlanBytes = 128 * 1024;
    private byte[]? key;
    private JsonElement plan;

    public JsonElement Prepare(JsonObject request, IReadOnlySet<string> parquetSources, out bool reused)
    {
        if (request.ContainsKey("sql") == request.ContainsKey("plan"))
            throw new ArgumentException("Specify exactly one of plan and sql.");

        // The source paths and limits are consumed during binding, but the set
        // of Parquet names changes how a scan is expanded. Include every view
        // and binding and preserve the JSON representation of numeric literals.
        var candidate = JsonSerializer.SerializeToUtf8Bytes(new
        {
            sql = request["sql"], plan = request["plan"], bindings = request["bindings"], parquetSources
        });
        reused = candidate.AsSpan().SequenceEqual(key);
        if (reused) return plan;

        var compiled = JsonSerializer.SerializeToElement(PlanPreparation.Prepare(request, parquetSources));
        if (candidate.Length <= MaxRequestBytes && JsonMarshal.GetRawUtf8Value(compiled).Length <= MaxPlanBytes)
        {
            key = candidate;
            plan = compiled;
        }
        return compiled;
    }
}
