using System.Buffers;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace RePark.Cli;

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
        var candidate = new ArrayBufferWriter<byte>(512);
        using (var writer = new Utf8JsonWriter(candidate, new JsonWriterOptions { MaxDepth = 256 }))
        {
            writer.WriteStartObject();
            WriteField(writer, request, "sql");
            WriteField(writer, request, "plan");
            WriteField(writer, request, "bindings");
            writer.WriteStartArray("parquetSources");
            foreach (var name in parquetSources) writer.WriteStringValue(name);
            writer.WriteEndArray();
            writer.WriteEndObject();
        }
        reused = candidate.WrittenSpan.SequenceEqual(key);
        if (reused) return plan;

        // The expanded plan is already JSON. Reuse the key buffer on a
        // miss and let JsonElement own the parsed bytes independently.
        var expanded = PlanPreparation.Prepare(request, parquetSources);
        var nextKey = candidate.WrittenCount <= MaxRequestBytes ? candidate.WrittenSpan.ToArray() : null;
        candidate.ResetWrittenCount();
        using (var writer = new Utf8JsonWriter(candidate, new JsonWriterOptions { MaxDepth = 256 }))
            expanded.WriteTo(writer);
        var compiled = JsonElement.Parse(candidate.WrittenSpan, new JsonDocumentOptions { MaxDepth = 256 });
        if (nextKey is not null && candidate.WrittenCount <= MaxPlanBytes)
        {
            key = nextKey;
            plan = compiled;
        }
        return compiled;
    }

    private static void WriteField(Utf8JsonWriter writer, JsonObject request, string name)
    {
        writer.WritePropertyName(name);
        if (request[name] is { } value) value.WriteTo(writer);
        else writer.WriteNullValue();
    }
}
