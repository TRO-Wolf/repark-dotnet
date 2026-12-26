using System.Text.Json;
using System.Text.Json.Nodes;

namespace RePark;

public static partial class QueryEngine
{
    // A mixed SELECT evaluates ordinary scalar expressions against its source,
    // while window names prefer the generator's outputs. Strip windows only
    // from this dependency copy; the original projection always executes.
    private static JsonElement MixedWindowSources(JsonElement expression, IReadOnlySet<string> generated,
        IcebergFieldSelection source, IcebergFieldSelection outputs) =>
        JsonSerializer.SerializeToElement(RewriteMixedWindowSources(expression, generated, source, outputs));

    private static JsonNode? RewriteMixedWindowSources(JsonElement expression, IReadOnlySet<string> generated,
        IcebergFieldSelection source, IcebergFieldSelection outputs)
    {
        if (expression.ValueKind == JsonValueKind.Array)
            return new JsonArray(expression.EnumerateArray().Select(Rewrite).ToArray());
        if (expression.ValueKind != JsonValueKind.Object) return JsonNode.Parse(expression.GetRawText());
        if (expression.TryGetProperty("window", out var window))
        {
            if (window.TryGetProperty("column", out var value)) Add(value);
            if (window.TryGetProperty("columns", out var multiCols))
                foreach (var c in multiCols.EnumerateArray()) Add(c);
            foreach (var name in window.GetProperty("partition").EnumerateArray()) Add(name);
            foreach (var key in window.GetProperty("order").EnumerateArray()) Add(key.GetProperty("column"));
            return new JsonObject { ["lit"] = 0 };
        }
        var result = new JsonObject();
        foreach (var property in expression.EnumerateObject()) result[property.Name] = Rewrite(property.Value);
        return result;

        JsonNode? Rewrite(JsonElement node) => RewriteMixedWindowSources(node, generated, source, outputs);
        void Add(JsonElement name)
        {
            var reference = JsonSerializer.SerializeToElement(new { col = name.GetString() });
            (generated.Contains(name.GetString()!) ? outputs : source).CollectExpression(reference);
        }
    }
}
