using System.Text.Json;
using System.Text.Json.Nodes;

namespace RePark;

public static partial class QueryEngine
{
    private static bool ContainsWindow(JsonElement expression) => expression.ValueKind switch
    {
        JsonValueKind.Object => expression.TryGetProperty("window", out _) ||
            expression.EnumerateObject().Any(property => ContainsWindow(property.Value)),
        JsonValueKind.Array => expression.EnumerateArray().Any(ContainsWindow),
        _ => false
    };

    private static JsonObject NamedColumn(string name) =>
        new() { ["name"] = name, ["expr"] = new JsonObject { ["col"] = name } };

    private static Relation ProjectWindowColumn(Relation input, string name, JsonElement expression, EngineOptions options)
    {
        var columns = new JsonArray();
        var window = new JsonObject { ["name"] = name, ["expr"] = JsonNode.Parse(expression.GetRawText()) };
        foreach (var field in input.Schema.FieldsList)
            columns.Add(field.Name == name ? window : NamedColumn(field.Name));
        if (window.Parent is null) columns.Add(window);
        return Project(input, JsonSerializer.SerializeToElement(columns), options);
    }

    private static Relation Project(Relation input, JsonElement columns, EngineOptions options)
    {
        if (TryProjectColumns(input, columns, rejectStar: true) is { } aliases) return aliases;
        bool generated = columns.EnumerateArray().Any(c => c.TryGetProperty("expr", out var expr) && IsGenerator(expr));
        if (generated && columns.EnumerateArray().Any(c => c.TryGetProperty("expr", out var expr) && ContainsWindow(expr)))
            return ProjectGeneratedWindows(input, columns, options);
        if (!columns.EnumerateArray().Any(c => c.TryGetProperty("star", out _) || ContainsWindow(c.GetProperty("expr"))))
            return generated ? GenerateProjection(input, columns, options) : ProjectExpressions(input, columns);

        var reserved = input.Schema.FieldsList.Select(f => f.Name).ToHashSet(StringComparer.Ordinal);
        var needed = new HashSet<string>(StringComparer.Ordinal);
        bool keepAll = false;
        foreach (var column in columns.EnumerateArray())
        {
            if (column.TryGetProperty("star", out _)) keepAll = true;
            if (column.TryGetProperty("expr", out var expr))
            {
                reserved.Add(column.GetProperty("name").GetString()!);
                CollectColumnNames(expr, needed);
            }
        }
        reserved.UnionWith(needed);
        // Prune before binding partition and order ordinals. Keep the original
        // names reserved so a hidden window output cannot shadow a source name.
        if (!keepAll && needed.Count < input.Schema.FieldsList.Count)
        {
            var ordinals = Enumerable.Range(0, input.Schema.FieldsList.Count)
                .Where(i => needed.Contains(input.Schema[i].Name)).ToArray();
            input = ProjectColumns(input, ordinals.Select(i => input.Schema[i]).ToList(), ordinals);
        }
        var windows = new RelationalOps.WindowPlanner(input.Schema, reserved);
        var projected = new JsonArray();
        foreach (var column in columns.EnumerateArray())
        {
            if (column.TryGetProperty("star", out var star))
            {
                if (column.GetPropertyCount() != 1 || !star.GetBoolean()) throw new ArgumentException("Invalid SELECT * item.");
                foreach (var field in input.Schema.FieldsList)
                    if (!NativeIcebergScan.IsVirtualField(field)) projected.Add(NamedColumn(field.Name));
            }
            else projected.Add(new JsonObject { ["name"] = column.GetProperty("name").GetString(),
                ["expr"] = Rewrite(column.GetProperty("expr")) });
        }
        return Project(windows.Apply(input, options), JsonSerializer.SerializeToElement(projected), options);

        JsonNode Rewrite(JsonElement expr)
        {
            if (expr.ValueKind == JsonValueKind.Array)
                return new JsonArray(expr.EnumerateArray().Select(Rewrite).ToArray());
            if (expr.ValueKind != JsonValueKind.Object) return JsonNode.Parse(expr.GetRawText())!;
            if (expr.TryGetProperty("window", out var window))
            {
                if (expr.GetPropertyCount() != 1) throw new ArgumentException("A window expression needs a single window property.");
                return new JsonObject { ["col"] = windows.Add(window) };
            }
            if (!ContainsWindow(expr)) return JsonNode.Parse(expr.GetRawText())!;
            var result = new JsonObject();
            foreach (var property in expr.EnumerateObject()) result[property.Name] = Rewrite(property.Value);
            return result;
        }
    }

    // Carry only source fields used after expansion. Generator arguments are
    // evaluated once on the source batch and need not be repeated per entry.
    private static Relation ProjectGeneratedWindows(Relation input, JsonElement columns, EngineOptions options)
    {
        var generators = columns.EnumerateArray().Where(column => column.TryGetProperty("expr", out var expr) && IsGenerator(expr)).ToArray();
        if (generators.Length != 1) throw new ArgumentException("Only one generator is supported per SELECT projection.");
        var generator = generators[0].GetProperty("expr");
        var shape = BindGenerator(generator, input.Schema);
        var reserved = input.Schema.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var column in columns.EnumerateArray())
            if (column.TryGetProperty("expr", out var expression))
            {
                reserved.Add(column.GetProperty("name").GetString()!);
                CollectColumnNames(expression, reserved);
            }
        foreach (var field in shape.Fields) reserved.Add(field.Name);
        int nextName = 0;
        var generatedNames = shape.Fields.ToDictionary(field => field.Name, _ => NextName(), StringComparer.Ordinal);
        var required = new HashSet<string>(StringComparer.Ordinal);
        var projected = new JsonArray();
        foreach (var column in columns.EnumerateArray())
        {
            if (column.TryGetProperty("star", out var star))
            {
                if (column.GetPropertyCount() != 1 || !star.GetBoolean()) throw new ArgumentException("Invalid SELECT * item.");
                foreach (var field in input.Schema.FieldsList)
                {
                    if (NativeIcebergScan.IsVirtualField(field)) continue;
                    required.Add(field.Name);
                    projected.Add(NamedColumn(field.Name));
                }
            }
            else if (IsGenerator(column.GetProperty("expr")))
            {
                foreach (var field in shape.Fields)
                    projected.Add(new JsonObject { ["name"] = field.Name, ["expr"] = new JsonObject { ["col"] = generatedNames[field.Name] } });
            }
            else
            {
                var expression = Rewrite(column.GetProperty("expr"));
                CollectColumnNames(JsonSerializer.SerializeToElement(expression), required);
                projected.Add(new JsonObject { ["name"] = column.GetProperty("name").GetString(), ["expr"] = expression });
            }
        }
        var expansion = new JsonArray();
        foreach (var field in input.Schema.FieldsList)
            if (required.Contains(field.Name)) expansion.Add(NamedColumn(field.Name));
        var expandedGenerator = JsonNode.Parse(generator.GetRawText())!.AsObject();
        expandedGenerator["aliases"] = new JsonArray(shape.Fields.Select(field => (JsonNode?)JsonValue.Create(generatedNames[field.Name])).ToArray());
        expansion.Add(new JsonObject { ["name"] = NextName(), ["expr"] = expandedGenerator });
        return Project(GenerateProjection(input, JsonSerializer.SerializeToElement(expansion), options),
            JsonSerializer.SerializeToElement(projected), options);

        string NextName()
        {
            string name;
            do { name = $"__repark_generate_{nextName++}"; } while (!reserved.Add(name));
            return name;
        }

        JsonNode Rewrite(JsonElement expression)
        {
            if (expression.ValueKind == JsonValueKind.Array)
                return new JsonArray(expression.EnumerateArray().Select(Rewrite).ToArray());
            if (expression.ValueKind != JsonValueKind.Object) return JsonNode.Parse(expression.GetRawText())!;
            if (expression.TryGetProperty("window", out var window))
            {
                var spec = JsonNode.Parse(window.GetRawText())!.AsObject();
                if (spec["column"] is JsonValue value) spec["column"] = WindowName(value.GetValue<string>());
                if (spec["columns"] is JsonArray multiCols)
                    for (int i = 0; i < multiCols.Count; i++) multiCols[i] = WindowName(multiCols[i]!.GetValue<string>());
                if (spec["partition"] is JsonArray partition)
                    for (int i = 0; i < partition.Count; i++) partition[i] = WindowName(partition[i]!.GetValue<string>());
                if (spec["order"] is JsonArray order)
                    foreach (var key in order) key!["column"] = WindowName(key["column"]!.GetValue<string>());
                var rewritten = JsonNode.Parse(expression.GetRawText())!.AsObject();
                rewritten["window"] = spec;
                return rewritten;
            }
            var result = new JsonObject();
            foreach (var property in expression.EnumerateObject()) result[property.Name] = Rewrite(property.Value);
            return result;
        }

        string WindowName(string name) => generatedNames.GetValueOrDefault(name, name);
    }

}
