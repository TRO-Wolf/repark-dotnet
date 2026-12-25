using System.Text;
using System.Text.Json.Nodes;
using Apache.Arrow;

namespace RePark.Cli;

internal sealed class PlanPreparation(JsonObject? bindings, IReadOnlySet<string> parquetSources)
{
    private int expandedNodes;
    private static readonly string[] Children = ["input", "left", "right"];

    public static JsonObject Prepare(JsonObject request, IReadOnlySet<string> parquetSources)
    {
        if (request.ContainsKey("sql") == request.ContainsKey("plan"))
            throw new ArgumentException("Specify exactly one of plan and sql.");
        var root = request.ContainsKey("sql")
            ? new JsonObject { ["op"] = "sql", ["text"] = Required(request, "sql") }
            : request["plan"] as JsonObject ?? throw new ArgumentException("Expected a plan object.");
        return new PlanPreparation(request["bindings"]?.AsObject(), parquetSources).Expand(root, 0);
    }

    private JsonObject Expand(JsonObject node, int depth)
    {
        if (depth > 160 || ++expandedNodes > 4096)
            throw new ArgumentException("Expanded plan exceeds the supported depth or operator count.");
        var op = Required(node, "op");
        if (op == "scan" && parquetSources.Contains(Required(node, "name")))
            return new JsonObject { ["op"] = "parquet", ["name"] = node["name"]!.DeepClone() };
        if (op == "ref")
        {
            string id = Required(node, "id");
            return bindings?[id] is JsonObject definition
                ? Expand(definition, depth + 1)
                : throw new ArgumentException($"Unknown plan binding '{id}'.");
        }
        if (op == "sql")
        {
            var views = node["views"]?.AsObject();
            var sql = SqlPlanner.Parse(Required(node, "text"), name =>
                views?[name] is JsonObject
                    ? new JsonObject { ["op"] = "view", ["name"] = name }
                    : new JsonObject { ["op"] = parquetSources.Contains(name) ? "parquet" : "scan", ["name"] = name });
            return ExpandSql(sql, views, depth + 1);
        }
        var result = new JsonObject();
        foreach (var (key, value) in node)
        {
            result[key] = Children.Contains(key) && value is JsonObject child
                ? Expand(child, depth + 1) : value?.DeepClone();
        }
        return FoldLimits(result);
    }

    // Keep SQL aliases scoped to this particular session snapshot, including through nested views.
    private JsonObject ExpandSql(JsonObject node, JsonObject? views, int depth)
    {
        if (depth > 160 || ++expandedNodes > 4096)
            throw new ArgumentException("Expanded SQL plan exceeds the supported depth or operator count.");
        if (Required(node, "op") == "view")
            return Expand(views![Required(node, "name")]!.AsObject(), depth + 1);
        foreach (var key in Children)
        {
            if (node[key] is JsonObject child)
            {
                node.Remove(key);
                node[key] = ExpandSql(child, views, depth + 1);
            }
        }
        return FoldLimits(node);
    }

    private static JsonObject FoldLimits(JsonObject node)
    {
        if (Required(node, "op") == "limit" && node["input"] is JsonObject inner && Required(inner, "op") == "limit" &&
            node["count"] is JsonValue outerCount && outerCount.TryGetValue<int>(out int a) && a >= 0 &&
            inner["count"] is JsonValue innerCount && innerCount.TryGetValue<int>(out int b) && b >= 0)
        {
            node["count"] = Math.Min(a, b);
            var input = inner["input"];
            inner.Remove("input");
            node["input"] = input;
        }
        return node;
    }

    private static string Required(JsonObject obj, string key) =>
        obj[key]?.GetValue<string>() ?? throw new ArgumentException($"Missing '{key}'.");

    private static bool ContainsWindow(JsonNode? expr) => expr is JsonObject obj &&
        (obj.ContainsKey("window") || ContainsWindow(obj["arg"]) || ContainsWindow(obj["left"]) ||
            ContainsWindow(obj["right"]) || obj["args"] is JsonArray args && args.Any(ContainsWindow));

    // Explain receives a validated logical plan. Show a single ordered pass
    // when the binder can count complete tuples through direct projections.
    private static JsonObject? FusedCountInput(JsonObject aggregate)
    {
        var metrics = aggregate["metrics"]!.AsArray();
        if (aggregate["keys"]!.AsArray().Count == 0 || metrics.Count == 0 ||
            metrics.Any(m => m!["fn"]!.GetValue<string>() != "count" ||
                m.AsObject().Any(p => p.Key is "column" or "expr" or "orderBy" or "orderExpr")))
            return null;
        var source = aggregate["input"]!.AsObject();
        while (Required(source, "op") == "project")
        {
            if (source["columns"]!.AsArray().Any(c => c!["expr"] is not JsonObject { Count: 1 } expr ||
                !expr.ContainsKey("col"))) return null;
            source = source["input"]!.AsObject();
        }
        return Required(source, "op") == "distinct" ? source["input"]!.AsObject() : null;
    }

    public static string Explain(JsonObject plan, Schema schema, EngineOptions options,
        JoinExplanation explanation)
    {
        var text = new StringBuilder("Local Arrow execution\n");
        void Visit(JsonObject node, int level)
        {
            string op = Required(node, "op");
            if (op == "limit" && node["input"] is JsonObject sort && Required(sort, "op") == "sort" &&
                long.TryParse(node["count"]?.ToString(), out var k) && k >= 0 &&
                (options.SpillDirectory is not null || k <= options.MaxStateRows))
            {
                text.Append(' ', level * 2).Append(options.SpillDirectory is null ? "top-k " : "external top-k ").Append(k)
                    .Append(" keys=").AppendLine(sort["keys"]!.ToJsonString());
                Visit(sort["input"]!.AsObject(), level + 1);
                return;
            }
            if (op == "aggregate" && options.FuseDistinctCount && options.SpillDirectory is not null &&
                FusedCountInput(node) is { } tuples)
            {
                text.Append(' ', level * 2).Append("aggregate fused distinct count, ordered spill, keys=")
                    .Append(node["keys"]!.ToJsonString()).Append(" metrics=").AppendLine(node["metrics"]!.ToJsonString());
                Visit(tuples, level + 1);
                return;
            }
            string details = op switch
            {
                "parquet" or "snapshot" when options.ParquetParallelism > 1 =>
                    $"{Required(node, "name")} maxReaders={options.ParquetParallelism}",
                "scan" or "parquet" or "snapshot" => Required(node, "name"),
                "limit" => node["count"]!.ToString(),
                "slice" => $"offset={node["offset"]} length={node["length"]?.ToString() ?? "null"}",
                "withRowIndex" => $"{Required(node, "name")} offset={node["offset"]?.ToString() ?? "0"}",
                "aggregate" => (options.SpillDirectory is not null && node["keys"]!.AsArray().Count > 0
                    ? options.AdaptiveAggregation && node["metrics"]!.AsArray().Count > 0 &&
                        node["metrics"]!.AsArray().All(m => m?["fn"]?.GetValue<string>() is "count" or "sum" or "avg")
                        ? "adaptive grouping with ordered spill, " : "ordered spill, "
                    : "") + $"keys={node["keys"]!.ToJsonString()} metrics={node["metrics"]!.ToJsonString()}",
                "maskedAggregate" => $"ordered key={node["key"]} mask={node["mask"]} labels={node["labels"]!.ToJsonString()}",
                "distinct" when options.SpillDirectory is not null => "ordered spill",
                "join" => (options.SpillDirectory is not null ? "adaptive partitioned spill, " : "")
                    + $"{node["how"]} keys={node["keys"]!.ToJsonString()}",
                "sort" when options.SpillDirectory is not null => $"spill enabled, keys={node["keys"]!.ToJsonString()}",
                "sort" => node["keys"]!.ToJsonString(),
                "project" => string.Join(", ", node["columns"]!.AsArray().Select(c =>
                    c!["star"] is not null ? "*" : c["name"] + WindowSort(c["expr"]))),
                "filter" => node["predicate"]!.ToJsonString(),
                "withColumn" => Required(node, "name") + WindowSort(node["expr"]),
                "pipelineSelect" => "incremental projection/filter",
                "renameColumns" => node["names"]!.ToJsonString(),
                "sqlSelect" => "qualified select",
                "sqlJoin" => (options.SpillDirectory is not null ? "adaptive partitioned spill, " : "") + $"{node["how"]}",
                "sqlScope" => node["alias"]?.GetValue<string>() ?? "",
                "drop" => node["columns"]!.ToJsonString(),
                _ => ""
            };
            text.Append(' ', level * 2).Append(op).Append(' ').AppendLine(details.Trim());
            foreach (var key in Children)
                if (node[key] is JsonObject child) Visit(child, level + 1);
        }
        string WindowSort(JsonNode? expr) => ContainsWindow(expr)
            ? (options.SpillDirectory is null ? " (window sort)" : " (spillable window sort)") : "";
        Visit(plan, 0);
        foreach (var order in explanation.Orders)
        {
            text.Append("Inner join order (right inputs, 1-based) [")
                .AppendJoin(",", order.Steps.Select(step => step.Input))
                .Append("] reason=").AppendLine(order.Reason);
            foreach (var step in order.Steps)
                text.Append("  input=").Append(step.Input)
                    .Append(" keys=").Append(System.Text.Json.JsonSerializer.Serialize(step.Keys))
                    .Append(step.CanFilterInput is { } producer ? $" canFilterInput={producer}" : "")
                    .Append(" cost=").Append(Describe(step.Cost))
                    .Append(" outputRows<=").AppendLine(step.OutputRowsUpperBound?.ToString() ?? "unknown");
        }
        var joins = explanation.Decisions;
        if (joins.Count != 0)
        {
            text.AppendLine("Inner hash joins (children first, estimated at explain time)");
            foreach (var join in joins)
                text.Append("  keys=").Append(System.Text.Json.JsonSerializer.Serialize(join.Keys))
                    .Append(" build=").Append(join.BuildSide).Append(" reason=").Append(join.Reason)
                    .Append(" left=").Append(Describe(join.Left)).Append(" right=").AppendLine(Describe(join.Right));
        }
        static string Describe(JoinCost? cost) => cost is null ? "unknown"
            : $"{cost.Source}(rows{(cost.IsPrediction ? "~" : cost.ExactRows ? "=" : "<=")}{cost.Rows}, buildBytes={cost.BuildBytes})";
        text.Append("Output ").AppendJoin(", ", schema.FieldsList.Select(f => $"{f.Name} {f.DataType.Name}{(f.IsNullable ? "?" : "")}"));
        return text.ToString();
    }
}
