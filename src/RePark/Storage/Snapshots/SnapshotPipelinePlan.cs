using System.Text.Json;
using System.Text.Json.Nodes;

namespace RePark;

public static partial class QueryEngine
{
    // The durable transform contract is single-input, row-local SQL. Validate the
    // lowered tree before substituting the pinned delta scan, then reuse normal planning.
    private static JsonElement LowerPipelineSelect(JsonElement node)
    {
        string sql = node.GetProperty("sql").GetString() ?? throw new ArgumentException("Expected pipeline SQL.");
        return LowerRowLocalSelect(sql, JsonNode.Parse(node.GetProperty("input").GetRawText())!.AsObject());
    }

    private static JsonElement LowerRowLocalSelect(string sql, JsonObject input,
        bool partitionDialect = false, HashSet<string>? required = null, Action? requireAll = null)
    {
        var plan = SqlPlanner.Parse(sql, name => name == "input"
            ? new JsonObject { ["op"] = "rowLocalInput" }
            : throw new ArgumentException("A pipeline transform must read FROM input."));

        JsonObject Validate(JsonObject current)
        {
            var op = current["op"]!.GetValue<string>();
            switch (op)
            {
                case "rowLocalInput":
                    return input;
                case "project":
                    foreach (var column in current["columns"]!.AsArray())
                        if (column!["star"]?.GetValue<bool>() == true) requireAll?.Invoke();
                        else CheckScalar(column["expr"]!.AsObject(), partitionDialect, required, 0);
                    break;
                case "filter":
                    CheckScalar(current["predicate"]!.AsObject(), partitionDialect, required, 0);
                    break;
                default:
                    throw new ArgumentException($"Operation '{op}' is outside the pipeline projection/filter dialect.");
            }

            var child = current["input"]!.AsObject();
            current.Remove("input");
            current["input"] = Validate(child);
            return current;
        }

        if (plan["op"]!.GetValue<string>() is "rowLocalInput" or "filter")
            requireAll?.Invoke();
        return JsonSerializer.SerializeToElement(Validate(plan));
    }

    private static void CheckScalar(JsonObject expr, bool partitionDialect, HashSet<string>? required, int depth)
    {
        if (depth > 60) throw new ArgumentException("Pipeline expression exceeds the supported depth.");
        if (expr["col"] is JsonValue column)
        {
            required?.Add(column.GetValue<string>());
            return;
        }
        if (expr.ContainsKey("lit")) return;
        switch (expr["op"]?.GetValue<string>())
        {
            case "negate" or "not" or "isnull" or "isnotnull":
            case "cast" or "tryCast" or "length" or "octet_length" or "upper" or "lower" or "trim" or
                "year" or "month" or "dayofmonth" when partitionDialect:
                CheckScalar(expr["arg"]!.AsObject(), partitionDialect, required, depth + 1);
                break;
            case "if" when partitionDialect:
                CheckScalar(expr["arg"]!.AsObject(), partitionDialect, required, depth + 1);
                CheckScalar(expr["left"]!.AsObject(), partitionDialect, required, depth + 1);
                CheckScalar(expr["right"]!.AsObject(), partitionDialect, required, depth + 1);
                break;
            case "eq" or "ne" or "lt" or "le" or "gt" or "ge" or "add" or "sub" or "mul" or "div" or "tryDivide" or "and" or "or":
                CheckScalar(expr["left"]!.AsObject(), partitionDialect, required, depth + 1);
                CheckScalar(expr["right"]!.AsObject(), partitionDialect, required, depth + 1);
                break;
            case "coalesce" or "concat" when partitionDialect:
                foreach (var argument in expr["args"]!.AsArray())
                    CheckScalar(argument!.AsObject(), partitionDialect, required, depth + 1);
                break;
            default:
                throw new ArgumentException("Expected a deterministic scalar projection or predicate in pipeline SQL.");
        }
    }
}
