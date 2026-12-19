using System.Text.Json.Nodes;

namespace QEngine;

public sealed partial class SqlPlanner
{
    private bool aggregateExpressions;
    private bool insideAggregate;

    private bool IsAggregateFunction() => Current.Kind == "id" && tokens[index + 1].Text == "(" &&
        Current.Text.ToLowerInvariant() is "sum" or "count" or "avg" or "min" or "max" or "min_by" or "max_by"
            or "stddev" or "stddev_samp" or "stddev_pop" or "variance" or "var_samp" or "var_pop" or "first" or "last"
            or "collect_list" or "collect_set" or "approx_count_distinct" or "median";

    private JsonObject AggregateScalar()
    {
        bool previous = aggregateExpressions;
        aggregateExpressions = true;
        try { return Expression(); }
        finally { aggregateExpressions = previous; }
    }

    private JsonObject AggregateExpression()
    {
        if (!aggregateExpressions) throw Error("Aggregate functions are allowed only in SELECT and HAVING");
        if (insideAggregate) throw Error("Nested aggregate functions are not supported");
        string function = Identifier().ToLowerInvariant();
        Expect("(");
        bool distinct = Take("DISTINCT");
        if (distinct && function != "count") throw Error("DISTINCT is supported only by COUNT");
        if (At(")")) throw Error(distinct ? "COUNT(DISTINCT) requires one named column" : "Aggregate requires an argument");
        int start = index;
        JsonObject? argument;
        JsonObject? order = null;
        string argumentName;
        insideAggregate = true;
        try
        {
            argument = Take("*") ? null : Expression();
            if (argument is null && function != "count") throw Error("Only count accepts *");
            if (distinct && (argument?["col"] is null || At(",")))
                throw Error("COUNT(DISTINCT) requires exactly one named column");
            argumentName = argument?["col"]?.GetValue<string>() ?? (argument is null ? "*" :
                string.Join(" ", tokens.GetRange(start, index - start).Select(token => token.Text)));
            if (function is "min_by" or "max_by")
            {
                Expect(",");
                int orderStart = index;
                order = Expression();
                argumentName += ", " + (order["col"]?.GetValue<string>() ??
                    string.Join(" ", tokens.GetRange(orderStart, index - orderStart).Select(token => token.Text)));
            }
            else if (function == "approx_count_distinct" && Take(","))
            {
                var rsd = Expression();
                double rsdNum = double.NaN;
                if (rsd["lit"] is JsonValue rsdVal)
                    double.TryParse(rsdVal.ToString(), System.Globalization.NumberStyles.Float,
                        System.Globalization.CultureInfo.InvariantCulture, out rsdNum);
                else if (rsd["lit"] is JsonObject dec && dec["type"]?.GetValue<string>() == "decimal128" &&
                    double.TryParse(dec["unscaled"]?.GetValue<string>(), System.Globalization.NumberStyles.Integer,
                        System.Globalization.CultureInfo.InvariantCulture, out double unscaled) &&
                    dec["scale"] is JsonValue scaleVal && scaleVal.TryGetValue<int>(out int scale))
                    rsdNum = unscaled / Math.Pow(10, scale);
                if (!(rsdNum > 0.0 && rsdNum <= 1.0))
                    throw Error("APPROX_COUNT_DISTINCT rsd must be a numeric literal in (0, 1]");
            }
            Expect(")");
        }
        finally { insideAggregate = false; }
        var metric = new JsonObject { ["fn"] = distinct ? "count_distinct" : function };
        if (At("OVER"))
        {
            if (argument?["col"] is JsonValue winCol)
            {
                metric["column"] = winCol.DeepClone();
                if (argument["qualifier"] is JsonValue winQual) metric["columnQualifier"] = winQual.DeepClone();
            }
            else if (argument is not null) metric["expr"] = argument;
            if (distinct || order is not null || metric.ContainsKey("expr") ||
                function is not ("sum" or "avg" or "min" or "max" or "count"))
                throw Error("Aggregate windows require SUM, AVG, MIN, MAX or COUNT of a named column, or COUNT(*)");
            return WindowOver(metric, offset: false, aggregate: true);
        }
        if (argument?["col"] is JsonValue column && !argument.ContainsKey("qualifier")) metric["column"] = column.DeepClone();
        else if (argument is not null) metric["expr"] = argument;
        if (order?["col"] is JsonValue orderColumn && !order.ContainsKey("qualifier")) metric["orderBy"] = orderColumn.DeepClone();
        else if (order is not null) metric["orderExpr"] = order;
        return new()
        {
            ["aggregate"] = metric,
            ["aggregateName"] = $"{function}({(distinct ? "DISTINCT " : "")}{argumentName})"
        };
    }

    private static bool ContainsAggregate(JsonObject expression)
    {
        var pending = new Stack<JsonNode>();
        pending.Push(expression);
        while (pending.TryPop(out var node))
        {
            if (node is JsonObject obj)
            {
                if (obj.ContainsKey("aggregate")) return true;
                foreach (var property in obj)
                    if (property.Value is JsonObject or JsonArray) pending.Push(property.Value);
            }
            else if (node is JsonArray array)
                foreach (var child in array)
                    if (child is JsonObject or JsonArray) pending.Push(child);
        }
        return false;
    }

    private JsonObject GroupedSelect(JsonObject input, List<string> groups, List<Item> items, JsonObject? having)
    {
        // Bound the raw expression before canonicalizing or recursively lowering
        // it; a long left-associative SQL expression must remain a parser error.
        foreach (var item in items) ValidateDepth(item.Expression);
        if (having is not null) ValidateDepth(having);
        var metrics = new JsonArray();
        var grouped = groups.ToHashSet(StringComparer.Ordinal);
        var reserved = new HashSet<string>(grouped, StringComparer.Ordinal);
        foreach (var item in items) reserved.Add(item.Name);
        var metricNames = new Dictionary<string, string>(StringComparer.Ordinal);
        var aliases = new Dictionary<string, JsonObject?>(StringComparer.Ordinal);
        int sequence = 0;
        for (int i = 0; i < items.Count; i++)
        {
            var item = items[i];
            var expression = Rewrite(item.Expression, useAliases: false);
            items[i] = item with { Expression = expression };
            // Duplicate output names may remain legal projections, but cannot
            // silently choose one expression when referenced from HAVING.
            if (!aliases.TryAdd(item.Name, expression)) aliases[item.Name] = null;
        }
        JsonObject? predicate = having is null ? null : Rewrite(having, useAliases: true);
        input = new()
        {
            ["op"] = "aggregate", ["input"] = input, ["keys"] = Strings(groups), ["metrics"] = metrics
        };
        return predicate is null ? input : new() { ["op"] = "filter", ["input"] = input, ["predicate"] = predicate };

        JsonObject Rewrite(JsonObject expression, bool useAliases)
        {
            if (expression["aggregate"] is JsonObject definition)
            {
                string signature = definition.ToJsonString();
                // Preserve one definition per visible SELECT occurrence, as
                // before. HAVING can reuse the first matching definition or
                // add one hidden metric without multiplying retained state.
                string? name = null;
                if (!useAliases || !metricNames.TryGetValue(signature, out name))
                {
                    do { name = $"__metric_{sequence++}"; } while (!reserved.Add(name));
                    metricNames.TryAdd(signature, name);
                    var metric = (JsonObject)definition.DeepClone();
                    metric["name"] = name;
                    metrics.Add(metric);
                }
                return Column(name);
            }
            if (expression["col"] is JsonValue column)
            {
                string name = column.GetValue<string>();
                if (grouped.Contains(name)) return Column(name);
                if (useAliases && aliases.TryGetValue(name, out var alias))
                    return alias is not null ? (JsonObject)alias.DeepClone() :
                        throw Error($"Ambiguous HAVING alias '{name}'");
                throw Error(useAliases ? $"HAVING references non-grouping column or unknown alias '{name}'" :
                    $"A non-aggregate SELECT expression references non-grouping column '{name}'");
            }
            if (expression.ContainsKey("star")) throw Error("Select the grouping columns explicitly");
            if (expression.ContainsKey("window"))
                throw Error("Window functions cannot be combined with grouping in this SELECT");
            var result = new JsonObject();
            foreach (var property in expression)
                result[property.Key] = RewriteNode(property.Value, useAliases);
            return result;
        }

        JsonNode? RewriteNode(JsonNode? node, bool useAliases) => node switch
        {
            JsonObject obj => Rewrite(obj, useAliases),
            JsonArray array => new JsonArray(array.Select(child => RewriteNode(child, useAliases)).ToArray()),
            _ => node?.DeepClone()
        };
    }
}
