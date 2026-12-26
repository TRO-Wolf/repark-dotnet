using System.Text.Json.Nodes;

namespace RePark;

public sealed partial class SqlPlanner
{
    private bool CanBeTableAlias() => Current.Kind == "quoted" || Current.Kind == "id" &&
        Current.Text.ToUpperInvariant() is not ("WHERE" or "GROUP" or "HAVING" or "ORDER" or "LIMIT" or
            "JOIN" or "INNER" or "LEFT" or "RIGHT" or "FULL" or "CROSS" or "OUTER" or "SEMI" or "ANTI" or "USING" or "ON" or
            "UNION" or "INTERSECT" or "EXCEPT" or "MINUS" or "VERSION");

    private JsonObject ColumnReference()
    {
        string first = Identifier();
        return Take(".") ? new() { ["col"] = Identifier(), ["qualifier"] = first } : Column(first);
    }

    private static bool HasQualifier(JsonNode? node) => node switch
    {
        JsonObject obj => obj.ContainsKey("qualifier") || obj.ContainsKey("columnQualifier") ||
            obj.Any(p => HasQualifier(p.Value)),
        JsonArray array => array.Any(HasQualifier),
        _ => false
    };

    private void NormalizeScope(JsonNode node, List<string> aliases, int sources)
    {
        if (node is JsonObject obj)
        {
            if (obj["qualifier"] is JsonValue qualifier)
            {
                string name = qualifier.GetValue<string>();
                if (!aliases.Contains(name, StringComparer.OrdinalIgnoreCase)) throw Error($"Unknown table alias '{name}'");
                if (sources != 1) throw Error("Qualified references across joined sources are not supported");
                obj.Remove("qualifier");
            }
            if (obj["columnQualifier"] is JsonValue colQualifier)
            {
                string name = colQualifier.GetValue<string>();
                if (!aliases.Contains(name, StringComparer.OrdinalIgnoreCase)) throw Error($"Unknown table alias '{name}'");
                if (sources != 1) throw Error("Qualified references across joined sources are not supported");
                obj.Remove("columnQualifier");
            }
            if (obj["window"] is JsonObject win)
            {
                if (win["partition"] is JsonArray partArray)
                {
                    for (int i = 0; i < partArray.Count; i++)
                    {
                        if (partArray[i] is JsonObject partRef && partRef["col"] is JsonValue colVal)
                        {
                            NormalizeScope(partRef, aliases, sources);
                            partArray[i] = colVal.DeepClone();
                        }
                    }
                }
                if (win["columns"] is JsonArray colArray)
                {
                    for (int i = 0; i < colArray.Count; i++)
                    {
                        if (colArray[i] is JsonObject colRef && colRef["col"] is JsonValue colVal)
                        {
                            NormalizeScope(colRef, aliases, sources);
                            colArray[i] = colVal.DeepClone();
                        }
                    }
                }
            }
            foreach (var property in obj.ToArray())
                if (property.Value is JsonObject or JsonArray) NormalizeScope(property.Value, aliases, sources);
        }
        else if (node is JsonArray array)
            foreach (var child in array)
                if (child is not null) NormalizeScope(child, aliases, sources);
    }

    // Keep the inner predicate unresolved until both schemas are available.
    // Correlation is limited to conjunctive equalities; no per-row execution.
    private JsonObject Subquery()
    {
        if (++nesting > 24) throw Error("SQL subquery is too deeply nested");
        Expect("SELECT");
        bool distinct = Take("DISTINCT");
        var items = new JsonArray();
        if (Take("*")) items.Add(new JsonObject { ["star"] = true });
        else
        {
            do
            {
                items.Add(AggregateScalar());
                if (Take("AS")) Identifier();
            } while (Take(","));
        }
        Expect("FROM");
        List<string> aliases = [];
        var input = TableSource(subqueryTables ?? throw Error("Subquery table resolver is unavailable"), aliases);
        JsonObject predicate = Take("WHERE") ? Expression() : Literal(true);
        if (!Take(")")) throw Error("Correlated subqueries support one source and WHERE; GROUP BY, HAVING, joins, ordering and limits are not supported");
        nesting--;
        return new()
        {
            ["input"] = input, ["aliases"] = Strings(aliases), ["predicate"] = predicate,
            ["items"] = items, ["distinct"] = distinct
        };
    }

    private JsonObject LowerSubqueryWhere(JsonObject input, JsonObject predicate, List<string> aliases, int sources)
    {
        ValidateDepth(predicate);
        // Preserve ordinary predicate trees intact for fused scans, masks and footer pruning.
        if (!ContainsSubquery(predicate))
        {
            NormalizeScope(predicate, aliases, sources);
            return new() { ["op"] = "filter", ["input"] = input, ["predicate"] = predicate };
        }
        foreach (var term in Conjuncts(predicate))
        {
            var expression = term;
            bool negate = expression["op"]?.GetValue<string>() == "not";
            if (negate) expression = expression["arg"]!.AsObject();
            string? kind = expression.ContainsKey("existsSubquery") ? "exists" :
                expression.ContainsKey("inSubquery") ? "in" : null;
            JsonObject? subquery = kind is null ? null : expression[kind == "exists" ? "existsSubquery" : "inSubquery"]!.AsObject();
            if (kind is null && term["op"]?.GetValue<string>() is "eq" or "ne" or "lt" or "le" or "gt" or "ge")
            {
                var left = term["left"]!.AsObject();
                var right = term["right"]!.AsObject();
                if (left.ContainsKey("scalarSubquery") != right.ContainsKey("scalarSubquery"))
                {
                    kind = "scalar";
                    subquery = (left["scalarSubquery"] ?? right["scalarSubquery"])!.AsObject();
                    negate = false;
                }
            }
            if (subquery is null)
            {
                if (ContainsSubquery(term)) throw Error("Subqueries must be direct WHERE conjuncts or scalar aggregate comparisons");
                var local = (JsonObject)term.DeepClone();
                NormalizeScope(local, aliases, sources);
                input = new() { ["op"] = "filter", ["input"] = input, ["predicate"] = local };
                continue;
            }
            if (sources != 1) throw Error("Correlated subqueries require one outer source; use a derived table for joins");
            input = new()
            {
                ["op"] = "correlatedFilter", ["left"] = input,
                ["right"] = subquery["input"]!.DeepClone(), ["outerAliases"] = Strings(aliases),
                ["innerAliases"] = subquery["aliases"]!.DeepClone(),
                ["predicate"] = subquery["predicate"]!.DeepClone(), ["items"] = subquery["items"]!.DeepClone(),
                ["kind"] = kind, ["negate"] = negate,
                ["expression"] = kind == "scalar" ? term.DeepClone() : kind == "in" ? expression["arg"]!.DeepClone() : null,
                ["distinct"] = subquery["distinct"]!.DeepClone()
            };
        }
        return input;
    }

    private static IEnumerable<JsonObject> Conjuncts(JsonObject expression)
    {
        if (expression["op"]?.GetValue<string>() == "and")
        {
            foreach (var term in Conjuncts(expression["left"]!.AsObject())) yield return term;
            foreach (var term in Conjuncts(expression["right"]!.AsObject())) yield return term;
        }
        else yield return expression;
    }

    private static bool ContainsSubquery(JsonNode? node) => node switch
    {
        JsonObject obj => obj.Any(property => property.Key is "existsSubquery" or "inSubquery" or "scalarSubquery" ||
            ContainsSubquery(property.Value)),
        JsonArray array => array.Any(ContainsSubquery),
        _ => false
    };
}
