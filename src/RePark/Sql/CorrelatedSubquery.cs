using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;

namespace QEngine;

public static partial class QueryEngine
{
    private static Relation BindCorrelatedFilter(JsonElement element, Func<JsonElement, Relation> bind, EngineOptions options)
    {
        var node = JsonNode.Parse(element.GetRawText())!.AsObject();
        var outer = bind(element.GetProperty("left"));
        var inner = bind(element.GetProperty("right"));
        var outerAliases = element.GetProperty("outerAliases").EnumerateArray().Select(x => x.GetString()!).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var innerAliases = element.GetProperty("innerAliases").EnumerateArray().Select(x => x.GetString()!).ToHashSet(StringComparer.OrdinalIgnoreCase);
        if (outerAliases.Overlaps(innerAliases)) throw new ArgumentException("Shadowed table aliases are not supported in correlated subqueries.");
        string kind = element.GetProperty("kind").GetString()!;
        bool negate = element.GetProperty("negate").GetBoolean();
        var pairs = new List<(string Outer, string Inner)>();
        foreach (var term in Split(node["predicate"]!.AsObject()))
        {
            if (term["op"]?.GetValue<string>() == "eq" && term["left"] is JsonObject a && term["right"] is JsonObject b &&
                a.ContainsKey("col") && b.ContainsKey("col") && IsOuter(a) != IsOuter(b))
            {
                var o = IsOuter(a) ? a : b;
                var i = IsOuter(a) ? b : a;
                AddPair(Reference(o, true), Reference(i, false));
            }
            else
            {
                if (HasOuter(term)) throw new ArgumentException("Correlation requires direct equality keys joined by AND; outer references in other inner filters are not supported.");
                inner = Filter(inner, Element(Normalize(term, false)), options);
            }
        }
        if (pairs.Count == 0) throw new ArgumentException("A correlated subquery requires at least one qualified outer-to-inner equality key.");
        var items = node["items"]!.AsArray();
        if (kind == "exists")
        {
            foreach (var item in items)
                if (item is JsonObject selected && !selected.ContainsKey("star"))
                {
                    if (HasAggregate(selected)) throw new ArgumentException("EXISTS with aggregate SELECT is not supported.");
                    if (HasOuter(selected)) throw new ArgumentException("Outer references in subquery SELECT are not supported.");
                    _ = ScalarExpression.Bind(Element(Normalize(selected, false)), inner.Schema);
                }
            return Restore(RelationalOps.SubqueryJoin(outer, KeyProjection(inner, pairs), pairs.Select(p => p.Outer).ToArray(),
                negate ? "left_anti" : "left_semi", options));
        }
        if (items.Count != 1 || items[0] is not JsonObject selectedItem || selectedItem.ContainsKey("star"))
            throw new ArgumentException("IN and scalar subqueries must select exactly one expression.");
        if (HasOuter(selectedItem)) throw new ArgumentException("Outer references in subquery SELECT are not supported.");
        if (kind == "in")
        {
            if (!selectedItem.ContainsKey("col")) throw new ArgumentException("IN subqueries must select a named inner column.");
            string member = Reference(selectedItem, false);
            string probe = Reference(node["expression"]!.AsObject(), true);
            var correlations = pairs.ToList();
            AddPair(probe, member);
            var matchKeys = pairs.Select(p => p.Outer).ToArray();
            if (!negate) return Restore(RelationalOps.SubqueryJoin(outer, KeyProjection(inner, pairs), matchKeys, "left_semi", options));

            // NULL NOT IN an empty correlated group is true. Partition outer
            // rows by nullness and use anti joins for matches and null members.
            var nonnull = Filter(outer, Element(Unary("isnotnull", Col(probe))), options);
            var absent = Restore(RelationalOps.SubqueryJoin(nonnull, KeyProjection(inner, pairs), matchKeys, "left_anti", options));
            var nullMembers = Filter(inner, Element(Unary("isnull", Col(member))), options);
            var correlationKeys = correlations.Select(p => p.Outer).ToArray();
            absent = Restore(RelationalOps.SubqueryJoin(absent, KeyProjection(nullMembers, correlations), correlationKeys, "left_anti", options));
            var nullProbe = Filter(outer, Element(Unary("isnull", Col(probe))), options);
            var emptyGroup = Restore(RelationalOps.SubqueryJoin(nullProbe, KeyProjection(inner, correlations), correlationKeys, "left_anti", options));
            return UnionResults(absent, emptyGroup);
        }
        if (kind != "scalar" || !HasAggregate(selectedItem) || element.GetProperty("distinct").GetBoolean())
            throw new ArgumentException("Scalar subqueries require one aggregate expression without DISTINCT SELECT.");
        if (negate) throw new ArgumentException("Negated scalar subquery wrappers are not supported.");
        var metrics = new JsonArray();
        var reserved = outer.Schema.FieldsList.Select(f => f.Name).Concat(inner.Schema.FieldsList.Select(f => f.Name)).ToHashSet(StringComparer.Ordinal);
        int sequence = 0;
        var scalar = RewriteAggregate(selectedItem);
        var innerKeys = pairs.Select(p => p.Inner).Distinct(StringComparer.Ordinal).ToArray();
        var aggregate = new JsonObject { ["op"] = "aggregate", ["keys"] = Strings(innerKeys), ["metrics"] = metrics };
        var grouped = RelationalOps.Aggregate(Element(aggregate), inner, options);
        var output = KeyColumns(pairs);
        foreach (var metric in metrics) output.Add(new JsonObject { ["name"] = metric!["name"]!.DeepClone(), ["expr"] = Col(metric["name"]!.GetValue<string>()) });
        grouped = Project(grouped, Element(output));
        var joined = RelationalOps.SubqueryJoin(outer, grouped, pairs.Select(p => p.Outer).ToArray(), "left", options);
        var comparison = ReplaceScalar(node["expression"]!.AsObject(), scalar);
        return Restore(Filter(joined, Element(comparison), options));

        bool IsOuter(JsonObject column)
        {
            if (column["qualifier"] is not JsonValue value) return false;
            string qualifier = value.GetValue<string>();
            if (outerAliases.Contains(qualifier)) return true;
            if (!innerAliases.Contains(qualifier)) throw new ArgumentException($"Unknown table alias '{qualifier}'.");
            return false;
        }
        bool HasOuter(JsonNode? expression) => expression switch
        {
            JsonObject obj => obj.ContainsKey("col") && IsOuter(obj) || obj.Any(p => HasOuter(p.Value)),
            JsonArray array => array.Any(HasOuter),
            _ => false
        };
        string Reference(JsonObject column, bool outside)
        {
            if (column["col"] is not JsonValue value) throw new ArgumentException("Subquery keys must be named columns.");
            if (outside)
            {
                if (column["qualifier"] is JsonValue qualifier && !outerAliases.Contains(qualifier.GetValue<string>()))
                    throw new ArgumentException("Expected an outer column reference.");
            }
            else if (IsOuter(column)) throw new ArgumentException("Expected an inner column reference.");
            string name = value.GetValue<string>();
            var schema = outside ? outer.Schema : inner.Schema;
            if (schema.GetFieldIndex(name, StringComparer.Ordinal) < 0) throw new ArgumentException($"Unknown {(outside ? "outer" : "inner")} column '{name}'.");
            return name;
        }
        JsonNode? NormalizeNode(JsonNode? expression, bool outside) => expression switch
        {
            JsonObject obj => Normalize(obj, outside),
            JsonArray array => new JsonArray(array.Select(x => NormalizeNode(x, outside)).ToArray()),
            _ => expression?.DeepClone()
        };
        JsonObject Normalize(JsonObject expression, bool outside)
        {
            if (expression.ContainsKey("col")) return Col(Reference(expression, outside));
            if (expression.Any(p => p.Key is "existsSubquery" or "inSubquery" or "scalarSubquery"))
                throw new ArgumentException("Nested correlated subqueries are not supported.");
            return new(expression.Select(p => new KeyValuePair<string, JsonNode?>(p.Key, NormalizeNode(p.Value, outside))));
        }
        void AddPair(string o, string i)
        {
            var previous = pairs.FindIndex(p => p.Outer == o);
            if (previous >= 0)
            {
                if (pairs[previous].Inner != i) throw new ArgumentException("Multiple inner keys mapped to the same outer key are not supported.");
            }
            else pairs.Add((o, i));
        }
        Relation KeyProjection(Relation source, List<(string Outer, string Inner)> keys) => Project(source, Element(KeyColumns(keys)));
        JsonArray KeyColumns(List<(string Outer, string Inner)> keys) => new(keys.Select(p => (JsonNode?)new JsonObject { ["name"] = p.Outer, ["expr"] = Col(p.Inner) }).ToArray());
        Relation Restore(Relation source) => Project(source, outer.Schema.FieldsList.Select(f =>
            (f.Name, ScalarExpression.Reference(source.Schema, source.Schema.GetFieldIndex(f.Name, StringComparer.Ordinal)))));
        Relation UnionResults(Relation left, Relation right) => new(outer.Schema, ct => left.Read(ct).Concat(right.Read(ct)));
        JsonObject RewriteAggregate(JsonObject expression)
        {
            if (expression["aggregate"] is JsonObject metric)
            {
                var normalized = Normalize(metric, false);
                string name;
                do { name = $"__subquery_{sequence++}"; } while (!reserved.Add(name));
                normalized["name"] = name;
                metrics.Add(normalized);
                return metric["fn"]?.GetValue<string>() is "count" or "count_distinct"
                    ? new() { ["op"] = "coalesce", ["args"] = new JsonArray(Col(name), new JsonObject { ["lit"] = 0 }) }
                    : Col(name);
            }
            if (expression.ContainsKey("col")) throw new ArgumentException("Scalar subquery SELECT expressions must contain only aggregates and constants.");
            return new(expression.Select(p => new KeyValuePair<string, JsonNode?>(p.Key, RewriteNode(p.Value))));
        }
        JsonNode? RewriteNode(JsonNode? value) => value switch
        {
            JsonObject obj => RewriteAggregate(obj),
            JsonArray array => new JsonArray(array.Select(RewriteNode).ToArray()),
            _ => value?.DeepClone()
        };
        JsonObject ReplaceScalar(JsonObject expression, JsonObject replacement)
        {
            if (expression.ContainsKey("scalarSubquery")) return (JsonObject)replacement.DeepClone();
            if (expression.ContainsKey("col")) return Col(Reference(expression, true));
            return new(expression.Select(p => new KeyValuePair<string, JsonNode?>(p.Key, ReplaceNode(p.Value, replacement))));
        }
        JsonNode? ReplaceNode(JsonNode? value, JsonObject replacement) => value switch
        {
            JsonObject obj => ReplaceScalar(obj, replacement),
            JsonArray array => new JsonArray(array.Select(x => ReplaceNode(x, replacement)).ToArray()),
            _ => value?.DeepClone()
        };
    }

    private static JsonElement Element(JsonNode node) => JsonSerializer.SerializeToElement(node);
    private static JsonObject Col(string name) => new() { ["col"] = name };
    private static JsonObject Unary(string op, JsonObject arg) => new() { ["op"] = op, ["arg"] = arg };
    private static JsonArray Strings(IEnumerable<string> names) => new(names.Select(n => (JsonNode?)JsonValue.Create(n)).ToArray());
    private static IEnumerable<JsonObject> Split(JsonObject expression)
    {
        if (expression["op"]?.GetValue<string>() == "and")
        {
            foreach (var term in Split(expression["left"]!.AsObject())) yield return term;
            foreach (var term in Split(expression["right"]!.AsObject())) yield return term;
        }
        else yield return expression;
    }
    private static bool HasAggregate(JsonNode? node) => node switch
    {
        JsonObject obj => obj.ContainsKey("aggregate") || obj.Any(p => HasAggregate(p.Value)),
        JsonArray array => array.Any(HasAggregate),
        _ => false
    };
}
