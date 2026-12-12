using System.Text.Json.Nodes;

namespace QEngine;

public sealed partial class SqlPlanner
{
    /// <summary>Parse the complete text after MERGE ON, using explicit target and source aliases.</summary>
    public static JsonObject ParseMergeClause(string sql, string targetAlias, string sourceAlias)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);
        ValidateMergeAlias(targetAlias);
        ValidateMergeAlias(sourceAlias);
        if (targetAlias.Equals(sourceAlias, StringComparison.OrdinalIgnoreCase))
            throw new FormatException("MERGE target and source aliases must differ.");
        if (sql.Length > 65_536) throw new FormatException("SQL MERGE clause exceeds 65536 characters.");
        var parser = new SqlPlanner(sql);
        var key = parser.Expression();
        parser.NormalizeMergeAliases(key, targetAlias, sourceAlias);
        var keys = parser.MergeKeys(key, targetAlias);
        var clauses = new JsonArray();
        bool matchedClosed = false, unmatchedClosed = false;
        while (parser.Take("WHEN"))
        {
            if (clauses.Count >= 32) throw parser.Error("MERGE exceeds 32 WHEN clauses");
            bool matched = !parser.Take("NOT");
            parser.Expect("MATCHED");
            if (matched ? matchedClosed : unmatchedClosed)
                throw parser.Error("MERGE clause is unreachable after an unconditional clause of the same kind");
            var condition = parser.Take("AND") ? parser.Expression() : null;
            if (condition is not null) parser.NormalizeMergeAliases(condition, targetAlias, sourceAlias);
            parser.Expect("THEN");
            string action;
            if (matched && parser.Take("DELETE")) action = "delete";
            else if (matched && parser.Take("UPDATE")) action = "update";
            else if (!matched && parser.Take("INSERT")) action = "insert";
            else throw parser.Error("Expected UPDATE or DELETE for MATCHED, or INSERT for NOT MATCHED");
            var clause = new JsonObject { ["matched"] = matched, ["condition"] = condition, ["action"] = action };
            if (action == "update") parser.Expect("SET");
            if (action != "delete")
            {
                if (parser.Take("*")) clause["star"] = true;
                else
                {
                    var assignments = new JsonArray();
                    var names = new HashSet<string>(StringComparer.Ordinal);
                    if (action == "update")
                    {
                        do
                        {
                            if (assignments.Count >= 128) throw parser.Error("MERGE exceeds 128 assignments");
                            var column = parser.ColumnReference();
                            parser.NormalizeMergeAliases(column, targetAlias, sourceAlias);
                            if (column["qualifier"] is JsonValue qualifier && qualifier.GetValue<string>() != targetAlias)
                                throw parser.Error("MERGE UPDATE can assign only target columns");
                            string name = column["col"]!.GetValue<string>();
                            if (!names.Add(name)) throw parser.Error("Expected unique MERGE assignment columns");
                            parser.Expect("=");
                            var expression = parser.Expression();
                            parser.NormalizeMergeAliases(expression, targetAlias, sourceAlias);
                            assignments.Add(new JsonObject { ["name"] = name, ["expr"] = expression });
                        } while (parser.Take(","));
                    }
                    else
                    {
                        parser.Expect("(");
                        do
                        {
                            if (assignments.Count >= 128) throw parser.Error("MERGE exceeds 128 insert columns");
                            string name = parser.Identifier();
                            if (!names.Add(name)) throw parser.Error("Expected unique MERGE insert columns");
                            assignments.Add(new JsonObject { ["name"] = name });
                        } while (parser.Take(","));
                        parser.Expect(")");
                        parser.Expect("VALUES");
                        parser.Expect("(");
                        int count = 0;
                        do
                        {
                            if (count == assignments.Count) throw parser.Error("MERGE INSERT column/value counts differ");
                            var expression = parser.Expression();
                            parser.NormalizeMergeAliases(expression, targetAlias, sourceAlias);
                            assignments[count++]!["expr"] = expression;
                        } while (parser.Take(","));
                        parser.Expect(")");
                        if (count != assignments.Count) throw parser.Error("MERGE INSERT column/value counts differ");
                    }
                    clause["assignments"] = assignments;
                }
            }
            clauses.Add(clause);
            bool unconditional = condition is null || condition.Count == 1 && condition["lit"] is JsonValue literal &&
                literal.TryGetValue<bool>(out bool value) && value;
            if (matched) matchedClosed |= unconditional;
            else unmatchedClosed |= unconditional;
        }
        if (clauses.Count == 0) throw parser.Error("MERGE requires at least one WHEN clause");
        if (parser.Current.Kind != "end") throw parser.Error("Expected end of MERGE clause");
        var result = keys.Count == 1 ? new JsonObject
        {
            ["version"] = 1, ["targetAlias"] = targetAlias, ["sourceAlias"] = sourceAlias,
            ["targetKey"] = keys[0].Target, ["sourceKey"] = keys[0].Source,
            ["clauses"] = clauses
        } : new JsonObject
        {
            ["version"] = 2, ["targetAlias"] = targetAlias, ["sourceAlias"] = sourceAlias,
            ["targetKeys"] = Strings(keys.Select(pair => pair.Target)),
            ["sourceKeys"] = Strings(keys.Select(pair => pair.Source)),
            ["clauses"] = clauses
        };
        parser.ValidateDepth(result);
        return result;
    }

    private List<(string Target, string Source)> MergeKeys(JsonObject expression, string targetAlias)
    {
        var keys = new List<(string Target, string Source)>();
        var targets = new HashSet<string>(StringComparer.Ordinal);
        var sources = new HashSet<string>(StringComparer.Ordinal);
        Visit(expression);
        return keys;

        void Visit(JsonObject key)
        {
            if (key["op"]?.GetValue<string>() == "and")
            {
                Visit(key["left"]!.AsObject());
                Visit(key["right"]!.AsObject());
                return;
            }
            if (key["op"]?.GetValue<string>() != "eq" ||
                key["left"] is not JsonObject left || key["right"] is not JsonObject right ||
                left.Count != 2 || right.Count != 2 || left["col"] is null || right["col"] is null ||
                left["qualifier"] is null || right["qualifier"] is null ||
                left["qualifier"]!.GetValue<string>() == right["qualifier"]!.GetValue<string>())
                throw Error("MERGE ON requires 1 to 8 qualified target/source column equalities joined by AND");
            var target = left["qualifier"]!.GetValue<string>() == targetAlias ? left : right;
            var source = ReferenceEquals(target, left) ? right : left;
            string targetName = target["col"]!.GetValue<string>(), sourceName = source["col"]!.GetValue<string>();
            if (!targets.Add(targetName) || !sources.Add(sourceName))
                throw Error("MERGE ON cannot reuse a target or source key column");
            if (keys.Count == 8) throw Error("MERGE ON exceeds 8 key pairs");
            keys.Add((targetName, sourceName));
        }
    }

    private static void ValidateMergeAlias(string alias)
    {
        if (string.IsNullOrWhiteSpace(alias) || alias.Length > 1024 || alias.Any(char.IsControl))
            throw new FormatException("MERGE requires valid target and source aliases of at most 1024 characters.");
    }

    private void NormalizeMergeAliases(JsonNode node, string targetAlias, string sourceAlias)
    {
        if (node is JsonObject obj)
        {
            if (obj["qualifier"] is JsonValue qualifier)
            {
                string name = qualifier.GetValue<string>();
                obj["qualifier"] = name.Equals(targetAlias, StringComparison.OrdinalIgnoreCase) ? targetAlias :
                    name.Equals(sourceAlias, StringComparison.OrdinalIgnoreCase) ? sourceAlias :
                    throw Error($"Unknown MERGE alias '{name}'");
            }
            foreach (var property in obj.ToArray())
                if (property.Value is JsonObject or JsonArray) NormalizeMergeAliases(property.Value, targetAlias, sourceAlias);
        }
        else if (node is JsonArray array)
            foreach (var child in array)
                if (child is not null) NormalizeMergeAliases(child, targetAlias, sourceAlias);
    }
}
