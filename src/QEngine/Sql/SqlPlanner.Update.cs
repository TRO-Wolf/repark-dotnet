using System.Text.Json.Nodes;

namespace QEngine;

public sealed partial class SqlPlanner
{
    /// <summary>Parse the complete text following SET, including an optional WHERE predicate.</summary>
    public static (JsonArray Assignments, JsonObject Predicate) ParseUpdateClause(string sql, string? targetAlias = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);
        if (sql.Length > 65_536) throw new FormatException("SQL UPDATE clause exceeds 65536 characters.");
        var parser = new SqlPlanner(sql, queryNumbers: false, exactDecimals: true);
        var assignments = new JsonArray();
        var targets = new HashSet<string>(StringComparer.Ordinal);
        do
        {
            if (assignments.Count >= 128) throw parser.Error("UPDATE exceeds 128 assignments");
            string name;
            if (!string.IsNullOrEmpty(targetAlias))
            {
                var colRef = parser.ColumnReference();
                if (colRef["qualifier"] is JsonValue q && !q.GetValue<string>().Equals(targetAlias, StringComparison.OrdinalIgnoreCase))
                    throw parser.Error($"Unknown UPDATE target alias '{q.GetValue<string>()}'");
                name = colRef["col"]!.GetValue<string>();
            }
            else
            {
                name = parser.Identifier();
            }
            if (name.Length == 0 || !targets.Add(name)) throw parser.Error("Expected a unique UPDATE column name");
            parser.Expect("=");
            var expr = parser.Expression();
            if (!string.IsNullOrEmpty(targetAlias)) parser.StripTargetAlias(expr, targetAlias);
            assignments.Add(new JsonObject { ["name"] = name, ["expr"] = expr });
        } while (parser.Take(","));
        var predicate = parser.Take("WHERE") ? parser.Expression() : Literal(true);
        if (!string.IsNullOrEmpty(targetAlias)) parser.StripTargetAlias(predicate, targetAlias);
        if (parser.Current.Kind != "end") throw parser.Error("Expected end of UPDATE clause");
        return (assignments, predicate);
    }
}
