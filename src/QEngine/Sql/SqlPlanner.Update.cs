using System.Text.Json.Nodes;

namespace QEngine;

public sealed partial class SqlPlanner
{
    /// <summary>Parse the complete text following SET, including an optional WHERE predicate.</summary>
    public static (JsonArray Assignments, JsonObject Predicate) ParseUpdateClause(string sql)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);
        if (sql.Length > 65_536) throw new FormatException("SQL UPDATE clause exceeds 65536 characters.");
        var parser = new SqlPlanner(sql);
        var assignments = new JsonArray();
        var targets = new HashSet<string>(StringComparer.Ordinal);
        do
        {
            if (assignments.Count >= 128) throw parser.Error("UPDATE exceeds 128 assignments");
            string name = parser.Identifier();
            if (name.Length == 0 || !targets.Add(name)) throw parser.Error("Expected a unique UPDATE column name");
            parser.Expect("=");
            assignments.Add(new JsonObject { ["name"] = name, ["expr"] = parser.Expression() });
        } while (parser.Take(","));
        var predicate = parser.Take("WHERE") ? parser.Expression() : Literal(true);
        if (parser.Current.Kind != "end") throw parser.Error("Expected end of UPDATE clause");
        return (assignments, predicate);
    }
}
