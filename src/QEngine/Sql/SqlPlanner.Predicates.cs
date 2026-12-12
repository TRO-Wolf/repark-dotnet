using System.Text.Json.Nodes;

namespace QEngine;

public sealed partial class SqlPlanner
{
    // Comparisons bind tighter than AND/OR. The AND inside BETWEEN belongs
    // to this predicate, while a following AND belongs to the outer expression.
    private JsonObject Predicate(JsonObject value)
    {
        bool negate = Take("NOT");
        JsonObject result;
        if (Take("IN"))
        {
            Expect("(");
            if (At("SELECT"))
            {
                result = new() { ["inSubquery"] = Subquery(), ["arg"] = value };
                return negate ? Unary("not", result) : result;
            }
            var choices = new JsonArray();
            if (At(")")) throw Error("IN requires at least one expression");
            do { choices.Add(Expression()); } while (Take(","));
            Expect(")");
            result = new() { ["op"] = "in", ["arg"] = value, ["args"] = choices };
        }
        else if (Take("BETWEEN"))
        {
            var lower = Expression(4);
            Expect("AND");
            result = new() { ["op"] = "between", ["arg"] = value, ["left"] = lower, ["right"] = Expression(4) };
        }
        else
        {
            Expect("LIKE");
            result = Binary("like", value, Expression(4));
            if (Take("ESCAPE"))
            {
                if (Current.Kind != "str") throw Error("ESCAPE requires a string literal");
                result["escape"] = tokens[index++].Text[1..^1].Replace("''", "'");
            }
        }
        if (queryNumbers && result["op"]!.GetValue<string>() is "in" or "between") result["sqlNumeric"] = true;
        return negate ? Unary("not", result) : result;
    }
}
