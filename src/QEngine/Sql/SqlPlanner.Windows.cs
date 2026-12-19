using System.Globalization;
using System.Text.Json.Nodes;

namespace QEngine;

public sealed partial class SqlPlanner
{
    private bool IsWindowFunction() => (At("ROW_NUMBER") || At("RANK") || At("DENSE_RANK") ||
        At("LEAD") || At("LAG")) && tokens[index + 1].Text == "(";

    private JsonObject OrderKey(bool scoped = false)
    {
        var reference = ColumnReference();
        if (scoped) NormalizeScope(reference, orderAliases, orderSources);
        else if (reference.ContainsKey("qualifier")) throw Error("Qualified window ordering is not supported");
        string column = reference["col"]!.GetValue<string>();
        bool descending = Take("DESC");
        if (!descending) Take("ASC");
        var key = new JsonObject { ["column"] = column, ["descending"] = descending };
        if (Take("NULLS"))
        {
            bool first = Take("FIRST");
            if (!first) Expect("LAST");
            key["nullsFirst"] = first;
        }
        return key;
    }

    private JsonObject WindowExpression()
    {
        string function = Identifier().ToLowerInvariant();
        var spec = new JsonObject { ["fn"] = function };
        bool offset = function is "lead" or "lag";
        Expect("(");
        if (offset)
        {
            spec["column"] = Identifier();
            if (Take(","))
            {
                bool negative = Take("-");
                if (!negative) Take("+");
                if (Current.Kind != "num" || !int.TryParse(Current.Text, NumberStyles.None,
                        CultureInfo.InvariantCulture, out int distance))
                    throw Error("Window offset must be an integer literal in the signed 32-bit range");
                index++;
                spec["offset"] = negative ? -distance : distance;
                if (Take(","))
                {
                    var fallback = Expression();
                    if (!fallback.ContainsKey("lit")) throw Error("Window default must be a literal");
                    spec["default"] = fallback;
                }
            }
        }
        Expect(")");
        return WindowOver(spec, offset, aggregate: false);
    }

    private JsonObject WindowOver(JsonObject spec, bool offset, bool aggregate)
    {
        Expect("OVER");
        Expect("(");
        List<string> partition = [];
        if (Take("PARTITION"))
        {
            Expect("BY");
            partition = Identifiers();
        }
        var order = new JsonArray();
        if (Take("ORDER"))
        {
            Expect("BY");
            do { order.Add(OrderKey()); } while (Take(","));
        }
        else if (!aggregate) throw Error("Windows require ORDER BY");

        if (At("ROWS") || At("RANGE") || At("GROUPS"))
        {
            if (offset) throw Error("LEAD and LAG do not accept an explicit window frame");
            if (order.Count == 0) throw Error("Explicit window frames require ORDER BY");
            if (aggregate)
            {
                bool rows = Take("ROWS");
                if (!rows) Expect("RANGE");
                Expect("BETWEEN");
                long lower = WindowBound(true);
                Expect("AND");
                long upper = WindowBound(false);
                if (lower > upper) throw Error("Window frame start exceeds end");
                spec["frame"] = new JsonObject { ["unit"] = rows ? "rows" : "range",
                    ["start"] = lower, ["end"] = upper };
            }
            else if (!(Take("ROWS") && Take("BETWEEN") && Take("UNBOUNDED") && Take("PRECEDING") &&
                Take("AND") && Take("CURRENT") && Take("ROW")))
                throw Error("Ranking supports only ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
        }
        Expect(")");
        spec["partition"] = Strings(partition);
        spec["order"] = order;
        return new JsonObject { ["window"] = spec };
    }

    private long WindowBound(bool lower)
    {
        if (Take("CURRENT")) { Expect("ROW"); return 0; }
        if (Take("UNBOUNDED"))
        {
            Expect(lower ? "PRECEDING" : "FOLLOWING");
            return lower ? long.MinValue : long.MaxValue;
        }
        if (Current.Kind != "num" || !long.TryParse(Current.Text, NumberStyles.None,
                CultureInfo.InvariantCulture, out long amount) || amount == long.MaxValue)
            throw Error("Expected a nonnegative integer window bound");
        index++;
        if (Take("PRECEDING")) return -amount;
        Expect("FOLLOWING");
        return amount;
    }
}
