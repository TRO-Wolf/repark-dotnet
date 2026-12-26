using System.Globalization;
using System.Text.Json.Nodes;
using RePark.Ta;

namespace RePark;

public sealed partial class SqlPlanner
{
    private static readonly HashSet<string> SqlBuiltinWindowAggregates = new(StringComparer.OrdinalIgnoreCase)
    {
        "SUM", "AVG", "MIN", "MAX", "COUNT", "STDDEV"
    };

    private bool IsWindowFunction() => ((At("ROW_NUMBER") || At("RANK") || At("DENSE_RANK") ||
        At("NTILE") || At("PERCENT_RANK") || At("CUME_DIST") ||
        At("LEAD") || At("LAG")) && tokens[index + 1].Text == "(") || IsTaWindowFunction();

    private bool IsTaWindowFunction()
    {
        if (Current.Kind != "id" || index + 1 >= tokens.Count || tokens[index + 1].Text != "(")
            return false;
        string name = Current.Text;
        if (!TaRegistry.TryGet(name, out _)) return false;
        if (name.StartsWith("TA_", StringComparison.OrdinalIgnoreCase)) return true;
        if (SqlBuiltinWindowAggregates.Contains(name)) return false;
        // Require OVER after matching ')' for unprefixed TA names so SQL scalars (SIN, SQRT, etc.) stay untouched.
        int depth = 0;
        for (int i = index + 1; i < tokens.Count; i++)
        {
            string t = tokens[i].Text;
            if (t == "(") depth++;
            else if (t == ")")
            {
                depth--;
                if (depth == 0)
                    return i + 1 < tokens.Count && tokens[i + 1].Text.Equals("OVER", StringComparison.OrdinalIgnoreCase);
            }
        }
        return false;
    }

    private JsonObject OrderKey(bool scoped = false, bool keepQualifier = false)
    {
        var reference = ColumnReference();
        if (scoped) NormalizeScope(reference, orderAliases, orderSources);
        else if (!keepQualifier && reference.ContainsKey("qualifier")) throw Error("Qualified window ordering is not supported");
        string column = reference["col"]!.GetValue<string>();
        bool descending = Take("DESC");
        if (!descending) Take("ASC");
        var key = new JsonObject { ["column"] = column, ["descending"] = descending };
        if (keepQualifier && reference["qualifier"] is JsonValue qualifier)
            key["qualifier"] = qualifier.DeepClone();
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
        string rawName = Identifier();
        string function = rawName.ToLowerInvariant();
        if (function is not ("row_number" or "rank" or "dense_rank" or "ntile" or "percent_rank" or "cume_dist" or "lead" or "lag") &&
            TaRegistry.TryGet(rawName, out var taDef))
        {
            return TaWindowExpression(taDef);
        }
        var spec = new JsonObject { ["fn"] = function };
        bool offset = function is "lead" or "lag";
        bool distribution = function is "ntile" or "percent_rank" or "cume_dist";
        Expect("(");
        if (function == "ntile")
        {
            if (Current.Kind != "num" || !int.TryParse(Current.Text, NumberStyles.None,
                    CultureInfo.InvariantCulture, out int buckets) || buckets <= 0)
                throw Error("NTILE requires a positive 32-bit integer bucket count");
            index++;
            spec["buckets"] = buckets;
        }
        else if (offset)
        {
            var colRef = ColumnReference();
            spec["column"] = colRef["col"]!.DeepClone();
            if (colRef["qualifier"] is JsonValue colQual) spec["columnQualifier"] = colQual.DeepClone();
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
        return WindowOver(spec, offset || distribution, aggregate: false);
    }

    private JsonObject TaWindowExpression(TaFunctionDef taDef)
    {
        Expect("(");
        var cols = new JsonArray();
        for (int i = 0; i < taDef.InputNames.Length; i++)
        {
            if (i > 0) Expect(",");
            var colRef = ColumnReference();
            cols.Add(colRef.ContainsKey("qualifier") ? colRef : colRef["col"]!.DeepClone());
        }
        var parms = new JsonArray();
        while (Take(","))
        {
            if (Take("NULL"))
            {
                parms.Add(null);
            }
            else if (Current.Kind == "str")
            {
                parms.Add(Current.Text[1..^1].Replace("''", "'"));
                index++;
            }
            else
            {
                bool negative = Take("-");
                if (!negative) Take("+");
                if (Current.Kind != "num")
                    throw Error($"TA-Lib indicator '{taDef.Name}' expects numeric literal parameters");
                string numText = Current.Text;
                if (numText.EndsWith("BD", StringComparison.OrdinalIgnoreCase))
                    numText = numText[..^2];
                else if (numText.EndsWith('f') || numText.EndsWith('F') || numText.EndsWith('d') || numText.EndsWith('D'))
                    numText = numText[..^1];
                if (!double.TryParse(numText, NumberStyles.Float, CultureInfo.InvariantCulture, out double val) ||
                    !double.IsFinite(val))
                    throw Error($"TA-Lib indicator '{taDef.Name}' expects finite numeric literal parameters");
                index++;
                parms.Add(negative ? -val : val);
            }
        }
        Expect(")");
        var spec = new JsonObject
        {
            ["fn"] = "ta",
            ["indicator"] = taDef.Name,
            ["columns"] = cols,
            ["params"] = parms
        };
        return WindowOver(spec, offset: true, aggregate: false, allowUnordered: true);
    }

    private JsonObject WindowOver(JsonObject spec, bool offset, bool aggregate, bool allowUnordered = false)
    {
        Expect("OVER");
        Expect("(");
        var partition = new JsonArray();
        if (Take("PARTITION"))
        {
            Expect("BY");
            do
            {
                var partRef = ColumnReference();
                partition.Add(partRef.ContainsKey("qualifier") ? partRef : partRef["col"]!.DeepClone());
            } while (Take(","));
        }
        var order = new JsonArray();
        if (Take("ORDER"))
        {
            Expect("BY");
            do { order.Add(OrderKey(keepQualifier: true)); } while (Take(","));
        }
        else if (!aggregate && !allowUnordered) throw Error("Windows require ORDER BY");

        if (At("ROWS") || At("RANGE") || At("GROUPS"))
        {
            if (offset)
            {
                string fnName = spec["fn"]?.GetValue<string>() ?? "";
                if (fnName == "ta")
                    throw Error($"TA-Lib indicator '{spec["indicator"]}' does not accept an explicit window frame");
                if (fnName is "lead" or "lag")
                    throw Error("LEAD and LAG do not accept an explicit window frame");
                throw Error($"Window function '{fnName.ToUpperInvariant()}' does not accept an explicit window frame");
            }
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
        spec["partition"] = partition;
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
