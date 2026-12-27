using System.Globalization;
using System.Text.Json.Nodes;

namespace RePark;

public sealed partial class SqlPlanner
{
    private bool IsScalarFunction() => (At("CAST") || At("TRY_CAST") || At("CONCAT") ||
        At("DATE_ADD") || At("DATE_SUB") || At("DATEDIFF") || At("LAST_DAY") || At("ADD_MONTHS") ||
        At("SUBSTRING") || At("SUBSTR") || At("CONCAT_WS") || At("LPAD") || At("RPAD") ||
        At("CONTAINS") || At("STARTSWITH") || At("ENDSWITH") ||
        At("TRY_DIVIDE") || At("COALESCE") || At("NULLIF") || At("IFNULL") || At("NVL") ||
        At("CURRENT_TIMESTAMP") || At("CURRENT_DATE") ||
        At("LENGTH") || At("OCTET_LENGTH") || At("UPPER") || At("LOWER") || At("TRIM") || At("LTRIM") || At("RTRIM") ||
        At("REVERSE") || At("INITCAP") || At("REPLACE") || At("REPEAT") ||
        At("INSTR") || At("LOCATE") || At("TRANSLATE") ||
        At("RLIKE") || At("REGEXP_LIKE") || At("REGEXP_REPLACE") || At("REGEXP_EXTRACT") || At("SPLIT") ||
        At("ABS") || At("CEIL") || At("CEILING") || At("FLOOR") || At("ROUND") ||
        At("SQRT") || At("POW") || At("POWER") || At("EXP") || At("LN") || At("LOG10") || At("LOG2") ||
        At("SIN") || At("COS") || At("TAN") || At("SIGN") || At("SIGNUM") ||
        At("MOD") || At("GREATEST") || At("LEAST") || At("ISNAN") ||
        At("YEAR") || At("MONTH") || At("DAYOFMONTH") || At("DAYOFWEEK") || At("DAYOFYEAR") ||
        At("QUARTER") || At("WEEKOFYEAR") || At("HOUR") || At("MINUTE") || At("SECOND") ||
        At("DATE_TRUNC") || At("DATE_FORMAT") || At("TO_DATE") || At("TO_TIMESTAMP") ||
        At("STRUCT") || At("NAMED_STRUCT") || At("ARRAY") || At("MAP") || At("CREATE_MAP") ||
        At("SIZE") || At("CARDINALITY") || At("ARRAY_SIZE") || At("ELEMENT_AT") || At("TRY_ELEMENT_AT") ||
        At("MAP_KEYS") || At("MAP_VALUES") ||
        At("IF")) && tokens[index + 1].Text == "(";

    private JsonObject ScalarFunction()
    {
        var function = Identifier().ToLowerInvariant();
        Expect("(");
        if (function == "current_timestamp")
        {
            Expect(")");
            return new() { ["op"] = "currentTimestamp" };
        }
        if (function == "current_date")
        {
            Expect(")");
            return new() { ["op"] = "current_date" };
        }
        if (function is "cast" or "try_cast")
        {
            var argument = Expression();
            Expect("AS");
            var target = Identifier().ToLowerInvariant();
            var type = target switch
            {
                "int" or "integer" => "int",
                "bigint" or "long" => "long",
                "float" or "real" => "float",
                "string" or "binary" or "double" or "boolean" or "decimal" or "date" => target,
                "timestamp" or "timestamp_ltz" => "timestamp",
                "timestamp_ntz" => "timestamp_ntz",
                _ => throw Error("Unsupported CAST target")
            };
            var cast = new JsonObject { ["op"] = function == "cast" ? "cast" : "tryCast", ["arg"] = argument, ["type"] = type };
            if (queryNumbers) cast["sqlNumeric"] = true;
            if (type == "decimal")
            {
                int precision = 10, scale = 0;
                if (Take("("))
                {
                    precision = TypeParameter();
                    if (Take(",")) scale = TypeParameter();
                    Expect(")");
                }
                cast["precision"] = precision;
                cast["scale"] = scale;
            }
            Expect(")");
            return cast;
        }

        if (function is "isnan" or "length" or "octet_length" or "upper" or "lower" or "trim" or "year" or "month" or "dayofmonth")
        {
            var argument = Expression();
            Expect(")");
            return Unary(function, argument);
        }
        if (function is "contains" or "startswith" or "endswith")
        {
            var source = Expression();
            Expect(",");
            var part = Expression();
            Expect(")");
            return Binary(function switch { "startswith" => "startsWith", "endswith" => "endsWith", _ => "contains" },
                source, part);
        }
        if (function == "try_divide")
        {
            var numerator = Expression();
            Expect(",");
            var denominator = Expression();
            Expect(")");
            return Binary("tryDivide", numerator, denominator);
        }
        if (function == "mod")
        {
            var numerator = Expression();
            Expect(",");
            var denominator = Expression();
            Expect(")");
            var node = Binary("mod", numerator, denominator);
            if (queryNumbers) node["sqlNumeric"] = true;
            return node;
        }
        if (function is "size" or "cardinality" or "array_size" or "map_keys" or "map_values")
        {
            var argument = Expression();
            Expect(")");
            return Unary(function, argument);
        }
        if (function is "element_at" or "try_element_at")
        {
            var container = Expression();
            Expect(",");
            var key = Expression();
            Expect(")");
            return new() { ["op"] = function, ["arg"] = container, ["key"] = key };
        }
        if (function == "struct")
        {
            var args = new JsonArray();
            var names = new JsonArray();
            bool hasName = false;
            if (!At(")"))
            {
                do
                {
                    var expr = Expression();
                    args.Add(expr);
                    if (Take("AS"))
                    {
                        names.Add(Identifier());
                        hasName = true;
                    }
                    else names.Add(null);
                } while (Take(","));
            }
            Expect(")");
            var node = new JsonObject { ["op"] = "struct", ["args"] = args };
            if (hasName) node["names"] = names;
            return node;
        }
        if (function == "if")
        {
            var condition = Expression();
            Expect(",");
            var whenTrue = Expression();
            Expect(",");
            var whenFalse = Expression();
            Expect(")");
            return If(condition, whenTrue, whenFalse);
        }

        var arguments = new JsonArray();
        if (!At(")"))
        {
            do { arguments.Add(Expression()); } while (Take(","));
        }
        Expect(")");
        return new() { ["op"] = function == "substr" ? "substring" : function, ["args"] = arguments };
    }

    private JsonObject SearchedCase()
    {
        Expect("CASE");
        var clauses = new List<(JsonObject Condition, JsonObject Value)>();
        do
        {
            Expect("WHEN");
            var condition = Expression();
            Expect("THEN");
            clauses.Add((condition, Expression()));
            if (nesting + clauses.Count > 48) throw Error("SQL expression is too deeply nested");
        } while (At("WHEN"));

        var result = Take("ELSE") ? Expression() : Literal(null);
        Expect("END");
        for (int i = clauses.Count - 1; i >= 0; i--)
            result = If(clauses[i].Condition, clauses[i].Value, result);
        return result;
    }

    private static JsonObject If(JsonObject condition, JsonObject whenTrue, JsonObject whenFalse) =>
        new() { ["op"] = "if", ["arg"] = condition, ["left"] = whenTrue, ["right"] = whenFalse };

    private int TypeParameter()
    {
        if (Current.Kind != "num" || !int.TryParse(Current.Text, NumberStyles.None, CultureInfo.InvariantCulture, out var value))
            throw Error("Expected a nonnegative integer type parameter");
        index++;
        return value;
    }
}
