using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace QEngine;

/// <summary>Lowers the local SELECT dialect to the same relational operators as the DataFrame API.</summary>
public sealed partial class SqlPlanner
{
    private readonly record struct Token(string Text, string Kind, int Offset);
    private sealed record Item(string Name, JsonObject Expression);
    private readonly List<Token> tokens = [];
    // Versioned Iceberg mutation plans must retain their literal types and
    // exact replay JSON. Only SELECT (including catalog reads) opts in.
    private readonly bool queryNumbers;
    private int index;
    private int nesting;
    private Func<string, JsonObject>? subqueryTables;
    private List<string> orderAliases = [];
    private int orderSources;
    private Token Current => tokens[index];

    // Anchor every token to the preceding match. An unrecognized character is a syntax error.
    [GeneratedRegex("""\G(?:(?<space>\s+|--[^\r\n]*)|(?<quoted>`(?:``|[^`])*`)|(?<str>'(?:''|[^'])*')|(?<num>(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?(?:[bB]?[dD])?)|(?<id>[A-Za-z_][A-Za-z_0-9]*)|(?<sym><=|>=|<>|!=|[.(),;/*%+=<>-]))""", RegexOptions.CultureInvariant)]
    private static partial Regex Lexer();

    private SqlPlanner(string sql, bool queryNumbers = false)
    {
        this.queryNumbers = queryNumbers;
        int offset = 0;
        foreach (Match match in Lexer().Matches(sql))
        {
            offset += match.Length;
            if (match.Groups["space"].Success) continue;
            var kind = match.Groups["id"].Success ? "id" : match.Groups["quoted"].Success ? "quoted"
                : match.Groups["str"].Success ? "str" : match.Groups["num"].Success ? "num" : "sym";
            if (kind == "num" && offset < sql.Length && (char.IsAsciiLetter(sql[offset]) || sql[offset] == '_'))
                throw new FormatException($"Unsupported numeric literal at position {match.Index}.");
            tokens.Add(new(match.Value, kind, match.Index));
            if (tokens.Count > 4096) throw new FormatException("SQL exceeds the 4096-token limit.");
        }
        if (offset != sql.Length) throw new FormatException($"Unexpected SQL character at offset {offset}.");
        tokens.Add(new("", "end", offset));
    }

    public static JsonObject Parse(string sql, Func<string, JsonObject>? resolveTable = null)
        => new SqlPlanner(sql, queryNumbers: true).Select(resolveTable ?? (name => new JsonObject { ["op"] = "scan", ["name"] = name }));

    /// <summary>Parse exactly one scalar expression. The caller binds it against the target schema.</summary>
    public static JsonObject ParsePredicate(string sql)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);
        if (sql.Length > 65_536) throw new FormatException("SQL predicate exceeds 65536 characters.");
        var parser = new SqlPlanner(sql);
        var predicate = parser.Expression();
        if (parser.Current.Kind != "end") throw parser.Error("Expected end of predicate");
        return predicate;
    }

    /// <summary>Return a logical plan with unresolved catalog identifiers for the session to pin.</summary>
    public static JsonObject ParseCatalogQuery(string sql)
    {
        var parser = new SqlPlanner(sql, queryNumbers: true);
        return parser.Select(parser.CatalogRelation);
    }

    private JsonObject CatalogRelation(string first)
    {
        var parts = new JsonArray(first);
        while (Take(".")) parts.Add(Identifier());
        var relation = new JsonObject { ["op"] = "table", ["identifier"] = parts };
        if (Take("VERSION"))
        {
            Expect("AS");
            Expect("OF");
            if (Current.Kind != "num" || !long.TryParse(Current.Text, NumberStyles.None,
                    CultureInfo.InvariantCulture, out long snapshot) || snapshot <= 0)
                throw Error("Expected a positive 64-bit snapshot ID");
            relation["snapshotId"] = Current.Text;
            index++;
        }
        return relation;
    }

    private bool At(string value) => Current.Kind is "id" or "sym" &&
        Current.Text.Equals(value, StringComparison.OrdinalIgnoreCase);
    private bool Take(string value)
    {
        if (!At(value)) return false;
        index++;
        return true;
    }
    private FormatException Error(string message) => new($"{message} at SQL offset {Current.Offset}.");
    private void Expect(string value)
    {
        if (!Take(value)) throw Error($"Expected '{value}'");
    }
    private string Identifier()
    {
        var token = Current;
        if (token.Kind is not ("id" or "quoted")) throw Error("Expected an identifier");
        index++;
        return token.Kind == "quoted" ? token.Text[1..^1].Replace("``", "`") : token.Text;
    }

    private JsonObject Select(Func<string, JsonObject> resolveTable)
    {
        var input = QueryBody(resolveTable);
        Take(";");
        if (Current.Kind != "end") throw Error($"Unexpected token '{Current.Text}'");
        ValidateDepth(input);
        return input;
    }

    // The precedence loop builds a left-deep tree without recursive calls.
    // Check that tree before JSON serialization or recursive expression binding.
    private void ValidateDepth(JsonObject root)
    {
        var pending = new Stack<(JsonNode Node, int Depth)>();
        pending.Push((root, 1));
        while (pending.TryPop(out var entry))
        {
            if (entry.Depth > 64) throw Error("SQL plan is too deeply nested");
            if (entry.Node is JsonArray array)
            {
                foreach (var child in array)
                    if (child is JsonObject or JsonArray) pending.Push((child, entry.Depth + 1));
            }
            else if (entry.Node is JsonObject node)
            {
                foreach (var child in node)
                    if (child.Value is JsonObject or JsonArray) pending.Push((child.Value, entry.Depth + 1));
            }
        }
    }

    private JsonObject QueryBody(Func<string, JsonObject> resolveTable)
    {
        var input = Intersections(resolveTable);
        while (At("UNION") || At("EXCEPT") || At("MINUS"))
        {
            bool union = Take("UNION");
            if (!union && !Take("EXCEPT")) Expect("MINUS");
            bool all = SetQuantifier();
            var right = Intersections(resolveTable);
            if (!union)
                input = new() { ["op"] = "except", ["all"] = all, ["left"] = input, ["right"] = right };
            else
            {
                input = new() { ["op"] = "union", ["left"] = input, ["right"] = right };
                if (!all) input = new() { ["op"] = "distinct", ["input"] = input };
            }
        }
        return OrderAndLimit(input);
    }

    // INTERSECT binds more tightly than UNION and EXCEPT, including their ALL forms.
    private JsonObject Intersections(Func<string, JsonObject> resolveTable)
    {
        var input = SetOperand(resolveTable);
        while (Take("INTERSECT"))
        {
            bool all = SetQuantifier();
            input = new() { ["op"] = "intersect", ["all"] = all, ["left"] = input, ["right"] = SetOperand(resolveTable) };
        }
        return input;
    }

    private bool SetQuantifier()
    {
        if (Take("ALL")) return true;
        Take("DISTINCT");
        return false;
    }

    private JsonObject SetOperand(Func<string, JsonObject> resolveTable)
    {
        if (!Take("(")) return SelectTerm(resolveTable);
        if (++nesting > 24) throw Error("SQL set operand is too deeply nested");
        var input = QueryBody(resolveTable);
        nesting--;
        Expect(")");
        return input;
    }

    private JsonObject TableSource(Func<string, JsonObject> resolveTable, List<string>? aliases = null)
    {
        string? name = null;
        JsonObject input;
        if (!Take("(")) { name = Identifier(); input = resolveTable(name); }
        else
        {
            if (++nesting > 24) throw Error("SQL derived table is too deeply nested");
            input = QueryBody(resolveTable);
            nesting--;
            Expect(")");
        }
        bool explicitAlias = Take("AS") || CanBeTableAlias();
        string? alias = explicitAlias ? Identifier() : name;
        if (alias is not null && aliases is not null && !aliases.Contains(alias, StringComparer.OrdinalIgnoreCase))
            aliases.Add(alias);
        else if (explicitAlias && alias is not null && aliases is not null) throw Error($"Duplicate table alias '{alias}'");
        return input;
    }

    private JsonObject SelectTerm(Func<string, JsonObject> resolveTable)
    {
        Expect("SELECT");
        subqueryTables = resolveTable;
        bool distinct = Take("DISTINCT");
        bool star = Take("*");
        List<Item> items = [];
        if (!star || Take(","))
        {
            if (star)
            {
                items.Add(new("*", new JsonObject { ["star"] = true }));
                star = false;
            }
            do { items.Add(Take("*") ? new("*", new JsonObject { ["star"] = true }) : SelectItem()); } while (Take(","));
        }
        bool hasSource = Take("FROM");
        if (!hasSource && (star || items.Any(item => item.Expression.ContainsKey("star"))))
            throw Error("SELECT * requires a FROM clause");
        List<string> aliases = [];
        int sources = hasSource ? 1 : 0;
        var input = hasSource ? TableSource(resolveTable, aliases) : new JsonObject { ["op"] = "oneRow" };
        while (hasSource && (At("LEFT") || At("RIGHT") || At("FULL") || At("CROSS") || At("INNER") || At("JOIN") || At("SEMI") || At("ANTI")))
        {
            bool cross = Take("CROSS");
            bool left = !cross && Take("LEFT");
            bool rightJoin = !cross && !left && Take("RIGHT");
            bool full = !cross && !left && !rightJoin && Take("FULL");
            string how;
            if (cross) how = "cross";
            else if (Take("SEMI")) how = "left_semi";
            else if (Take("ANTI")) how = "left_anti";
            else if (left) { Take("OUTER"); how = "left"; }
            else if (rightJoin) { Take("OUTER"); how = "right"; }
            else if (full) { Take("OUTER"); how = "full"; }
            else { Take("INNER"); how = "inner"; }
            Expect("JOIN");
            var right = TableSource(resolveTable, aliases);
            sources++;
            if (cross)
            {
                input = new() { ["op"] = "join", ["left"] = input, ["right"] = right,
                    ["keys"] = new JsonArray(), ["how"] = "cross" };
                continue;
            }
            Expect("USING");
            Expect("(");
            var keys = Identifiers();
            Expect(")");
            input = new() { ["op"] = "join", ["left"] = input, ["right"] = right,
                ["keys"] = Strings(keys), ["how"] = how };
        }

        if (Take("WHERE")) input = LowerSubqueryWhere(input, Expression(), aliases, sources);
        foreach (var item in items) NormalizeScope(item.Expression, aliases, sources);
        List<string> groups = [];
        if (Take("GROUP"))
        {
            Expect("BY");
            do
            {
                var column = ColumnReference();
                NormalizeScope(column, aliases, sources);
                groups.Add(column["col"]!.GetValue<string>());
            } while (Take(","));
        }
        JsonObject? having = Take("HAVING") ? AggregateScalar() : null;
        if (having is not null) NormalizeScope(having, aliases, sources);
        if (groups.Count > 0 || items.Any(item => ContainsAggregate(item.Expression)) ||
            having is not null && ContainsAggregate(having))
        {
            if (star) throw Error("Select the grouping columns explicitly");
            input = GroupedSelect(input, groups, items, having);
        }
        else if (having is not null)
            throw Error("HAVING requires a grouped or aggregate query");
        if (!star)
        {
            var columns = new JsonArray();
            foreach (var item in items)
                columns.Add(item.Expression?.ContainsKey("star") == true ? new JsonObject { ["star"] = true }
                    : new JsonObject { ["name"] = item.Name, ["expr"] = item.Expression });
            input = new() { ["op"] = "project", ["input"] = input, ["columns"] = columns };
        }

        orderAliases = aliases;
        orderSources = sources;
        return distinct ? new() { ["op"] = "distinct", ["input"] = input } : input;
    }

    private JsonObject OrderAndLimit(JsonObject input)
    {
        if (Take("ORDER"))
        {
            Expect("BY");
            var keys = new JsonArray();
            do { keys.Add(OrderKey(scoped: true)); } while (Take(","));
            input = new() { ["op"] = "sort", ["input"] = input, ["keys"] = keys };
        }
        if (Take("LIMIT"))
        {
            if (Current.Kind != "num" || !int.TryParse(Current.Text, NumberStyles.None, CultureInfo.InvariantCulture, out int count))
                throw Error("LIMIT requires a nonnegative 32-bit integer");
            index++;
            input = new() { ["op"] = "limit", ["input"] = input, ["count"] = count };
        }
        return input;
    }

    private Item SelectItem()
    {
        int start = index;
        var expression = AggregateScalar();
        string name = Take("AS") ? Identifier() : expression["col"]?.GetValue<string>() ??
            expression["aggregateName"]?.GetValue<string>() ??
            string.Join(" ", tokens.GetRange(start, index - start).Select(t => t.Text));
        return new(name, expression);
    }

    private List<string> Identifiers()
    {
        List<string> ids = [];
        do { ids.Add(Identifier()); } while (Take(","));
        return ids;
    }
    private static JsonArray Strings(IEnumerable<string> values) =>
        new(values.Select(s => (JsonNode?)JsonValue.Create(s)).ToArray());
    private static JsonObject Column(string name) => new() { ["col"] = name };
    private static JsonObject Literal(JsonNode? value) => new() { ["lit"] = value };
    private static JsonObject Binary(string op, JsonObject left, JsonObject right) =>
        new() { ["op"] = op, ["left"] = left, ["right"] = right };
    private static JsonObject Unary(string op, JsonObject value) => new() { ["op"] = op, ["arg"] = value };

    private (int Priority, string Op) Infix() => Current.Text.ToUpperInvariant() switch
    {
        "OR" => (1, "or"), "AND" => (2, "and"),
        "=" => (3, "eq"), "<>" or "!=" => (3, "ne"), "<" => (3, "lt"),
        "<=" => (3, "le"), ">" => (3, "gt"), ">=" => (3, "ge"),
        "+" => (4, "add"), "-" => (4, "sub"), "*" => (5, "mul"), "/" => (5, "div"), "%" => (5, "mod"), _ => (0, "")
    };

    private JsonObject Expression(int minimum = 1)
    {
        if (++nesting > 48) throw Error("SQL expression is too deeply nested");
        JsonObject value;
        if (Take("NOT")) value = Unary("not", Expression(3));
        else if (queryNumbers && At("+") && tokens[index + 1].Kind == "num") { index++; value = Number(""); }
        else if (Take("-")) value = Current.Kind == "num" ? Number("-") : Unary("negate", Expression(6));
        else if (Take("EXISTS")) { Expect("("); value = new() { ["existsSubquery"] = Subquery() }; }
        else if (Take("("))
        {
            if (At("SELECT")) value = new() { ["scalarSubquery"] = Subquery() };
            else { value = Expression(); Expect(")"); }
        }
        else if (Take("NULL")) value = Literal(null);
        else if (Take("TRUE")) value = Literal(true);
        else if (Take("FALSE")) value = Literal(false);
        else if (At("CASE") && tokens[index + 1].Text.Equals("WHEN", StringComparison.OrdinalIgnoreCase)) value = SearchedCase();
        else if (IsWindowFunction()) value = WindowExpression();
        else if (IsScalarFunction()) value = ScalarFunction();
        else if (IsAggregateFunction()) value = AggregateExpression();
        else if ((At("DATE") || At("TIMESTAMP")) && tokens[index + 1].Kind == "str") value = TemporalLiteral();
        else if (Current.Kind == "str") value = Literal(tokens[index++].Text[1..^1].Replace("''", "'"));
        else if (Current.Kind == "num") value = Number("");
        else value = ColumnReference();

        while (true)
        {
            if (minimum <= 3 && (At("IN") || At("BETWEEN") || At("LIKE") || At("NOT")))
            {
                value = Predicate(value);
                continue;
            }
            if (minimum <= 3 && Take("IS"))
            {
                bool negate = Take("NOT");
                Expect("NULL");
                value = Unary(negate ? "isnotnull" : "isnull", value);
                continue;
            }
            var (priority, op) = Infix();
            if (priority < minimum) break;
            index++;
            value = Binary(op, value, Expression(priority + 1));
            if (queryNumbers && priority >= 3) value["sqlNumeric"] = true;
        }
        nesting--;
        return value;
    }

    private JsonObject Number(string sign)
    {
        var number = sign + tokens[index++].Text;
        if (number.EndsWith("BD", StringComparison.OrdinalIgnoreCase)) return DecimalLiteral(number[..^2]);
        // Preserve the written precision and scale until the decimal binder.
        // Exponent notation and an explicit D suffix select binary64.
        if (number.EndsWith('d') || number.EndsWith('D'))
        {
            if (!queryNumbers) throw Error("Double suffix requires SELECT");
            number = number[..^1];
        }
        else if (number.IndexOfAny(['e', 'E']) < 0)
        {
            if (!number.Contains('.'))
            {
                if (long.TryParse(number, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var integer))
                    return Literal(integer);
                if (!queryNumbers) throw Error("Integer literal is outside Int64");
            }
            if (queryNumbers) return DecimalLiteral(number);
        }
        if (double.TryParse(number, NumberStyles.Float, CultureInfo.InvariantCulture, out var real) && double.IsFinite(real))
        {
            // The wire distinguishes integer and floating literals by their JSON spelling.
            string formatted = real.ToString("R", CultureInfo.InvariantCulture);
            if (formatted.IndexOfAny(['.', 'E', 'e']) < 0) formatted += ".0";
            return Literal(JsonNode.Parse(formatted));
        }
        throw Error("Invalid floating point literal");
    }
}
