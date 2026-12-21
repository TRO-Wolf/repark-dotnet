using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;

namespace QEngine;

/// <summary>A statement token. Kind is word, quoted, string, number, symbol or end.</summary>
internal readonly record struct SqlStatementToken(string Kind, string Text, int Offset);

/// <summary>
/// Splits one Spark SQL statement into tokens. Comments are blanked in <see cref="Cleaned"/>
/// with offsets and line breaks preserved, because the native SELECT dialect has no block comments.
/// </summary>
internal sealed partial class SqlStatementLexer
{
    internal const int MaxTextLength = 1 << 20;
    internal const int MaxTokens = 4096;

    private static readonly HashSet<string> StatementKeywords = new(StringComparer.Ordinal)
    {
        "INSERT", "CREATE", "ALTER", "DELETE", "UPDATE", "MERGE", "SHOW", "DROP", "DESCRIBE", "DESC",
        "USE", "TRUNCATE", "CALL", "OPTIMIZE", "CLEAR", "REFRESH",
    };

    [GeneratedRegex("""\G(?:(?<quoted>`(?:``|[^`])*`)|(?<string>'(?:''|[^'])*')|(?<number>(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?(?:[bB][dD])?)|(?<word>[A-Za-z_][A-Za-z_0-9]*)|(?<symbol>=>|<=|>=|<>|!=|[.(),;/*%+=<>:\[\]-]))""", RegexOptions.CultureInvariant)]
    private static partial Regex Token();

    [GeneratedRegex(@"\G\s+", RegexOptions.CultureInvariant)]
    private static partial Regex Space();

    public string Cleaned { get; }
    public IReadOnlyList<SqlStatementToken> Tokens { get; }

    private SqlStatementLexer(string cleaned, List<SqlStatementToken> tokens)
    {
        Cleaned = cleaned;
        Tokens = tokens;
    }

    /// <summary>True when the first token is a statement keyword. Queries return false.</summary>
    public static bool StartsStatement(string sql)
    {
        int offset = 0;
        while (offset < sql.Length)
        {
            int end = SkipTrivia(sql, offset);
            if (end == offset) break;
            offset = end;
        }
        var match = Token().Match(sql, offset);
        return match.Success && match.Groups["word"].Success
            && StatementKeywords.Contains(match.Value.ToUpperInvariant());
    }

    public static SqlStatementLexer Lex(string sql)
    {
        if (sql.Length > MaxTextLength || Encoding.UTF8.GetByteCount(sql) > MaxTextLength)
            throw SqlStatementException.Invalid("SQL write exceeds the 1 MiB text limit");
        var tokens = new List<SqlStatementToken>();
        var cleaned = new StringBuilder(sql.Length);
        int offset = 0;
        while (offset < sql.Length)
        {
            int end = SkipTrivia(sql, offset);
            if (end != offset)
            {
                // Preserve offsets and newlines while removing comments the native
                // SELECT dialect does not accept. Never examine quoted token text.
                for (int i = offset; i < end; i++)
                    cleaned.Append(sql[i] is '\r' or '\n' ? sql[i] : ' ');
                offset = end;
                continue;
            }
            var match = Token().Match(sql, offset);
            if (!match.Success)
                throw SqlStatementException.Invalid($"Unexpected SQL character at offset {offset}");
            string kind = match.Groups["quoted"].Success ? "quoted" : match.Groups["string"].Success ? "string"
                : match.Groups["number"].Success ? "number" : match.Groups["word"].Success ? "word" : "symbol";
            tokens.Add(new(kind, match.Value, offset));
            if (tokens.Count > MaxTokens)
                throw SqlStatementException.Invalid("SQL write exceeds the 4096-token limit");
            cleaned.Append(match.Value);
            offset += match.Length;
        }
        if (tokens.Count > 0 && tokens[^1] is { Kind: "symbol", Text: ";" })
            tokens.RemoveAt(tokens.Count - 1);
        if (tokens.Any(token => token is { Kind: "symbol", Text: ";" }))
            throw SqlStatementException.Invalid("SQL writes accept exactly one statement");
        tokens.Add(new("end", "", sql.Length));
        return new(cleaned.ToString(), tokens);
    }

    private static int SkipTrivia(string sql, int offset)
    {
        if (string.CompareOrdinal(sql, offset, "--", 0, 2) == 0)
        {
            int end = offset + 2;
            while (end < sql.Length && sql[end] is not ('\r' or '\n')) end++;
            return end;
        }
        if (string.CompareOrdinal(sql, offset, "/*", 0, 2) == 0)
        {
            int close = sql.IndexOf("*/", offset + 2, StringComparison.Ordinal);
            if (close < 0 || sql.IndexOf("/*", offset + 2, close - offset - 2, StringComparison.Ordinal) >= 0)
                throw SqlStatementException.Invalid("Unterminated or nested SQL block comment");
            return close + 2;
        }
        var space = Space().Match(sql, offset);
        return space.Success ? offset + space.Length : offset;
    }

    /// <summary>Format a string as Python's repr does, so messages match the earlier client.</summary>
    internal static string Repr(string value)
    {
        char quote = value.Contains('\'') && !value.Contains('"') ? '"' : '\'';
        var builder = new StringBuilder(value.Length + 2).Append(quote);
        foreach (char c in value)
        {
            switch (c)
            {
                case '\\': builder.Append(@"\\"); break;
                case '\n': builder.Append(@"\n"); break;
                case '\r': builder.Append(@"\r"); break;
                case '\t': builder.Append(@"\t"); break;
                default:
                    if (c == quote) builder.Append('\\').Append(c);
                    else if (c < 32 || c == 127) builder.Append(CultureInfo.InvariantCulture, $"\\x{(int)c:x2}");
                    else builder.Append(c);
                    break;
            }
        }
        return builder.Append(quote).ToString();
    }
}

/// <summary>Walks statement tokens. Matching rules and error texts follow the earlier Python envelope.</summary>
internal sealed class SqlStatementCursor(SqlStatementLexer lexer)
{
    private readonly IReadOnlyList<SqlStatementToken> tokens = lexer.Tokens;
    public int Index;

    public string Cleaned => lexer.Cleaned;
    public SqlStatementToken Current => tokens[Index];
    public SqlStatementToken Peek(int ahead) => tokens[Math.Min(Index + ahead, tokens.Count - 1)];
    public bool AtEnd => Current.Kind == "end";

    public bool Take(string text)
    {
        var token = Current;
        if (token.Kind is "word" or "symbol" && token.Text.ToUpperInvariant() == text)
        {
            Index++;
            return true;
        }
        return false;
    }

    public bool AtWord(string text) => Current.Kind == "word" && Current.Text.ToUpperInvariant() == text;

    public bool AtSymbol(string text) => Current.Kind == "symbol" && Current.Text == text;

    public void Expect(string text)
    {
        if (!Take(text))
            throw SqlStatementException.Unsupported($"Expected {text} at SQL offset {Current.Offset}");
    }

    public string Identifier()
    {
        var token = Current;
        if (token.Kind is not ("word" or "quoted"))
            throw SqlStatementException.Invalid($"Expected an identifier at SQL offset {token.Offset}");
        Index++;
        string name = token.Kind == "quoted" ? token.Text[1..^1].Replace("``", "`") : token.Text;
        if (name.Length == 0 || name.Any(c => c < 32 || c == 127))
            throw SqlStatementException.Invalid("Expected a nonempty identifier without control characters");
        return name;
    }

    /// <summary>Dotted identifier parts as written. Resolution against catalogs happens at execution.</summary>
    public string[] Target()
    {
        var parts = new List<string> { Identifier() };
        while (Take(".")) parts.Add(Identifier());
        return [.. parts];
    }

    public string[] FieldPath()
    {
        var parts = Target();
        if (parts.Any(part => part.Contains('.')))
            throw SqlStatementException.Invalid("Column paths require separate identifier components without literal dots");
        return parts;
    }

    public string Alias(string fallback, string following)
    {
        if (Take("AS")) return Identifier();
        var token = Current;
        if (token.Kind == "quoted" || (token.Kind == "word" && token.Text.ToUpperInvariant() != following))
            return Identifier();
        return fallback;
    }

    public long UnsignedInteger()
    {
        var token = Current;
        if (token.Kind != "number" || !token.Text.All(char.IsAsciiDigit)
            || !long.TryParse(token.Text, NumberStyles.None, CultureInfo.InvariantCulture, out long value))
            throw SqlStatementException.Invalid($"Expected an unsigned integer at SQL offset {token.Offset}");
        Index++;
        return value;
    }

    public void Finish()
    {
        if (!AtEnd)
            throw SqlStatementException.Unsupported($"Unexpected SQL clause at SQL offset {Current.Offset}");
    }

    public IReadOnlyList<string>? Columns()
    {
        if (!Take("(")) return null;
        var names = new List<string> { Identifier() };
        while (Take(",")) names.Add(Identifier());
        Expect(")");
        if (names.Distinct(StringComparer.Ordinal).Count() != names.Count)
            throw SqlStatementException.Invalid("INSERT column list contains duplicate columns");
        return names;
    }

    public string StringLiteral()
    {
        var token = Current;
        if (token.Kind != "string")
            throw SqlStatementException.Invalid($"Expected a single-quoted string literal at SQL offset {token.Offset}");
        Index++;
        string value = token.Text[1..^1].Replace("''", "'");
        if (value.Any(c => c < 32 || c == 127))
            throw SqlStatementException.Invalid("String literal cannot contain control characters");
        return value;
    }

    public string PropertyValue()
    {
        var token = Current;
        if (token.Kind == "string") return StringLiteral();
        if (token.Kind == "symbol" && token.Text is "+" or "-")
        {
            Index++;
            var number = Current;
            if (number.Kind != "number")
                throw SqlStatementException.Invalid(
                    $"Expected a numeric property literal after {SqlStatementLexer.Repr(token.Text)} at SQL offset {number.Offset}");
            Index++;
            return token.Text + number.Text;
        }
        if (token.Kind == "number")
        {
            Index++;
            return token.Text;
        }
        if (token.Kind == "word" && token.Text.ToUpperInvariant() is "TRUE" or "FALSE")
        {
            Index++;
            return token.Text.ToLowerInvariant();
        }
        throw SqlStatementException.Invalid(
            $"Expected a string, numeric, or boolean property literal at SQL offset {token.Offset}");
    }

    public Dictionary<string, string> PropertyMap()
    {
        Expect("(");
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        while (true)
        {
            string key = StringLiteral();
            if (key.Length == 0 || key != key.Trim())
                throw SqlStatementException.Invalid("Expected a nonempty table property key");
            Expect("=");
            string value = PropertyValue();
            if (!properties.TryAdd(key, value))
                throw SqlStatementException.Invalid($"Duplicate table property {SqlStatementLexer.Repr(key)}");
            if (!Take(",")) break;
        }
        Expect(")");
        return properties;
    }

    public List<string> PropertyKeys()
    {
        Expect("(");
        var keys = new List<string>();
        while (true)
        {
            string key = StringLiteral();
            if (key.Length == 0 || key != key.Trim())
                throw SqlStatementException.Invalid("Expected a nonempty table property key");
            if (!keys.Contains(key)) keys.Add(key);
            if (!Take(",")) break;
        }
        Expect(")");
        return keys;
    }

    /// <summary>The rest of the statement from the current SELECT, WITH or VALUES keyword.</summary>
    public string Select()
    {
        if (Current.Kind != "word" || Current.Text.ToUpperInvariant() is not ("SELECT" or "WITH" or "VALUES"))
            throw SqlStatementException.Unsupported(
                "Iceberg SQL writes require a native SELECT, WITH, or VALUES query; extra clauses are unsupported");
        return Cleaned[Current.Offset..];
    }

    public string ParenthesizedSql()
    {
        Expect("(");
        int start = Current.Offset;
        int depth = 1;
        while (!AtEnd)
        {
            var token = Current;
            if (token is { Kind: "symbol", Text: "(" }) depth++;
            else if (token is { Kind: "symbol", Text: ")" } && --depth == 0)
            {
                Index++;
                string inner = Cleaned[start..token.Offset].Trim();
                if (inner.Length == 0)
                    throw SqlStatementException.Invalid("Expected a nonempty SQL subquery inside parentheses");
                return inner;
            }
            Index++;
        }
        throw SqlStatementException.Invalid("Unterminated '(' in SQL subquery");
    }

    public string DeletePredicate()
    {
        if (!Take("WHERE"))
        {
            if (!AtEnd)
                throw SqlStatementException.Unsupported($"Unsupported DELETE clause at SQL offset {Current.Offset}");
            return "true";
        }
        return RemainingClause("DELETE WHERE requires a predicate");
    }

    /// <summary>
    /// Only the envelope is parsed here. Native binding owns the predicate and
    /// assignment grammar, types and SQL three-valued truth semantics.
    /// </summary>
    public string RemainingClause(string emptyMessage)
    {
        if (AtEnd) throw SqlStatementException.Invalid(emptyMessage);
        int start = Current.Offset;
        var last = tokens[^2];
        return Cleaned[start..(last.Offset + last.Text.Length)];
    }
}
