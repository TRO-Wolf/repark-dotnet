namespace QEngine;

/// <summary>
/// Parses the Spark SQL statements that the Python client previously recognized in its write envelope:
/// session commands, SHOW, DESCRIBE, namespace and table DDL, ALTER TABLE, CALL procedures and Iceberg DML.
/// </summary>
public static partial class SqlStatementParser
{
    /// <summary>True when the text starts with a statement keyword rather than a query.</summary>
    public static bool IsStatement(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return SqlStatementLexer.StartsStatement(sql);
    }

    /// <summary>The upper-cased first keyword of a statement, or null for a query.</summary>
    public static string? LeadingKeyword(string sql)
    {
        if (!IsStatement(sql)) return null;
        var lexer = SqlStatementLexer.Lex(sql);
        return lexer.Tokens[0].Text.ToUpperInvariant();
    }

    /// <summary>Parse exactly one statement. The caller has already established that the text is a statement.</summary>
    public static SqlStatement Parse(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        var c = new SqlStatementCursor(SqlStatementLexer.Lex(sql));
        if (c.Take("CLEAR"))
        {
            c.Expect("CACHE");
            c.Finish();
            return new ClearCacheStatement();
        }
        if (c.Take("REFRESH"))
        {
            c.Expect("TABLE");
            var name = c.FieldPath();
            c.Finish();
            return new RefreshTableStatement(name);
        }
        if (c.Take("MERGE")) return Merge(c);
        if (c.Take("SHOW")) return Show(c);
        if (c.Take("USE")) return Use(c);
        if (c.Take("DROP")) return Drop(c);
        if (c.Take("DESCRIBE") || c.Take("DESC")) return Describe(c);
        if (c.Take("ALTER")) return Alter(c);
        if (c.Take("TRUNCATE"))
        {
            c.Expect("TABLE");
            var table = c.Target();
            c.Finish();
            return new TruncateTableStatement(table);
        }
        if (c.Take("CALL")) return Call(c);
        if (c.Take("OPTIMIZE"))
        {
            var table = c.Target();
            c.Finish();
            return new OptimizeStatement(table);
        }
        if (c.Take("DELETE")) return Delete(c);
        if (c.Take("UPDATE")) return Update(c);
        if (c.Take("INSERT")) return Insert(c);
        c.Expect("CREATE");
        return Create(c);
    }

    private static MergeStatement Merge(SqlStatementCursor c)
    {
        c.Expect("INTO");
        var table = c.Target();
        string targetAlias = c.Alias(table[^1], "USING");
        c.Expect("USING");
        string[]? sourceTable = null;
        string? sourceQuery = null;
        IReadOnlyList<string>? columnAliases = null;
        string sourceAlias;
        if (c.AtSymbol("("))
        {
            sourceQuery = c.ParenthesizedSql();
            sourceAlias = c.Alias("__merge_source", "ON");
            if (c.AtSymbol("(")) columnAliases = c.Columns();
        }
        else
        {
            sourceTable = c.FieldPath();
            sourceAlias = c.Alias(sourceTable[^1], "ON");
        }
        c.Expect("ON");
        // The native host owns ON and action binding. Pass the offset-preserving
        // clause through without parsing any action expressions here.
        string clause = c.RemainingClause("MERGE ON requires a condition and actions");
        return new MergeStatement(table, targetAlias, sourceTable, sourceQuery, sourceAlias, columnAliases, clause);
    }

    private static SqlStatement Show(SqlStatementCursor c)
    {
        if (c.Take("TBLPROPERTIES"))
        {
            var table = c.FieldPath();
            string? key = null;
            if (c.Take("("))
            {
                key = c.StringLiteral();
                c.Expect(")");
            }
            c.Finish();
            return new ShowTablePropertiesStatement(table, key);
        }
        if (c.Take("PARTITIONS"))
        {
            var table = c.FieldPath();
            c.Finish();
            return new ShowPartitionsStatement(table);
        }
        if (c.Take("CREATE"))
        {
            c.Expect("TABLE");
            var table = c.FieldPath();
            c.Finish();
            return new ShowCreateTableStatement(table);
        }
        if (c.Take("CATALOGS"))
        {
            c.Finish();
            return new ShowCatalogsStatement();
        }
        if (c.Take("NAMESPACES") || c.Take("SCHEMAS"))
        {
            string[] parts = c.Take("IN") || c.Take("FROM") ? c.FieldPath() : [];
            c.Finish();
            return new ShowNamespacesStatement(parts);
        }
        if (c.Take("TABLES"))
        {
            string[] parts = c.Take("IN") || c.Take("FROM") ? c.FieldPath() : [];
            c.Finish();
            return new ShowTablesStatement(parts);
        }
        if (c.Take("VIEWS"))
        {
            c.Finish();
            return new ShowViewsStatement();
        }
        throw SqlStatementException.Unsupported($"Unsupported SHOW clause at SQL offset {c.Current.Offset}");
    }

    private static UseStatement Use(SqlStatementCursor c)
    {
        var target = c.Take("CATALOG") ? UseTarget.Catalog
            : c.Take("NAMESPACE") || c.Take("SCHEMA") || c.Take("DATABASE") ? UseTarget.Namespace
            : UseTarget.Unqualified;
        var parts = c.FieldPath();
        c.Finish();
        return new UseStatement(target, parts);
    }

    private static SqlStatement Drop(SqlStatementCursor c)
    {
        if (c.Take("NAMESPACE") || c.Take("SCHEMA") || c.Take("DATABASE"))
        {
            bool ifExists = IfExists(c);
            var ns = c.FieldPath();
            c.Finish();
            return new DropNamespaceStatement(ns, ifExists);
        }
        if (c.Take("VIEW"))
        {
            bool ifExists = IfExists(c);
            var view = c.FieldPath();
            c.Finish();
            return new DropViewStatement(view, ifExists);
        }
        c.Expect("TABLE");
        bool tableIfExists = IfExists(c);
        var table = c.FieldPath();
        bool purge = c.Take("PURGE");
        c.Finish();
        return new DropTableStatement(table, tableIfExists, purge);
    }

    private static bool IfExists(SqlStatementCursor c)
    {
        if (!c.Take("IF")) return false;
        c.Expect("EXISTS");
        return true;
    }

    private static SqlStatement Describe(SqlStatementCursor c)
    {
        if (c.Take("NAMESPACE") || c.Take("SCHEMA") || c.Take("DATABASE"))
        {
            bool extendedNamespace = c.Take("EXTENDED");
            var ns = c.FieldPath();
            c.Finish();
            return new DescribeNamespaceStatement(ns, extendedNamespace);
        }
        c.Take("TABLE");
        bool extended = c.Take("EXTENDED") || c.Take("FORMATTED");
        var table = c.FieldPath();
        c.Finish();
        return new DescribeTableStatement(table, extended);
    }

    private static DeleteStatement Delete(SqlStatementCursor c)
    {
        c.Expect("FROM");
        var table = c.Target();
        string? alias = null;
        if (c.Take("AS")) alias = c.Identifier();
        else if (c.Current.Kind is "word" or "quoted" && c.Current.Text.ToUpperInvariant() != "WHERE")
            alias = c.Identifier();
        return new DeleteStatement(table, alias, c.DeletePredicate());
    }

    private static UpdateStatement Update(SqlStatementCursor c)
    {
        var table = c.Target();
        string? alias = null;
        if (c.Take("AS")) alias = c.Identifier();
        else if (c.Current.Kind is "word" or "quoted" && c.Current.Text.ToUpperInvariant() != "SET")
            alias = c.Identifier();
        c.Expect("SET");
        return new UpdateStatement(table, alias, c.RemainingClause("UPDATE SET requires assignments"));
    }

    private static InsertStatement Insert(SqlStatementCursor c)
    {
        SqlInsertMode mode;
        if (c.Take("INTO")) mode = SqlInsertMode.Append;
        else
        {
            c.Expect("OVERWRITE");
            mode = SqlInsertMode.Overwrite;
        }
        c.Take("TABLE");
        var parts = c.Target();
        string? branch = null;
        if (parts.Length >= 2 && parts[^1].StartsWith("branch_", StringComparison.Ordinal) && parts[^1].Length > "branch_".Length)
        {
            branch = parts[^1]["branch_".Length..];
            parts = parts[..^1];
        }
        List<KeyValuePair<string, SqlStaticPartitionValue>>? staticPartition = null;
        if (c.Take("PARTITION"))
        {
            c.Expect("(");
            staticPartition = [];
            while (true)
            {
                string column = c.Identifier();
                c.Expect("=");
                // A repeated column keeps its first position and takes the last value, as a mapping would.
                var value = StaticPartitionValue(c);
                int existing = staticPartition.FindIndex(entry => entry.Key == column);
                if (existing >= 0) staticPartition[existing] = new(column, value);
                else staticPartition.Add(new(column, value));
                if (!c.Take(",")) break;
            }
            c.Expect(")");
        }
        var columns = c.Columns();
        if (columns is not null && staticPartition is not null)
            throw SqlStatementException.Invalid("INSERT static PARTITION cannot be combined with a column list");
        bool byName = false;
        if (c.Take("BY"))
        {
            c.Expect("NAME");
            if (columns is not null || staticPartition is not null)
                throw SqlStatementException.Invalid(
                    "INSERT BY NAME cannot be combined with a column list or static PARTITION clause");
            byName = true;
        }
        return new InsertStatement(mode, parts, branch, staticPartition, columns, byName, c.Select());
    }

    private static SqlStaticPartitionValue StaticPartitionValue(SqlStatementCursor c)
    {
        var token = c.Current;
        if (token.Kind == "string")
        {
            string text = c.StringLiteral();
            return new("'" + text.Replace("'", "''") + "'", new(SqlCallValueKind.String, Text: text));
        }
        if (token.Kind == "number")
        {
            c.Index++;
            return new(token.Text, NumberValue(token));
        }
        if (token.Kind == "word" && token.Text.ToUpperInvariant() is "TRUE" or "FALSE")
        {
            c.Index++;
            bool value = token.Text.ToUpperInvariant() == "TRUE";
            return new(value ? "TRUE" : "FALSE", new(SqlCallValueKind.Boolean, Boolean: value));
        }
        if (token.Kind == "word" && token.Text.ToUpperInvariant() == "DATE")
        {
            c.Index++;
            string date = c.StringLiteral();
            return new($"DATE '{date}'", new(SqlCallValueKind.String, Text: date));
        }
        throw SqlStatementException.Invalid($"Expected a static partition literal at SQL offset {token.Offset}");
    }

    private static SqlStatement Create(SqlStatementCursor c)
    {
        if (c.Take("NAMESPACE") || c.Take("SCHEMA") || c.Take("DATABASE"))
        {
            bool nsIfNotExists = false;
            if (c.Take("IF"))
            {
                c.Expect("NOT");
                c.Expect("EXISTS");
                nsIfNotExists = true;
            }
            var ns = c.FieldPath();
            Dictionary<string, string>? nsProperties = null;
            if (c.Take("WITH"))
            {
                if (!(c.Take("DBPROPERTIES") || c.Take("PROPERTIES")))
                    throw SqlStatementException.Unsupported($"Expected PROPERTIES at SQL offset {c.Current.Offset}");
                nsProperties = c.PropertyMap();
            }
            c.Finish();
            return new CreateNamespaceStatement(ns, nsIfNotExists, nsProperties);
        }

        bool orReplace = false;
        if (c.Take("OR"))
        {
            c.Expect("REPLACE");
            orReplace = true;
        }
        c.Expect("TABLE");
        bool ifNotExists = false;
        if (c.Take("IF"))
        {
            c.Expect("NOT");
            c.Expect("EXISTS");
            if (orReplace)
                throw SqlStatementException.Invalid("CREATE OR REPLACE TABLE cannot be combined with IF NOT EXISTS");
            ifNotExists = true;
        }
        var table = c.Target();
        Apache.Arrow.Schema? columns = c.AtSymbol("(") ? ColumnDefinitions(c) : null;
        bool seenUsing = false;
        IReadOnlyList<SqlPartitionField>? partition = null;
        string? comment = null;
        string? location = null;
        IReadOnlyList<SqlSortField>? writeOrder = null;
        Dictionary<string, string>? properties = null;
        int? formatVersion = null;
        while (true)
        {
            if (!seenUsing && c.Take("USING"))
            {
                c.Expect("ICEBERG");
                seenUsing = true;
            }
            else if (partition is null && c.AtWord("PARTITIONED")) partition = Partition(c);
            else if (comment is null && c.Take("COMMENT")) comment = c.StringLiteral();
            else if (location is null && c.Take("LOCATION")) location = c.StringLiteral();
            else if (writeOrder is null && c.Take("WRITE")) writeOrder = WriteOrder(c);
            else if (properties is null && c.Take("TBLPROPERTIES"))
            {
                properties = c.PropertyMap();
                if (properties.Remove("format-version", out var version))
                {
                    if (version is not ("2" or "3"))
                        throw SqlStatementException.Invalid("Iceberg format-version property must be '2' or '3'");
                    formatVersion = version == "2" ? 2 : 3;
                }
            }
            else break;
        }
        if (comment is not null)
        {
            properties ??= new(StringComparer.Ordinal);
            properties["comment"] = comment;
        }
        string? query = null;
        if (columns is not null) c.Finish();
        else
        {
            c.Expect("AS");
            query = c.Select();
        }
        return new CreateTableStatement(table, orReplace, ifNotExists, columns, partition, location, writeOrder,
            formatVersion, properties, query);
    }

    private static SqlStatement Alter(SqlStatementCursor c)
    {
        c.Expect("TABLE");
        var table = c.Target();
        if (ExtendedAlter(c, table) is { } extended) return extended;
        if (c.Take("SET"))
        {
            c.Expect("TBLPROPERTIES");
            var updates = c.PropertyMap();
            c.Finish();
            return new AlterSetPropertiesStatement(table, updates);
        }
        if (c.Take("UNSET"))
        {
            c.Expect("TBLPROPERTIES");
            if (c.Take("IF")) c.Expect("EXISTS");
            var keys = c.PropertyKeys();
            c.Finish();
            return new AlterUnsetPropertiesStatement(table, keys);
        }
        if (c.AtWord("ADD") || c.AtWord("DROP"))
        {
            int saved = c.Index;
            bool add = c.Take("ADD");
            if (!add) c.Take("DROP");
            if (c.Take("PARTITION"))
            {
                c.Expect("FIELD");
                var (source, transform) = PartitionTerm(c);
                string defaultName = PartitionFields([(source, transform)])[0].Name;
                if (add)
                {
                    string name = c.Take("AS") ? c.Identifier() : defaultName;
                    c.Finish();
                    return new AlterPartitionStatement(table, true, name, source, transform);
                }
                c.Finish();
                return new AlterPartitionStatement(table, false, defaultName, null, null);
            }
            c.Index = saved;
        }
        return new AlterSchemaStatement(table, SchemaChanges(c));
    }

    /// <summary>RENAME TO, WRITE [UN]ORDERED BY and branch or tag DDL. Returns null with the cursor unchanged otherwise.</summary>
    private static SqlStatement? ExtendedAlter(SqlStatementCursor c, string[] table)
    {
        int saved = c.Index;
        if (c.Take("RENAME"))
        {
            if (c.Take("TO"))
            {
                var destination = c.FieldPath();
                c.Finish();
                return new AlterRenameTableStatement(table, destination);
            }
            c.Index = saved;
            return null;
        }
        if (c.Take("WRITE"))
        {
            var fields = WriteOrder(c);
            c.Finish();
            return new AlterWriteOrderStatement(table, fields);
        }
        bool create = c.Take("CREATE");
        bool replace = false;
        bool drop = false;
        if (create)
        {
            if (c.Take("OR"))
            {
                c.Expect("REPLACE");
                replace = true;
            }
        }
        else if (c.Take("REPLACE")) replace = true;
        else if (c.Take("DROP")) drop = true;
        else return null;

        SqlRefKind kind;
        if (c.Take("BRANCH")) kind = SqlRefKind.Branch;
        else if (c.Take("TAG")) kind = SqlRefKind.Tag;
        else
        {
            c.Index = saved;
            return null;
        }
        if (drop)
        {
            bool ifExists = IfExists(c);
            string dropped = c.Identifier();
            c.Finish();
            return new AlterRefStatement(table, SqlRefAction.Drop, kind, dropped, ifExists, false, null, null);
        }
        bool ifNotExists = false;
        if (create && !replace && c.Take("IF"))
        {
            c.Expect("NOT");
            c.Expect("EXISTS");
            ifNotExists = true;
        }
        string name = c.Identifier();
        long? snapshotId = null;
        if (c.Take("AS"))
        {
            c.Expect("OF");
            c.Expect("VERSION");
            snapshotId = c.UnsignedInteger();
        }
        var retention = RefRetention(c, kind == SqlRefKind.Branch);
        c.Finish();
        var action = create ? (replace ? SqlRefAction.CreateOrReplace : SqlRefAction.Create) : SqlRefAction.Replace;
        return new AlterRefStatement(table, action, kind, name, false, ifNotExists, snapshotId, retention);
    }

    private static List<SqlSchemaChange> SchemaChanges(SqlStatementCursor c)
    {
        var changes = new List<SqlSchemaChange>();
        if (c.Take("ADD"))
        {
            if (!c.Take("COLUMN")) c.Expect("COLUMNS");
            bool parenthesized = c.Take("(");
            while (true)
            {
                var path = c.FieldPath();
                changes.Add(new("add", string.Join('.', path), Type: PrimitiveType(c)));
                if (!parenthesized || !c.Take(",")) break;
            }
            if (parenthesized) c.Expect(")");
        }
        else if (c.Take("RENAME"))
        {
            c.Expect("COLUMN");
            var path = c.FieldPath();
            c.Expect("TO");
            string name = c.Identifier();
            if (name.Contains('.'))
                throw SqlStatementException.Invalid("RENAME COLUMN requires a bare sibling name without literal dots");
            changes.Add(new("rename", string.Join('.', path), To: name));
        }
        else if (c.Take("DROP"))
        {
            c.Expect("COLUMN");
            changes.Add(new("drop", string.Join('.', c.FieldPath())));
        }
        else
        {
            c.Expect("ALTER");
            c.Expect("COLUMN");
            var path = c.FieldPath();
            string column = string.Join('.', path);
            if (c.Take("TYPE")) changes.Add(new("promote", column, Type: PrimitiveType(c)));
            else if (c.Take("FIRST")) changes.Add(new("move_first", column));
            else
            {
                c.Expect("AFTER");
                var sibling = c.FieldPath();
                // Spark permits a bare sibling; the native packet always carries a
                // full path. A supplied qualified path must name the same parent.
                if (sibling.Length == 1) sibling = [.. path[..^1], .. sibling];
                if (!path[..^1].SequenceEqual(sibling[..^1], StringComparer.Ordinal))
                    throw SqlStatementException.Invalid("AFTER must name a sibling column");
                changes.Add(new("move_after", column, RelativeTo: string.Join('.', sibling)));
            }
        }
        c.Finish();
        return changes;
    }

    private static CallStatement Call(SqlStatementCursor c)
    {
        var parts = c.FieldPath();
        string? catalog;
        string procedure;
        if (parts.Length == 3 && parts[1].ToLowerInvariant() == "system")
        {
            catalog = parts[0];
            procedure = parts[2].ToLowerInvariant();
        }
        else if (parts.Length == 2 && parts[0].ToLowerInvariant() == "system")
        {
            catalog = null;
            procedure = parts[1].ToLowerInvariant();
        }
        else
            throw SqlStatementException.Unsupported(
                $"Unsupported CALL procedure {SqlStatementLexer.Repr(string.Join('.', parts))}; expected [cat.]system.<proc>");
        c.Expect("(");
        var positional = new List<SqlCallValue>();
        var named = new Dictionary<string, SqlCallValue>(StringComparer.Ordinal);
        if (!c.AtSymbol(")"))
        {
            while (true)
            {
                if (c.Current.Kind == "word" && c.Peek(1) is { Kind: "symbol", Text: "=>" })
                {
                    string name = c.Identifier().ToLowerInvariant();
                    c.Expect("=>");
                    named[name] = CallValue(c);
                }
                else positional.Add(CallValue(c));
                if (!c.Take(",")) break;
            }
        }
        c.Expect(")");
        c.Finish();
        return new CallStatement(catalog, procedure, positional, named);
    }
}
