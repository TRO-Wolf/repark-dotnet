using Apache.Arrow;

namespace QEngine;

// Parsed Spark SQL statements. Identifiers keep the parts the user wrote; the
// executor resolves them against the session's catalogs, current catalog and
// namespace. Clauses that native SELECT, predicate, UPDATE and MERGE binding
// own remain text with comments blanked out and original offsets preserved.

/// <summary>A parsed statement. Queries are not statements and have no node here.</summary>
public abstract record SqlStatement
{
    /// <summary>True when the statement never publishes catalog changes or deletes files.</summary>
    public virtual bool ReadOnly => false;
}

public sealed record ClearCacheStatement : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record RefreshTableStatement(string[] Name) : SqlStatement
{
    public override bool ReadOnly => true;
}

public enum UseTarget { Unqualified, Catalog, Namespace }

public sealed record UseStatement(UseTarget Target, string[] Parts) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record ShowCatalogsStatement : SqlStatement
{
    public override bool ReadOnly => true;
}

/// <summary>SHOW NAMESPACES|SCHEMAS [IN|FROM parts]. Empty parts list the current catalog.</summary>
public sealed record ShowNamespacesStatement(string[] Parts) : SqlStatement
{
    public override bool ReadOnly => true;
}

/// <summary>SHOW TABLES [IN|FROM parts]. Empty parts list the current namespace and temporary views.</summary>
public sealed record ShowTablesStatement(string[] Parts) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record ShowViewsStatement : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record ShowTablePropertiesStatement(string[] Table, string? Key) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record ShowPartitionsStatement(string[] Table) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record ShowCreateTableStatement(string[] Table) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record DescribeNamespaceStatement(string[] Namespace, bool Extended) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record DescribeTableStatement(string[] Table, bool Extended) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record DropNamespaceStatement(string[] Namespace, bool IfExists) : SqlStatement;

/// <summary>DROP VIEW changes only session state, never a catalog.</summary>
public sealed record DropViewStatement(string[] View, bool IfExists) : SqlStatement
{
    public override bool ReadOnly => true;
}

public sealed record DropTableStatement(string[] Table, bool IfExists, bool Purge) : SqlStatement;

public sealed record CreateNamespaceStatement(
    string[] Namespace, bool IfNotExists, IReadOnlyDictionary<string, string>? Properties) : SqlStatement;

/// <summary>One partition field of a creation packet, named as Spark and the native host expect.</summary>
public sealed record SqlPartitionField(string Name, string SourceColumn, string Transform);

/// <summary>One sort field of WRITE ORDERED BY. Direction is asc or desc; null order is nulls-first or nulls-last.</summary>
public sealed record SqlSortField(string SourceColumn, string Direction, string NullOrder);

/// <summary>
/// CREATE [OR REPLACE] TABLE. Exactly one of <see cref="Columns"/> and <see cref="Query"/> is set.
/// The table comment is already folded into <see cref="Properties"/>.
/// </summary>
public sealed record CreateTableStatement(
    string[] Table,
    bool OrReplace,
    bool IfNotExists,
    Schema? Columns,
    IReadOnlyList<SqlPartitionField>? Partition,
    string? Location,
    IReadOnlyList<SqlSortField>? WriteOrder,
    int? FormatVersion,
    IReadOnlyDictionary<string, string>? Properties,
    string? Query) : SqlStatement;

public sealed record AlterRenameTableStatement(string[] Table, string[] Destination) : SqlStatement;

/// <summary>ALTER TABLE ... WRITE [UN]ORDERED BY. An empty list clears the sort order.</summary>
public sealed record AlterWriteOrderStatement(string[] Table, IReadOnlyList<SqlSortField> Fields) : SqlStatement;

public enum SqlRefKind { Branch, Tag }

public enum SqlRefAction { Create, CreateOrReplace, Replace, Drop }

/// <summary>Iceberg reference retention. Null members are unset.</summary>
public sealed record SqlRefRetention(long? MaxRefAgeMs, int? MinSnapshotsToKeep, long? MaxSnapshotAgeMs);

public sealed record AlterRefStatement(
    string[] Table,
    SqlRefAction Action,
    SqlRefKind Kind,
    string Name,
    bool IfExists,
    bool IfNotExists,
    long? SnapshotId,
    SqlRefRetention? Retention) : SqlStatement;

/// <summary>A schema change with the native packet's keys: op, column, type, to and relativeTo.</summary>
public sealed record SqlSchemaChange(string Op, string Column, string? Type = null, string? To = null, string? RelativeTo = null);

public sealed record AlterSchemaStatement(string[] Table, IReadOnlyList<SqlSchemaChange> Changes) : SqlStatement;

/// <summary>ADD PARTITION FIELD (source and transform set) or DROP PARTITION FIELD (name only).</summary>
public sealed record AlterPartitionStatement(string[] Table, bool Add, string Name, string? SourceColumn, string? Transform) : SqlStatement;

public sealed record AlterSetPropertiesStatement(string[] Table, IReadOnlyDictionary<string, string> Properties) : SqlStatement;

public sealed record AlterUnsetPropertiesStatement(string[] Table, IReadOnlyList<string> Keys) : SqlStatement;

public sealed record TruncateTableStatement(string[] Table) : SqlStatement;

public sealed record OptimizeStatement(string[] Table) : SqlStatement;

public enum SqlCallValueKind { String, Timestamp, Null, Boolean, Integer, Float }

/// <summary>A literal CALL argument. Timestamps are already UTC epoch milliseconds.</summary>
public sealed record SqlCallValue(SqlCallValueKind Kind, string? Text = null, long Integer = 0, double Float = 0, bool Boolean = false);

/// <summary>CALL [catalog.]system.procedure(...). A null catalog means the session's current catalog.</summary>
public sealed record CallStatement(
    string? Catalog,
    string Procedure,
    IReadOnlyList<SqlCallValue> Positional,
    IReadOnlyDictionary<string, SqlCallValue> Named) : SqlStatement
{
    public override bool ReadOnly => Procedure is "cache_stats" or "ancestors_of";
}

public sealed record DeleteStatement(string[] Table, string? TargetAlias, string Predicate) : SqlStatement;

public sealed record UpdateStatement(string[] Table, string? TargetAlias, string Assignments) : SqlStatement;

/// <summary>
/// MERGE INTO. The source is either a named relation (<see cref="SourceTable"/>) or a parenthesized
/// query (<see cref="SourceQuery"/>) with optional column aliases. The ON condition and actions stay native text.
/// </summary>
public sealed record MergeStatement(
    string[] Table,
    string TargetAlias,
    string[]? SourceTable,
    string? SourceQuery,
    string SourceAlias,
    IReadOnlyList<string>? SourceColumnAliases,
    string Clause) : SqlStatement;

/// <summary>A static partition value: the SQL literal for the overwrite predicate and the typed value to project.</summary>
public sealed record SqlStaticPartitionValue(string SqlLiteral, SqlCallValue Value);

public enum SqlInsertMode { Append, Overwrite }

public sealed record InsertStatement(
    SqlInsertMode Mode,
    string[] Table,
    string? Branch,
    IReadOnlyList<KeyValuePair<string, SqlStaticPartitionValue>>? StaticPartition,
    IReadOnlyList<string>? Columns,
    bool ByName,
    string Query) : SqlStatement;
