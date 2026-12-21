namespace QEngine;

/// <summary>How a client should classify a rejected SQL statement.</summary>
public enum SqlStatementError
{
    /// <summary>The statement is malformed or names an invalid object. Python raises ValueError.</summary>
    Invalid,
    /// <summary>The statement uses a clause this engine does not implement. Python raises NotImplementedError.</summary>
    Unsupported,
    /// <summary>A named object does not exist. Python raises KeyError.</summary>
    NotFound,
    /// <summary>The session or host policy forbids the operation. Python raises PermissionError.</summary>
    PermissionDenied,
    /// <summary>A value has the wrong type. Python raises TypeError.</summary>
    WrongType,
}

/// <summary>A SQL statement failure with a stable wire code, raised before or between catalog commits.</summary>
public sealed class SqlStatementException(SqlStatementError kind, string message) : Exception(message)
{
    public SqlStatementError Kind { get; } = kind;

    /// <summary>The protocol error code. Each code maps to one Python exception type.</summary>
    public string Code => Kind switch
    {
        SqlStatementError.Invalid => "sql_invalid",
        SqlStatementError.Unsupported => "sql_unsupported",
        SqlStatementError.NotFound => "sql_not_found",
        SqlStatementError.PermissionDenied => "permission_denied",
        SqlStatementError.WrongType => "sql_type_error",
        _ => "sql_invalid",
    };

    internal static SqlStatementException Invalid(string message) => new(SqlStatementError.Invalid, message);
    internal static SqlStatementException Unsupported(string message) => new(SqlStatementError.Unsupported, message);
    internal static SqlStatementException NotFound(string message) => new(SqlStatementError.NotFound, message);
    internal static SqlStatementException Denied(string message) => new(SqlStatementError.PermissionDenied, message);
}
