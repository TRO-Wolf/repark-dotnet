"""PySpark-compatible SQL exceptions layered over QEngine's QueryError."""

from __future__ import annotations

from ..._transport import QueryError

_PARSE_PREFIXES = (
    "SQL ",
    "Expected ",
    "Unexpected ",
    "Unterminated ",
    "Invalid SQL",
)


class PySparkException(QueryError):
    """Base Spark SQL facade exception preserving QueryError compatibility."""


class AnalysisException(PySparkException):
    """Raised when a SQL or DataFrame plan fails schema, column, or table analysis."""


class ParseException(AnalysisException):
    """Raised when a SQL query fails lexical or grammatical parsing."""


def translate_query_error(error: QueryError) -> QueryError:
    """Classify native invalid_query errors into ParseException or AnalysisException."""
    if isinstance(error, PySparkException) or error.code != "invalid_query":
        return error
    message = str(error)
    if message.startswith(_PARSE_PREFIXES) or " at SQL offset " in message or " at position " in message:
        return ParseException(error.code, message, error.query_id)
    return AnalysisException(error.code, message, error.query_id)
