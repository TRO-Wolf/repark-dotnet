"""Run Spark SQL through the native host and apply the session changes it reports.

The host parses every statement, resolves its catalog and runs each commit through
the same guarded handlers as the catalog API. This module chooses the process that
hosts the work, fences an operation whose host failed, and applies USE, dropped
views, cache invalidation and results to the Python session.
"""

from __future__ import annotations

import base64
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import pyarrow as pa

from ... import _native_sql, _transport, diagnostics
from ...dataframe import DataFrame as _Frame
from .dataframe import DataFrame

if TYPE_CHECKING:
    from collections.abc import Mapping

    from ...session import Session
    from .session import SparkSession

# Stable native error codes and the Python exceptions the earlier client raised for them.
_EXCEPTIONS: dict[str, type[Exception]] = {
    "sql_invalid": ValueError,
    "sql_unsupported": NotImplementedError,
    "sql_not_found": KeyError,
    "permission_denied": PermissionError,
    "sql_type_error": TypeError,
}
_HOST_FAILURES = frozenset({"host_failed", "cancelled", "deadline_exceeded"})


def native_error(error: _transport.QueryError) -> Exception | None:
    """The client exception for a statement error code, or None for an ordinary query error."""
    kind = _EXCEPTIONS.get(error.code)
    if kind is not None:
        return kind(str(error))
    if error.code == "iceberg_conflict":
        from ...iceberg._types import IcebergConflict

        return IcebergConflict(str(error))
    if error.code == "iceberg_commit_unknown":
        from ...iceberg._types import CommitUnknown

        return CommitUnknown(str(error))
    return None


@diagnostics._phase("python.sql.native_statement")
def run_sql(
    spark: SparkSession,
    text: str,
    *,
    bound_parameters: bool = False,
    commit_id: UUID | None = None,
    expected_table_uuid: UUID | None = None,
) -> DataFrame:
    """Plan or execute one SQL string. Queries stay lazy; statements run eagerly."""
    session = spark._session
    if not session._catalogs and not _native_sql.is_statement(text):
        # A query without catalogs needs no binding. It stays lazy until an action, with no host request.
        if commit_id is not None or expected_table_uuid is not None:
            raise ValueError("commit_id and expected_table_uuid are supported only for Iceberg MERGE")
        with session._lock:
            session._check_open()
            return DataFrame(
                spark, _Frame(session, {"op": "sql", "text": text, "views": session._sql_views_for_query(text)})
            )
    mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")
    statement_sql = _native_sql.is_statement(text)
    stream_view_names: set[str] = set()
    try:
        with session._lock:
            session._check_open()
            sql_views: dict[str, dict[str, Any]] | None = None
            if statement_sql and session._stream_sources:
                from ...streaming import has_stream_source

                sql_views = {}
                for name, view in session._views.items():
                    if has_stream_source(view):
                        stream_view_names.add(name)
                    else:
                        sql_views[name] = view
            request = _native_sql.sql_request(
                session,
                text,
                "plan",
                host_env=session._worker_env,
                partition_overwrite_mode=mode,
                views=sql_views,
            )
            if bound_parameters:
                request["boundParameters"] = True
            # The worker may prepare the statement's commit under this operation ID.
            operation = commit_id if commit_id is not None else uuid4()
            request["operationId"] = str(operation)
            if commit_id is not None:
                request["commitId"] = str(commit_id)
            if expected_table_uuid is not None:
                request["expectedTableUuid"] = str(expected_table_uuid)
            reply = _native_sql.plan(session, text, request)
            if reply["kind"] == "query":
                bound = reply.get("plan")
                if bound is None:
                    if reply.get("catalog") is not None:
                        raise NotImplementedError("SQL query spans catalogs with different host environments")
                    return DataFrame(
                        spark, _Frame(session, {"op": "sql", "text": text, "views": session._sql_views_for_query(text)})
                    )
                return DataFrame(spark, _Frame(session, _native_sql.materialize(session, bound)))
            if reply["kind"] == "execute":
                reply = _execute(spark, request, reply, operation)
            return _apply(spark, reply)
    except _transport.QueryError as error:
        if stream_view_names:
            import re

            msg = str(error)
            mentions_stream = any(name in msg for name in stream_view_names) or (
                error.code in ("invalid_query", "sql_invalid", "sql_not_found")
                and any(
                    re.search(rf"(?i)(?<![A-Za-z0-9_]){re.escape(name)}(?![A-Za-z0-9_])", text)
                    for name in stream_view_names
                )
            )
            if mentions_stream:
                from .errors import AnalysisException

                raise AnalysisException(
                    "invalid_query", "Queries with streaming sources must be executed with writeStream.start()"
                ) from error
        translated = native_error(error)
        if translated is None:
            raise
        raise translated from error


def _execute(
    spark: SparkSession, plan_request: dict[str, Any], plan: dict[str, Any], operation: UUID
) -> dict[str, Any]:
    """Run in a dedicated host with the target catalog's environment: a prepared commit, or the whole statement."""
    session = spark._session
    alias = plan.get("catalog")
    catalog = session._catalogs.get(alias) if alias is not None else None
    env = catalog._host_env if catalog is not None else session._worker_env
    request = {
        **plan_request,
        "queryId": str(uuid4()),
        "phase": "commit" if plan.get("prepared") is not None else "execute",
        "operationId": str(operation),
        "statementKind": plan.get("statementKind"),
    }
    if plan.get("prepared") is not None:
        request["prepared"] = plan["prepared"]
    # Only a statement that commits under the operation ID can be fenced and reconciled. Any
    # other failure, including one from a read or from DDL without an operation ID, surfaces as is.
    reconcilable = plan.get("prepared") is not None or plan.get("reconcilable") is True
    try:
        return _native_sql.call(session, request, worker=False, env=env)
    except _transport.QueryError as error:
        if error.code not in _HOST_FAILURES or not reconcilable:
            raise
        # The host may have published before it failed. Fence the operation on a local
        # catalog so a late publication cannot land, then report the outcome as unknown.
        _fence(session, request, env)
        from ...iceberg._types import CommitUnknown

        raise CommitUnknown(f"Reconcile Iceberg operation {operation} before retrying") from error
    except (KeyError, ValueError, TypeError, OSError) as error:
        # A malformed reply or a broken pipe leaves the outcome as unverified as a failed host.
        if not reconcilable:
            raise
        _fence(session, request, env)
        from ...iceberg._types import CommitUnknown

        raise CommitUnknown(f"Unverified Iceberg response for {operation}") from error


def _fence(session: Session, request: dict[str, Any], env: Mapping[str, str] | None) -> None:
    fence = {**request, "queryId": str(uuid4()), "phase": "fence"}
    try:
        _native_sql.call(session, fence, worker=False, env=env)
    except (_transport.QueryError, OSError, ValueError):
        pass


def _apply(spark: SparkSession, reply: dict[str, Any]) -> DataFrame:
    session = spark._session
    state = reply.get("session")
    if state is not None:
        session._current_catalog = state["currentCatalog"]
        namespace = state["currentNamespace"]
        session._current_namespace = tuple(namespace) if namespace is not None else None
    for name in reply.get("dropViews", ()):
        session._views.pop(name, None)
    for parts in reply.get("invalidateTables", ()):
        # The statement has already committed. Failing to drop the worker's cached head must not
        # turn an acknowledged write into an error that a caller would retry and apply twice.
        try:
            session.invalidate_table_cache(parts)
        except (_transport.QueryError, OSError, ValueError):
            pass
    if reply.get("clearCache"):
        spark.catalog.clearCache()
    for name in reply.get("refreshTables", ()):
        spark.catalog.refreshTable(name)
    encoded = reply.get("result")
    if encoded is None:
        return DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    table: pa.Table = pa.ipc.open_stream(base64.b64decode(encoded)).read_all()
    return spark.createDataFrame(table)
