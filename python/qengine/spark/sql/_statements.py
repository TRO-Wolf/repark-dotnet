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
from ...iceberg._types import CommitUnknown, IcebergConflict
from .dataframe import DataFrame

if TYPE_CHECKING:
    from .session import SparkSession

# Stable native error codes and the Python exceptions the earlier client raised for them.
_EXCEPTIONS: dict[str, type[Exception]] = {
    "sql_invalid": ValueError,
    "sql_unsupported": NotImplementedError,
    "sql_not_found": KeyError,
    "permission_denied": PermissionError,
    "sql_type_error": TypeError,
    "iceberg_conflict": IcebergConflict,
    "iceberg_commit_unknown": CommitUnknown,
}
_HOST_FAILURES = frozenset({"host_failed", "cancelled", "deadline_exceeded"})


def native_error(error: _transport.QueryError) -> Exception | None:
    """The client exception for a statement error code, or None for an ordinary query error."""
    kind = _EXCEPTIONS.get(error.code)
    return kind(str(error)) if kind is not None else None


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
            return DataFrame(spark, _Frame(session, {"op": "sql", "text": text, "views": session._views.copy()}))
    mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")
    try:
        with session._lock:
            session._check_open()
            request = _native_sql.sql_request(
                session, text, "plan", host_env=session._worker_env, partition_overwrite_mode=mode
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
                        spark, _Frame(session, {"op": "sql", "text": text, "views": session._views.copy()})
                    )
                return DataFrame(spark, _Frame(session, _native_sql.materialize(session, bound)))
            if reply["kind"] == "execute":
                reply = _execute(spark, request, reply, operation)
            return _apply(spark, reply)
    except _transport.QueryError as error:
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
    try:
        return _native_sql.call(session, request, worker=False, env=env)
    except _transport.QueryError as error:
        if error.code not in _HOST_FAILURES:
            raise
        # The host may have published before it failed. Fence the operation on a local
        # catalog so a late publication cannot land, then report the outcome as unknown.
        fence = {**request, "queryId": str(uuid4()), "phase": "fence"}
        try:
            _native_sql.call(session, fence, worker=False, env=env)
        except (_transport.QueryError, OSError):
            pass
        raise CommitUnknown(f"Reconcile Iceberg operation {operation} before retrying") from error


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
        session.invalidate_table_cache(parts)
    if reply.get("clearCache"):
        spark.catalog.clearCache()
    for name in reply.get("refreshTables", ()):
        spark.catalog.refreshTable(name)
    encoded = reply.get("result")
    if encoded is None:
        return DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    table: pa.Table = pa.ipc.open_stream(base64.b64decode(encoded)).read_all()
    return spark.createDataFrame(table)
