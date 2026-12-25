"""Send SQL text with the session context to the native host, which parses, resolves and binds it.

Python keeps no SQL grammar here. The host returns either a bound query plan with
placeholders for session-owned sources, or the outcome of a statement that the
session then applies.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

from . import _transport

if TYPE_CHECKING:
    from .iceberg import Catalog
    from .session import Session


# Leading keywords the native parser accepts as statements. tests/spark/test_native_sql_routing.py
# keeps this set equal to SqlStatementLexer.StatementKeywords.
STATEMENT_KEYWORDS = frozenset(
    {
        "ALTER",
        "CALL",
        "CLEAR",
        "CREATE",
        "DELETE",
        "DESC",
        "DESCRIBE",
        "DROP",
        "INSERT",
        "MERGE",
        "OPTIMIZE",
        "REFRESH",
        "SHOW",
        "TRUNCATE",
        "UPDATE",
        "USE",
    }
)


def is_statement(text: str) -> bool:
    """Route by the first keyword only, so a query without catalogs stays lazy. The host classifies again."""
    index, length = 0, len(text)
    while index < length:
        if text.startswith("--", index):
            ends = [end for end in (text.find("\n", index), text.find("\r", index)) if end >= 0]
            index = min(ends) if ends else length
        elif text.startswith("/*", index):
            end = text.find("*/", index + 2)
            if end < 0:
                return True  # The host reports the unterminated comment.
            index = end + 2
        elif text[index].isspace():
            index += 1
        else:
            break
    end = index
    while end < length and text[end].isascii() and (text[end].isalnum() or text[end] == "_"):
        end += 1
    return text[index:end].upper() in STATEMENT_KEYWORDS


def sql_request(
    session: Session,
    text: str,
    phase: str,
    *,
    host_env: Mapping[str, str] | None,
    partition_overwrite_mode: str = "static",
    views: Mapping[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build one sqlStatement request. Captured views travel as shared plan bindings."""
    captured = dict(session._views) if views is None else dict(views)
    streaming_views: list[str] = []
    if session._stream_sources:
        from .streaming import has_stream_source

        streaming_views = sorted(name for name, view in captured.items() if has_stream_source(view))
        captured = {name: session._resolve_analysis_plan(view) for name, view in captured.items()}
    request = session._request("sqlStatement", {"op": "sql", "text": text, "views": captured})
    request["phase"] = phase
    request["session"] = {
        "catalogs": [
            {
                "alias": alias,
                "settings": catalog._read_settings(),
                "writeNamespaces": sorted(catalog.write_namespaces),
                "inWorkerEnv": _catalog_env(session, catalog) == host_env,
            }
            for alias, catalog in session._catalogs.items()
        ],
        "currentCatalog": session._current_catalog,
        "currentNamespace": list(session._current_namespace) if session._current_namespace is not None else None,
        "wapBranch": session._wap_branch or "",
        "partitionOverwriteMode": partition_overwrite_mode,
        "tempDirectory": str(Path(session._temp.name).resolve()),
        **({"streamingViews": streaming_views} if streaming_views else {}),
    }
    return request


def _catalog_env(session: Session, catalog: Catalog) -> Mapping[str, str] | None:
    """The environment a catalog's requests run in: its own host environment, else the worker's."""
    return catalog._host_env if catalog._host_env is not None else session._worker_env


def call(session: Session, request: dict[str, Any], *, worker: bool, env: Mapping[str, str] | None) -> dict[str, Any]:
    """Send a request to the session worker, or to a dedicated host started with the given environment."""
    if worker:
        raw = (
            _transport.text_result(request, worker=session._worker, env=session._worker_env)
            if session._worker_env is not None
            else _transport.text_result(request, worker=session._worker)
        )
    else:
        raw = _transport.text_result(request, env=env) if env is not None else _transport.text_result(request)
    return cast(dict[str, Any], json.loads(raw))


def plan(session: Session, text: str, request: dict[str, Any]) -> dict[str, Any]:
    """Run the plan phase in the worker. A catalog outside its environment is planned in that catalog's host."""
    reply = call(session, request, worker=True, env=session._worker_env)
    if reply.get("kind") == "query" and reply.get("plan") is None and reply.get("catalog") is not None:
        env = _catalog_env(session, session._catalogs[reply["catalog"]])
        retry = {**request, "queryId": str(uuid4())}
        # Only catalogs that share this environment may be used here. A query that also needs
        # another environment comes back naming it, and the caller rejects it.
        retry["session"] = {
            **request["session"],
            "catalogs": [
                {**entry, "inWorkerEnv": _catalog_env(session, session._catalogs[entry["alias"]]) == env}
                for entry in request["session"]["catalogs"]
            ],
        }
        reply = call(session, retry, worker=False, env=env)
    return reply


def query_plan(session: Session, text: str) -> dict[str, Any]:
    """Bind a catalog query natively. Statements are rejected as ordinary query syntax errors."""
    request = sql_request(session, text, "plan", host_env=session._worker_env)
    request["queryOnly"] = True
    reply = plan(session, text, request)
    bound = reply.get("plan")
    if bound is None and reply.get("catalog") is not None:
        raise NotImplementedError("SQL query spans catalogs with different host environments")
    if not isinstance(bound, dict):
        raise _transport.QueryError("invalid_response", "The native host returned no query plan.", request["queryId"])
    return materialize(session, bound)


def materialize(session: Session, plan: dict[str, Any]) -> dict[str, Any]:
    """Replace native placeholders with the session's captured views and owned Iceberg scan sources."""
    pins: dict[str, dict[str, Any]] = {}

    def visit(node: object) -> object:
        if isinstance(node, list):
            return [visit(item) for item in node]
        if not isinstance(node, dict):
            return node
        op = node.get("op")
        if op == "view":
            return session._views[node["name"]]
        if op == "icebergSource":
            key = node["key"]
            if key not in pins:
                path = Path(node["path"]) if node.get("path") is not None else Path(session._temp.name)
                pins[key] = session._scan(path, "iceberg", metadata=node["metadata"])._plan
            return pins[key]
        return {key: visit(value) for key, value in node.items()}

    return cast(dict[str, Any], visit(plan))
