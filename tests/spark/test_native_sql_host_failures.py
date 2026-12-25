"""What the client reports when a statement's dedicated host fails, and what a committed write never reports."""

from __future__ import annotations

import json
from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from repark_dotnet import _native_sql, _transport
from repark_dotnet.iceberg import CommitUnknown
from repark_dotnet.spark.sql import SparkSession, _statements


def _spark(**catalog_envs: Mapping[str, str] | None) -> SparkSession:
    """A session stand-in with catalogs and host environments only; the host itself is replaced."""
    catalogs = {alias: SimpleNamespace(_host_env=env) for alias, env in catalog_envs.items()}
    return cast(SparkSession, SimpleNamespace(_session=SimpleNamespace(_catalogs=catalogs, _worker_env=None)))


class _Host:
    """Stands in for the dedicated host: fails the statement, records the fence."""

    def __init__(self, failure: BaseException) -> None:
        self.failure = failure
        self.phases: list[str] = []

    def __call__(self, session: object, request: dict[str, Any], *, worker: bool, env: object) -> dict[str, Any]:
        assert not worker
        self.phases.append(request["phase"])
        if request["phase"] == "fence":
            return {}
        raise self.failure


def _plan(**fields: object) -> dict[str, Any]:
    return {"kind": "execute", "catalog": "lab", "statementKind": "INSERT", **fields}


@pytest.mark.parametrize("code", ["host_failed", "cancelled", "deadline_exceeded"])
@pytest.mark.parametrize(
    "plan",
    [_plan(reconcilable=True), _plan(reconcilable=False, prepared={"request": {}})],
    ids=["execute", "prepared"],
)
def test_failed_host_fences_reconcilable_statements(
    monkeypatch: pytest.MonkeyPatch, code: str, plan: dict[str, Any]
) -> None:
    host = _Host(_transport.QueryError(code, "host exited"))
    monkeypatch.setattr(_native_sql, "call", host)
    operation = uuid4()
    with pytest.raises(CommitUnknown, match=str(operation)):
        _statements._execute(_spark(lab=None), {"queryId": str(uuid4())}, plan, operation)
    assert host.phases == ["commit" if "prepared" in plan else "execute", "fence"]


@pytest.mark.parametrize("statement_kind", ["SHOW", "DESCRIBE", "DROP", "CREATE", "CALL"])
def test_failed_host_reports_the_failure_for_statements_without_operation_ids(
    monkeypatch: pytest.MonkeyPatch, statement_kind: str
) -> None:
    # Reads, and DDL that commits under no operation ID, cannot be reconciled. CommitUnknown
    # would name an operation no catalog ever saw.
    host = _Host(_transport.QueryError("host_failed", "host exited"))
    monkeypatch.setattr(_native_sql, "call", host)
    with pytest.raises(_transport.QueryError) as failure:
        _statements._execute(
            _spark(lab=None),
            {"queryId": str(uuid4())},
            _plan(statementKind=statement_kind, reconcilable=False),
            uuid4(),
        )
    assert failure.value.code == "host_failed"
    assert host.phases == ["execute"]


@pytest.mark.parametrize(
    "failure", [json.JSONDecodeError("Expecting value", "", 0), BrokenPipeError("host closed stdout"), KeyError("kind")]
)
def test_unverified_reply_is_unknown_only_for_reconcilable_statements(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    host = _Host(failure)
    monkeypatch.setattr(_native_sql, "call", host)
    operation = uuid4()
    with pytest.raises(CommitUnknown, match=f"Unverified Iceberg response for {operation}"):
        _statements._execute(_spark(lab=None), {"queryId": str(uuid4())}, _plan(reconcilable=True), operation)
    assert host.phases == ["execute", "fence"]

    host.phases.clear()
    with pytest.raises(type(failure)):
        _statements._execute(_spark(lab=None), {"queryId": str(uuid4())}, _plan(reconcilable=False), uuid4())
    assert host.phases == ["execute"]


def test_a_committed_write_does_not_fail_when_cache_invalidation_does(monkeypatch: pytest.MonkeyPatch) -> None:
    # A caller who saw an error would retry, and a retried INSERT appends its rows twice.
    with SparkSession.builder.create() as spark:
        attempts: list[object] = []

        def refuse(parts: object) -> None:
            attempts.append(parts)
            raise _transport.QueryError("host_failed", "worker exited")

        monkeypatch.setattr(spark._session, "invalidate_table_cache", refuse)
        result = _statements._apply(
            spark, {"kind": "done", "invalidateTables": [["lab", "db", "t"], ["lab", "db", "u"]]}
        )
        assert result.collect() == []
        assert attempts == [["lab", "db", "t"], ["lab", "db", "u"]]


def test_plan_retry_marks_only_catalogs_sharing_the_host_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    far_env = {"REPARK_TEST_ENV": "far"}
    session = _spark(lab=None, far=far_env, near=far_env)._session
    sent: list[tuple[dict[str, Any], object]] = []

    def call(_: object, request: dict[str, Any], *, worker: bool, env: object) -> dict[str, Any]:
        sent.append((request, env))
        return {"kind": "query", "plan": None, "catalog": "far" if worker else "lab"}

    monkeypatch.setattr(_native_sql, "call", call)
    entries = [{"alias": alias, "inWorkerEnv": alias == "lab"} for alias in ("lab", "far", "near")]
    reply = _native_sql.plan(session, "SELECT 1", {"queryId": "q", "session": {"catalogs": entries}})
    retry, env = sent[1]
    assert env == far_env
    assert {entry["alias"]: entry["inWorkerEnv"] for entry in retry["session"]["catalogs"]} == {
        "lab": False,
        "far": True,
        "near": True,
    }
    # The retry still needs the worker's catalog, so the query spans two environments.
    assert reply["catalog"] == "lab"
    monkeypatch.setattr(_native_sql, "sql_request", lambda *_, **__: {"queryId": "q", "session": {"catalogs": entries}})
    with pytest.raises(NotImplementedError, match="spans catalogs with different host environments"):
        _native_sql.query_plan(session, "SELECT 1")
