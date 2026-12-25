"""Opt-in diagnostics remain bounded and have no authority over MERGE outcomes."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from repark_dotnet import QueryError, _transport, diagnostics
from repark_dotnet._worker import WorkerSlot
from repark_dotnet.diagnostics import capture_merge_phases
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession


@pytest.mark.parametrize(
    "name,value",
    [
        ("max_events", 0),
        ("max_events", 4097),
        ("max_events", True),
        ("max_requests", 0),
        ("max_requests", 129),
        ("max_requests", 1.5),
    ],
)
def test_capture_limits(name: str, value: object) -> None:
    with pytest.raises(ValueError, match=name), capture_merge_phases(**{name: value}):  # type: ignore[arg-type]
        pass


def test_default_path_has_no_diagnostic_clock_and_nested_captures_are_isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    @diagnostics._phase("test")
    def value() -> int:
        return 7

    def no_clock() -> float:
        pytest.fail("Disabled diagnostics must not read a clock")

    with monkeypatch.context() as patch:
        patch.setattr(diagnostics, "perf_counter", no_clock)
        assert value() == 7
    with capture_merge_phases(max_events=1) as outer:
        assert value() == 7
        with capture_merge_phases() as inner:
            assert value() == 7
        assert value() == 7
    assert len(outer.to_dict()["python_events"]) == len(inner.to_dict()["python_events"]) == 1
    assert outer.to_dict()["dropped_events"] == 1
    snapshot = outer.to_dict()
    snapshot["python_events"].clear()
    assert len(outer.to_dict()["python_events"]) == 1


@pytest.mark.parametrize("failure", [False, True])
@pytest.mark.parametrize("broken_diagnostics", [False, True])
def test_malformed_or_failed_delivery_never_changes_transport_authority(
    monkeypatch: pytest.MonkeyPatch, failure: bool, broken_diagnostics: bool
) -> None:
    request = {"action": "icebergRowMutation", "mode": "sqlMerge", "queryId": str(uuid4()), "options": {}}
    error = {"code": "resource_limit", "message": "authoritative limit"}
    stderr = b'{"reparkMergePhases": {"schemaVersion": 1}}\n'
    if failure:
        stderr += json.dumps(error).encode()
    result = subprocess.CompletedProcess(["custom-host"], int(failure), b'"receipt"', stderr)
    monkeypatch.setattr(_transport, "_host_command", lambda: ["custom-host"])
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: result)
    if broken_diagnostics:

        def broken(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("diagnostics failed")

        monkeypatch.setattr(diagnostics.MergePhaseCapture, "_host", broken)
    with capture_merge_phases() as capture:
        if failure:
            with pytest.raises(QueryError) as failed:
                _transport.text_result(request)
            assert failed.value.code == "resource_limit" and str(failed.value) == "authoritative limit"
        else:
            assert _transport.text_result(request) == '"receipt"'
    if not broken_diagnostics:
        assert capture.to_dict()["requests"][0]["host_profile_available"] is False


def test_request_capture_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    request = {"action": "icebergRowMutation", "mode": "sqlMerge", "queryId": str(uuid4()), "options": {}}
    monkeypatch.setattr(_transport, "_host_command", lambda: ["custom-host"])
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: subprocess.CompletedProcess([], 0, b"{}", b""))
    with capture_merge_phases(max_events=2, max_requests=1) as capture:
        for _ in range(8):
            assert _transport.text_result(request) == "{}"
    report = capture.to_dict()
    assert len(report["requests"]) == 1 and report["dropped_requests"] == 7
    assert len(report["python_events"]) == 2 and report["dropped_events"] > 0


def test_explicit_worker_keeps_command_and_request_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    request = {"action": "icebergRowMutation", "mode": "sqlMerge", "queryId": str(uuid4()), "options": {}}
    command = [str(_transport._BUNDLED)]
    monkeypatch.setattr(_transport, "_host_command", lambda: command)

    class Response:
        def __enter__(self) -> Response:
            return self

        def __exit__(self, *_: object) -> None:
            pass

        def text(self) -> str:
            return "authoritative worker response"

    def start_worker(worker: WorkerSlot, actual: list[str], payload: bytes, *_: object) -> Response:
        assert worker is not None and actual == command
        assert json.loads(payload) == request
        return Response()

    monkeypatch.setattr(_transport, "_start_worker", start_worker)
    with capture_merge_phases() as capture:
        assert _transport.text_result(request, worker=WorkerSlot(automatic=False)) == "authoritative worker response"
    assert capture.to_dict()["requests"] == []


def test_host_reports_ignore_foreign_markers_leading_noise_invalid_values_and_payload_fields() -> None:
    query_id = str(uuid4())
    secret = "private-sql-and-token"
    host = {
        "schemaVersion": 1,
        "queryId": query_id,
        "succeeded": True,
        "managedHostMs": 3.0,
        "hostPhasesMs": {"source-bind": 1.0, secret: 7, "response-write": secret},
        "meterPhases": {
            "merge/source-index": {"totalMs": 2.0, "count": 1, "parent": secret, "payload": secret},
            "write/stage": {"totalMs": float("nan"), "count": 1},
            secret: {"totalMs": 9, "count": 1},
        },
        "spillOperations": {"lookup": 4, "mark": secret, "commit": True, "insert": 128, "page-count": 130, secret: 7},
        "payload": secret,
    }
    foreign = {"reparkMergePhases": {**host, "queryId": str(uuid4())}}
    invalid = {"reparkMergePhases": {**host, "managedHostMs": secret}}
    stderr = b"leading ordinary stderr\n" + b"\n".join(
        json.dumps(value).encode() for value in (foreign, invalid, {"reparkMergePhases": host})
    )
    with capture_merge_phases() as capture:
        capture._host(stderr, query_id, 5.0)
    report = capture.to_dict()["requests"][0]
    assert report["host_profile_available"] and report["bootstrap_exit_transport_residual_ms"] == 2.0
    assert secret not in json.dumps(report)
    assert report["host"]["hostPhasesMs"] == {"source-bind": 1.0}
    assert report["host"]["meterPhases"] == {
        "merge/source-index": {"totalMs": 2.0, "count": 1, "parent": "write/stage"}
    }
    assert report["host"]["spillOperations"] == {"lookup": 4, "insert": 128, "page-count": 130}


def test_native_limit_error_remains_authoritative_and_diagnostics_precede_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["bench"])
    catalog.create_namespace("bench")
    with SparkSession.builder.config("repark.maxStateRows", 64).create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(0, -1)], "k LONG, v LONG").writeTo("lab.bench.target").create()
        spark.createDataFrame([(i, i) for i in range(128)], "k LONG, v LONG").createOrReplaceTempView("source")
        before = catalog.inspect("bench.target")
        observed: list[subprocess.CompletedProcess[bytes]] = []
        run = subprocess.run

        def observe(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
            result = run(*args, **kwargs)
            observed.append(result)
            return result

        monkeypatch.setattr(subprocess, "run", observe)
        with capture_merge_phases() as capture, pytest.raises(QueryError) as failed:
            spark.sql("MERGE INTO lab.bench.target t USING source s ON t.k=s.k WHEN MATCHED THEN UPDATE SET v=s.v")
        assert failed.value.code == "resource_limit"
        request = capture.to_dict()["requests"][0]
        assert request["host_profile_available"] and request["host"]["succeeded"] is False
        lines = observed[-1].stderr.splitlines()
        assert "reparkMergePhases" in json.loads(lines[-2])
        assert json.loads(lines[-1])["code"] == "resource_limit"
        assert catalog.inspect("bench.target") == before


@pytest.mark.parametrize("profile", [False, True])
def test_native_merge_preserves_results_pins_quiet_default_and_payload_privacy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, profile: bool
) -> None:
    scratch = tmp_path / "spill"
    scratch.mkdir()
    observed: list[subprocess.CompletedProcess[bytes]] = []
    run = subprocess.run

    def observe(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        result = run(*args, **kwargs)
        observed.append(result)
        return result

    catalog = NativeCatalog.local(tmp_path / "private-catalog-name", write_namespaces=["private_namespace"])
    catalog.create_namespace("private_namespace")
    table = "lab.private_namespace.private_target"
    builder = SparkSession.builder.config("repark.maxStateRows", 64)
    builder.config("repark.spillDirectory", str(scratch)).config("repark.maxSpillBytes", 16 << 20)
    with builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(i, i % 4, -1) for i in range(128)], "id LONG, k LONG, v LONG").writeTo(table).create()
        pinned = spark.table(table)
        monkeypatch.setattr(subprocess, "run", observe)
        if profile:
            with capture_merge_phases() as capture:
                spark.createDataFrame([(i, 11) for i in range(128)], "k LONG, delta LONG").createOrReplaceTempView(
                    "source"
                )
                spark.sql(f"MERGE INTO {table} t USING source s ON t.k=s.k WHEN MATCHED THEN UPDATE SET v=t.id+s.delta")
            report = capture.to_dict()
            assert len(report["requests"]) == 1
            host = report["requests"][0]["host"]
            assert host["succeeded"] and host["managedHostMs"] > 0
            assert host["spillOperations"]["insert"] == 128
            assert 2 <= host["spillOperations"]["page-count"] <= 130
            assert host["meterPhases"]["merge/source-index"]["count"] == 1
            assert host["meterPhases"]["merge/probe-window"]["totalMs"] > 0
            assert host["meterPhases"]["write/stage"]["totalMs"] >= host["meterPhases"]["merge/source-index"]["totalMs"]
            phases = {event["phase"] for event in report["python_events"]}
            assert {
                "python.arrow.convert_stage",
                "python.arrow.stage_ipc",
                "python.request.construct",
                "python.request.encode",
                "python.sql.native_statement",
            } <= phases
            serialized = json.dumps(report)
            assert all(
                value not in serialized
                for value in (str(tmp_path), "private_namespace", "private_target", "UPDATE SET")
            )
        else:
            spark.createDataFrame([(i, 11) for i in range(128)], "k LONG, delta LONG").createOrReplaceTempView("source")
            spark.sql(f"MERGE INTO {table} t USING source s ON t.k=s.k WHEN MATCHED THEN UPDATE SET v=t.id+s.delta")
            assert observed and all(result.stderr == b"" for result in observed)
        monkeypatch.setattr(subprocess, "run", run)
        assert sorted((row.id, row.v) for row in spark.table(table).select("id", "v").collect()) == [
            (i, i + 11) for i in range(128)
        ]
        assert sorted((row.id, row.v) for row in pinned.select("id", "v").collect()) == [(i, -1) for i in range(128)]
        assert not list(scratch.iterdir())
