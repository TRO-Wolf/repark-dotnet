from __future__ import annotations

import argparse
import json
from collections.abc import Iterable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from repark_dotnet import Session

from tools.benchmarks import tpch_worker_memory as memory


def response() -> dict[str, Any]:
    return {
        "workerPid": 123,
        "scope": "process_snapshot",
        "releaseUnusedRequested": False,
        "releaseMilliseconds": 0,
        "residentBytes": 1000,
        "processPeakResidentBytes": 2000,
        "managedEstimateBytes": 10,
        "lastGcIndex": 0,
        "lastGcHeapBytes": 0,
        "lastGcCommittedBytes": 0,
        "defaultPool": {
            "backendName": "test",
            "bytesAllocated": 0,
            "maxMemory": 10,
            "totalBytesAllocated": 10,
            "numAllocations": 1,
        },
    }


def observe(
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, Any],
    *,
    release: bool = False,
    end_pid: int = 123,
    memory_mappings: bool = False,
    process_start_ticks: int | None = None,
    events: list[str] | None = None,
) -> dict[str, Any]:
    worker = SimpleNamespace(_process=SimpleNamespace(pid=123))
    session = cast(Session, SimpleNamespace(_worker=worker))

    def result(request: dict[str, object], *, worker: SimpleNamespace) -> str:
        assert worker is session._worker
        assert request["action"] == "workerMemory"
        assert request["version"] == 3
        assert request["releaseUnused"] is release
        if events is not None:
            events.append("rpc")
        worker._process.pid = end_pid
        return json.dumps(payload)

    monkeypatch.setattr(memory, "text_result", result)
    return memory.observe(
        session,
        123,
        release=release,
        memory_mappings=memory_mappings,
        process_start_ticks=process_start_ticks,
    )


@pytest.mark.parametrize("release", [True, False])
def test_observe_requires_explicit_release_and_preserves_rpc_interval(
    monkeypatch: pytest.MonkeyPatch, release: bool
) -> None:
    payload = response()
    payload.update(releaseUnusedRequested=release, releaseMilliseconds=0.1 if release else 0)
    result = observe(monkeypatch, payload, release=release)
    assert result["end_ns"] >= result["start_ns"]
    assert result["defaultPool"] == payload["defaultPool"]


@pytest.mark.parametrize(
    "change",
    [
        {"workerPid": 124},
        {"workerPid": True},
        {"residentBytes": 0},
        {"processPeakResidentBytes": -1},
        {"defaultPool": {}},
        {"releaseMilliseconds": 0.01},
        {"releaseUnusedRequested": True},
        {"releaseMilliseconds": float("nan")},
        {"lastGcIndex": -1},
        {"scope": "process_lifetime"},
    ],
)
def test_invalid_observation_is_rejected(monkeypatch: pytest.MonkeyPatch, change: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        observe(monkeypatch, {**response(), **change})


def test_rejects_replacement_and_invalid_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="Worker changed"):
        observe(monkeypatch, response(), end_pid=124)
    payload = response()
    payload["defaultPool"]["bytesAllocated"] = -1
    with pytest.raises(ValueError, match="bytesAllocated"):
        observe(monkeypatch, payload)


def test_separate_profile_requires_cleanup_and_consistent_occupancy() -> None:
    clean = dict.fromkeys((*memory._CURRENT, *memory._PEAKS), 0)
    assert memory.profile_summary(clean) == clean
    for key in memory._CURRENT:
        with pytest.raises(ValueError, match="retained"):
            memory.profile_summary({**clean, key: 1})
    for unit in ("Bytes", "Batches"):
        with pytest.raises(ValueError, match="peak"):
            memory.profile_summary({**clean, f"peakParquetQueued{unit}": 1})
    with pytest.raises(ValueError, match="counter"):
        memory.profile_summary({})


def test_trials_counterbalance_release_across_orders_and_clients(tmp_path: Path) -> None:
    expected = [False, True, True, False]
    assert [memory.Trial(i).release for i in range(4)] == expected
    for i, release in enumerate(expected):
        trial = memory.Trial(i, tmp_path, 0)
        assert trial.release is release
        assert memory.Trial(i, tmp_path, 1).release is not release
        (tmp_path / f"q18.{i}.action0.1.ready").touch()
        trial.wait("action0")
        with pytest.raises(FileExistsError):
            trial.wait("action0")


def test_trial_uses_selected_query_for_synchronization(tmp_path: Path) -> None:
    trial = memory.Trial(0, tmp_path, 1, query=7)
    (tmp_path / "q7.0.action0.0.ready").touch()
    trial.wait("action0")
    assert (tmp_path / "q7.0.action0.1.ready").is_file()
    assert not (tmp_path / "q18.0.action0.1.ready").exists()


def test_mapping_opt_in_orders_identity_rpc_and_mapping_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []

    def identity(pid: int) -> int:
        assert pid == 123
        events.append("identity")
        return 99

    def mappings(pid: int, expected_start_ticks: int) -> memory.proc_memory.MappingSnapshot:
        assert (pid, expected_start_ticks) == (123, 99)
        events.append("smaps")
        return {
            "source": "linux_proc_smaps",
            "status": "unavailable",
            "pid": pid,
            "expected_process_start_ticks": expected_start_ticks,
            "process_start_ticks_before": 99,
            "process_start_ticks_after": 99,
            "read_attempts": 1,
            "read_start_ns": 21,
            "read_end_ns": 30,
            "totals": None,
            "categories": None,
            "errors": ["smaps_unavailable: FileNotFoundError"],
        }

    clock = iter((10, 20))
    monkeypatch.setattr(memory, "perf_counter_ns", lambda: next(clock))
    monkeypatch.setattr(memory.proc_memory, "process_start_ticks", identity)
    monkeypatch.setattr(memory.proc_memory, "mapping_snapshot", mappings)
    result = observe(monkeypatch, response(), memory_mappings=True, process_start_ticks=99, events=events)
    assert events == ["identity", "rpc", "smaps"]
    assert result["start_ns"] == 10 and result["end_ns"] == 20
    assert result["end_ns"] <= result["memory_mappings"]["read_start_ns"]
    assert result["memory_mappings"]["totals"] is None


def test_default_observation_does_not_access_proc(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(pid: int) -> int:
        raise AssertionError("Default diagnostic must not read proc identities")

    monkeypatch.setattr(memory.proc_memory, "process_start_ticks", forbidden)
    assert "memory_mappings" not in observe(monkeypatch, response())


def test_mapping_identity_is_stable_across_observations(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []
    monkeypatch.setattr(memory.proc_memory, "process_start_ticks", lambda pid: 100)
    with pytest.raises(ValueError, match="Worker changed"):
        observe(monkeypatch, response(), memory_mappings=True, process_start_ticks=99, events=events)
    assert events == []


def test_unverifiable_pre_rpc_identity_stops_observation(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []

    def missing(pid: int) -> int:
        raise FileNotFoundError("private local path")

    monkeypatch.setattr(memory.proc_memory, "process_start_ticks", missing)
    with pytest.raises(ValueError, match="Cannot verify worker identity") as failure:
        observe(monkeypatch, response(), memory_mappings=True, events=events)
    assert events == []
    assert "private local path" not in str(failure.value)


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "-1", "3600.01"])
def test_idle_bounds_reject_nonfinite_negative_and_excessive_delays(value: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        memory.idle_seconds(value)
    with pytest.raises(argparse.ArgumentTypeError):
        memory.pre_release_idle_seconds(value)


def test_idle_bounds_accept_endpoints_and_require_positive_extra_idle() -> None:
    assert memory.idle_seconds("0") == 0
    assert memory.idle_seconds("0.2") == 0.2
    assert memory.idle_seconds("3600") == memory.pre_release_idle_seconds("3600") == 3600
    with pytest.raises(argparse.ArgumentTypeError):
        memory.pre_release_idle_seconds("0")


@pytest.mark.parametrize("number", [7, 18])
@pytest.mark.parametrize("extra_idle", [None, 7.0])
@pytest.mark.parametrize("release", [False, True])
def test_idle_snapshot_precedes_the_event_and_settled_follows_configured_delay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extra_idle: float | None, release: bool, number: int
) -> None:
    events: list[str | tuple[str, float]] = []
    workload = memory.tpch.QUERIES[number]
    worker = SimpleNamespace(_process=None)
    clean = dict.fromkeys((*memory._CURRENT, *memory._PEAKS), 0)
    view = SimpleNamespace(createOrReplaceTempView=lambda name: None)

    class FakeSession:
        def __init__(self, **settings: object) -> None:
            assert settings["max_memory_bytes"] == 64 << 20
            assert settings["max_state_rows"] == 32768
            self._worker = worker
            self.read = SimpleNamespace(parquet=lambda path: view)

        def __enter__(self) -> FakeSession:
            return self

        def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
            return None

        def sql(self, sql: str) -> SimpleNamespace:
            assert sql == workload.sql
            events.append("profile")
            return SimpleNamespace(profile=lambda: clean)

    def query(
        session: Session, sql: str, ticks: int
    ) -> tuple[SimpleNamespace, list[dict[str, object]], dict[str, int]]:
        assert sql == workload.sql
        worker._process = SimpleNamespace(pid=123)
        events.append("query")
        return SimpleNamespace(column_names=["value"], schema=object()), [], {"start_ns": 1, "end_ns": 2}

    def reading(
        session: Session,
        pid: int,
        *,
        release: bool = False,
        memory_mappings: bool = False,
        process_start_ticks: int | None = None,
    ) -> dict[str, Any]:
        assert not memory_mappings and process_start_ticks is None
        events.append("release" if release else "observe")
        return {"ordinal": len(events)}

    def normalized(rows: Iterable[tuple[object, ...]], *args: object, **kwargs: object) -> memory.tpch.Rows:
        return []

    monkeypatch.setattr(memory, "Session", FakeSession)
    monkeypatch.setattr(memory.cold, "query_action", query)
    monkeypatch.setattr(memory, "observe", reading)
    monkeypatch.setattr(memory, "sleep", lambda seconds: events.append(("sleep", seconds)))
    monkeypatch.setattr(memory.tpch, "output_schema", lambda *args: [{"name": "value"}])
    monkeypatch.setattr(memory.tpch, "normalize", normalized)
    result, _ = memory.sample(
        tmp_path,
        ["value"],
        [],
        None,
        trial=memory.Trial(1 if release else 0, query=number),
        settings={**memory._SETTINGS, "max_memory_bytes": 64 << 20, "max_state_rows": 32768},
        warm_repeats=1,
        track_warm_memory=False,
        idle_seconds=2,
        pre_release_idle_seconds=extra_idle,
    )
    expected: list[str | tuple[str, float]] = ["query", "observe", "query", "observe"]
    if extra_idle is not None:
        expected.extend([("sleep", extra_idle), "observe"])
        assert result["before"]["ordinal"] < result["after_pre_release_idle"]["ordinal"] < result["event"]["ordinal"]
    else:
        assert "after_pre_release_idle" not in result
    expected.extend(["release" if release else "observe", ("sleep", 2), "observe", "query", "observe", "profile"])
    assert events == expected
    assert [action["kind"] for action in result["actions"]] == ["first", "warm", "revisit"]


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--max-state-rows", "0"),
        ("--max-state-rows", str(2**31)),
        ("--max-memory-bytes", "0"),
        ("--max-memory-bytes", str(2**63)),
    ],
)
def test_main_rejects_out_of_range_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str, value: str
) -> None:
    monkeypatch.setattr("sys.platform", "linux")
    monkeypatch.delenv("REPARK_CLI", raising=False)
    monkeypatch.delenv("QENGINE_CLI", raising=False)
    monkeypatch.setattr(
        "sys.argv",
        ["tpch_worker_memory", flag, value, "--output", str(tmp_path / "out.json")],
    )
    with pytest.raises(SystemExit) as error:
        memory.main()
    assert error.value.code == 2
