from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from qengine import Session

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
    monkeypatch: pytest.MonkeyPatch, payload: dict[str, Any], *, release: bool = False, end_pid: int = 123
) -> dict[str, Any]:
    worker = SimpleNamespace(_process=SimpleNamespace(pid=123))
    session = cast(Session, SimpleNamespace(_worker=worker))

    def result(request: dict[str, object], *, worker: SimpleNamespace) -> str:
        assert worker is session._worker
        assert request["action"] == "workerMemory"
        assert request["version"] == 3
        assert request["releaseUnused"] is release
        worker._process.pid = end_pid
        return json.dumps(payload)

    monkeypatch.setattr(memory, "text_result", result)
    return memory.observe(session, 123, release=release)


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
