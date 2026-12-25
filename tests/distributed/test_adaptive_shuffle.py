"""Adaptive placement preserves bucket ownership, resource bounds and durable winners."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from repark_dotnet import Session, jobs, shuffle
from repark_dotnet import functions as F
from repark_dotnet._adaptive_shuffle import plan, prepare
from repark_dotnet._distributed_stages import DistributedJobResult
from repark_dotnet._job_checkpoint import PartitionResult, digest
from repark_dotnet.distributed import scan

if TYPE_CHECKING:
    from tests.conftest import RemoteWorkers


def write(path: Path, table: pa.Table) -> jobs.Partition:
    with pa.ipc.new_stream(str(path), table.schema) as writer:
        writer.write_table(table, max_chunksize=13)
    return jobs.Partition(path.stem, path, "ipc")


def rows(result: shuffle.GroupedJobResult | DistributedJobResult) -> Counter[tuple[Any, ...]]:
    return Counter(tuple(row.values()) for batch in result.iter_batches() for row in batch.to_pylist())


def synthetic(rows: list[int], sizes: list[int]) -> list[PartitionResult]:
    return [
        PartitionResult(str(i), Path(str(i)), "attempt", count, size, "a" * 64)
        for i, (count, size) in enumerate(zip(rows, sizes, strict=True))
    ]


def test_schedule_is_deterministic_adjacent_bounded_and_heavy_first() -> None:
    groups, order = plan(synthetic([3, 4, 100, 2, 2, 1, 0], [20, 30, 1000, 40, 40, 40, 10]), 10, 100)
    assert [g.buckets for g in groups] == [(0, 1), (2,), (3, 4), (5, 6)]
    assert order[0] == 1 and groups[1].heavy
    assert [i for group in groups for i in group.buckets] == list(range(7))
    for group in groups:
        if group.heavy:
            assert len(group.buckets) == 1
        else:
            assert group.rows <= 10 and group.bytes <= 100
    assert (groups, order) == plan(synthetic([3, 4, 100, 2, 2, 1, 0], [20, 30, 1000, 40, 40, 40, 10]), 10, 100)


@pytest.mark.parametrize("spill", [True, False])
def test_coalescing_preserves_duplicate_null_and_order_sensitive_groups(tmp_path: Path, spill: bool) -> None:
    data = pa.table(
        {
            "k": ["hot"] * 93 + [None] * 15 + [str(i) for i in range(20)],
            "v": [1e16, -1e16, 1.0] * 42 + [1.0, 2.0],
            "label": [f"first-{i}" for i in range(128)],
            "rank": [0] * 128,
        }
    )
    parts = [write(tmp_path / f"input-{i}.arrows", data.slice(i * 64, 64)) for i in range(2)]
    metrics = [
        F.sum("v").alias("sum"),
        F.avg("v").alias("avg"),
        F.count().alias("n"),
        F.min_by("label", "rank").alias("first"),
    ]
    with Session() as s:
        expected = Counter(tuple(row.values()) for row in s.createDataFrame(data).groupBy("k").agg(*metrics).collect())
    output = shuffle.run_grouped_aggregate(
        parts,
        tmp_path / "job",
        keys=["k"],
        metrics=metrics,
        reducers=16,
        max_workers=2,
        adaptive_reducers=True,
        reducer_target_rows=32,
        reducer_target_bytes=1 << 20,
        spill=spill,
    )
    assert rows(output) == expected
    assert output.adaptive is not None and len(output.reducers) < 16
    assert sum(part.input_rows for part in output.reducers) == data.num_rows
    heavy = [i for i, g in enumerate(output.adaptive.groups) if g.heavy]
    assert heavy and output.adaptive.run_order[0] in heavy
    assert all(len(output.adaptive.groups[i].buckets) == 1 for i in heavy)
    assert len(output.adaptive.exchanges) == len(output.reducers)
    assert (tmp_path / "job/adaptive.json").is_file()
    assert not list((tmp_path / "job").rglob(".attempt-*"))


def test_distributed_partial_aggregation_continuations_and_explain(tmp_path: Path) -> None:
    data = pa.table({"k": [None, 0, 1, 2] * 16, "v": [None, 1, 2, 3] * 16})
    parts = [write(tmp_path / "input.arrows", data)]
    distributed = scan(parts).group_by("k").agg(F.count().alias("n"), F.min("v").alias("lo"), F.max("v").alias("hi"))
    explanation = distributed.explain(reducers=8, adaptive_reducers=True, reducer_target_rows=10)
    assert explanation["adaptiveReducers"]["decision"] == "verified-exchange-rows-and-bytes"
    assert "adaptiveReducers" not in distributed.explain()
    output = (
        distributed.order_by("k")
        .limit(3)
        .run(tmp_path / "job", reducers=8, adaptive_reducers=True, reducer_target_rows=10, partial_aggregation=True)
    )
    assert isinstance(output, DistributedJobResult) and isinstance(output.base, shuffle.GroupedJobResult)
    assert output.base.adaptive is not None and len(output.base.reducers) == 1
    assert [row for batch in output.iter_batches() for row in batch.to_pylist()] == [
        {"k": None, "n": 16, "lo": None, "hi": None},
        {"k": 0, "n": 16, "lo": 1, "hi": 1},
        {"k": 1, "n": 16, "lo": 2, "hi": 2},
    ]


def test_native_retry_and_recovery_reuse_persisted_schedule_and_winners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parts = [write(tmp_path / "input.arrows", pa.table({"k": list(range(100)), "v": [1] * 100}))]
    root = tmp_path / "job"
    original = shuffle._local_reduce
    calls: list[int] = []
    outputs: list[Path] = []

    def interrupted(command: list[str], lease: int, bucket: int, *args: Any) -> str:
        calls.append(bucket)
        result = original(command, lease, bucket, *args)
        if len(calls) == 2:
            outputs.append(args[1])
            raise jobs.JobError("worker_failed", "injected interruption before publication", retryable=True)
        return result

    options: dict[str, Any] = dict(
        keys=["k"],
        metrics=[F.count().alias("n")],
        reducers=8,
        max_workers=1,
        adaptive_reducers=True,
        reducer_target_rows=20,
        max_attempts=1,
    )
    monkeypatch.setattr(shuffle, "_local_reduce", interrupted)
    with pytest.raises(jobs.JobError) as error:
        shuffle.run_grouped_aggregate(parts, root, **options)
    assert error.value.code == "worker_failed"
    schedule = (root / "adaptive.json").read_bytes()
    prior = {p: p.read_bytes() for p in root.glob("**/winner/commit.json")}
    first = calls[0]
    calls.clear()

    def resume(command: list[str], lease: int, bucket: int, *args: Any) -> str:
        calls.append(bucket)
        return original(command, lease, bucket, *args)

    monkeypatch.setattr(shuffle, "_local_reduce", resume)
    result = shuffle.run_grouped_aggregate(parts, root, **options)
    assert first not in calls and len(calls) == len(result.reducers) - 1
    assert rows(result) == Counter((i, 1) for i in range(100))
    assert (root / "adaptive.json").read_bytes() == schedule
    assert all(p.read_bytes() == receipt for p, receipt in prior.items())
    assert not list(root.rglob(".attempt-*"))
    assert outputs and not outputs[0].exists()


@pytest.mark.parametrize("cancelled", [False, True])
def test_fresh_attempts_after_retry_or_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    parts = [write(tmp_path / "input.arrows", pa.table({"k": [1, 1, None], "v": [1, 2, 3]}))]
    original = shuffle._local_reduce
    calls: list[Path] = []
    cancel = Event()

    def fail_once(*args: Any, **kwargs: Any) -> str:
        result = original(*args, **kwargs)
        calls.append(args[4])
        if len(calls) == 1:
            if cancelled:
                cancel.set()
            else:
                raise jobs.JobError("worker_failed", "one lost attempt", retryable=True)
        return result

    monkeypatch.setattr(shuffle, "_local_reduce", fail_once)
    options: dict[str, Any] = dict(
        keys=["k"], metrics=[F.count().alias("n")], reducers=8, adaptive_reducers=True, max_attempts=2, cancel=cancel
    )
    if cancelled:
        with pytest.raises(jobs.JobError) as error:
            shuffle.run_grouped_aggregate(parts, tmp_path / "job", **options)
        assert error.value.code == "cancelled"
        assert not (tmp_path / "job/complete.json").exists()
        cancel.clear()
    result = shuffle.run_grouped_aggregate(parts, tmp_path / "job", **options)
    assert rows(result) == Counter([(1, 2), (None, 1)])
    assert len(calls) == len(set(calls)) == 2
    assert not list((tmp_path / "job").rglob(".attempt-*"))


@pytest.mark.parametrize("tamper", ["schedule", "coalesced"])
def test_schedule_or_coalesced_input_tampering_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tamper: str
) -> None:
    parts = [write(tmp_path / "input.arrows", pa.table({"k": [1, None, 2]}))]
    options: dict[str, Any] = dict(keys=["k"], metrics=[F.count().alias("n")], reducers=8, adaptive_reducers=True)
    root = tmp_path / "job"
    result = shuffle.run_grouped_aggregate(parts, root, **options)
    if tamper == "schedule":
        path = root / "adaptive.json"
        document = json.loads(path.read_bytes())
        document["groups"][0]["rows"] += 1
        path.write_text(json.dumps(document))
    else:
        assert result.adaptive is not None
        path = result.adaptive.exchanges[0].path
        with path.open("r+b") as stream:
            stream.seek(16)
            value = stream.read(1)
            stream.seek(16)
            stream.write(bytes([value[0] ^ 1]))
    monkeypatch.setattr(shuffle, "_local_reduce", lambda *a, **k: pytest.fail("reducer ran after tampering"))
    with pytest.raises(jobs.JobError) as error:
        shuffle.run_grouped_aggregate(parts, root, **options)
    assert error.value.code == "checkpoint_corrupt"


def test_targets_are_clipped_to_state_memory_output_and_schema_is_checked(tmp_path: Path) -> None:
    first = write(tmp_path / "a.arrows", pa.table({"k": [1, 2]}))
    second = write(tmp_path / "b.arrows", pa.table({"k": [3, 4]}))
    inputs = [
        PartitionResult("exchange", Path(p.path), "attempt", 2, Path(p.path).stat().st_size, digest(Path(p.path)))
        for p in [first, second]
    ]
    runtime = shuffle._Runtime(
        [], ["k"], 2, 1, 1, {"maxMemoryBytes": 65536, "maxStateRows": 3}, 1000, None, Event(), None
    )
    root = tmp_path / "job"
    root.mkdir()
    schedule = prepare(root, "id", inputs, pa.schema([("k", pa.int64())]), runtime, 1000000, 1000000, 1)
    assert schedule.target_rows == 3 and schedule.target_bytes == 1000
    assert all(len(g.buckets) == 1 for g in schedule.groups)
    bad = write(tmp_path / "bad.arrows", pa.table({"k": ["a"]}))
    inputs.append(
        PartitionResult("exchange", Path(bad.path), "attempt", 1, Path(bad.path).stat().st_size, digest(Path(bad.path)))
    )
    other = tmp_path / "other"
    other.mkdir()
    with pytest.raises(jobs.JobError) as error:
        prepare(other, "id", inputs, pa.schema([("k", pa.int64())]), runtime, 100, 10000, 1)
    assert error.value.code == "schema_mismatch" and not (other / "adaptive.json").exists()


def test_configuration_changes_cannot_reuse_a_checkpoint_and_default_is_unchanged(tmp_path: Path) -> None:
    parts = [write(tmp_path / "input.arrows", pa.table({"k": [1, 1]}))]
    root = tmp_path / "job"
    options: dict[str, Any] = dict(keys=["k"], metrics=[F.count().alias("n")], reducers=4)
    result = shuffle.run_grouped_aggregate(parts, root, **options)
    assert result.adaptive is None and len(result.reducers) == 4
    assert not (root / "adaptive.json").exists() and "adaptiveReducers" not in json.loads(
        (root / "grouped.json").read_bytes()
    )
    with pytest.raises(jobs.JobError) as error:
        shuffle.run_grouped_aggregate(parts, root, **options, adaptive_reducers=True)
    assert error.value.code == "checkpoint_mismatch"
    adaptive = tmp_path / "adaptive"
    shuffle.run_grouped_aggregate(parts, adaptive, **options, adaptive_reducers=True, reducer_target_rows=8)
    with pytest.raises(jobs.JobError) as error:
        shuffle.run_grouped_aggregate(parts, adaptive, **options, adaptive_reducers=True, reducer_target_rows=9)
    assert error.value.code == "checkpoint_mismatch"


@pytest.mark.parametrize(
    "option,value", [("adaptive_reducers", 1), ("reducer_target_rows", 0), ("reducer_target_bytes", False)]
)
def test_invalid_configuration_fails_before_tasks(
    tmp_path: Path, option: str, value: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(shuffle._transport, "_host_command", lambda: pytest.fail("host lookup"))
    options: dict[str, Any] = {option: value}
    with pytest.raises(ValueError):
        shuffle.run_grouped_aggregate([], tmp_path / "job", keys=["k"], metrics=[F.count()], **options)


def test_join_adaptive_placement_is_explicitly_outside_scope(tmp_path: Path) -> None:
    path = write(tmp_path / "data.arrows", pa.table({"k": [1]}))
    joined = scan([path]).join(scan([path]), on=["k"])
    with pytest.raises(ValueError, match="grouped"):
        joined.explain(adaptive_reducers=True)
    with pytest.raises(ValueError, match="grouped"):
        joined.run(tmp_path / "job", adaptive_reducers=True)
    assert not (tmp_path / "job").exists()


def test_coalesced_reducer_uses_the_existing_remote_backend_contract(
    tmp_path: Path, remote_workers: RemoteWorkers
) -> None:
    pool, _ = remote_workers
    parts = [write(tmp_path / "input.arrows", pa.table({"k": [1, 1, None, 2], "v": [1, 2, 3, 4]}))]
    result = shuffle.run_grouped_aggregate(
        parts,
        tmp_path / "job",
        keys=["k"],
        metrics=[F.count().alias("n"), F.sum("v").alias("sum")],
        reducers=8,
        adaptive_reducers=True,
        backend=pool,
    )
    assert len(result.reducers) == 1 and result.adaptive is not None
    assert result.reducers[0].input_rows == 4
    assert rows(result) == Counter([(1, 2, 3), (None, 1, 3), (2, 1, 4)])
