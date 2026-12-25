from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session, Window, jobs, shuffle
from repark_dotnet import functions as F
from repark_dotnet._distributed_stages import DistributedJobResult
from repark_dotnet.distributed import PlacementError, current_timestamp, scan
from repark_dotnet.shuffle import GroupedJobResult, JoinedJobResult

if TYPE_CHECKING:
    from repark_dotnet.jobs import Partition

    from tests.conftest import RemoteWorkers


def _parts(tmp_path: Path, table: pa.Table, name: str) -> list[Partition]:
    output = []
    split = table.num_rows // 2
    for i, (fmt, part) in enumerate((("ipc", table.slice(0, split)), ("parquet", table.slice(split)))):
        path = tmp_path / f"{name}-{i}"
        if fmt == "ipc":
            with pa.ipc.new_stream(str(path), part.schema) as writer:
                writer.write_table(part, max_chunksize=4)
        else:
            pq.write_table(part, path, row_group_size=4)
        output.append(jobs.Partition(str(i), path, fmt))
    return output


def _bag(rows: Iterable[dict[str, Any]]) -> Counter[tuple[Any, ...]]:
    return Counter(tuple(row.values()) for row in rows)


def _rows(result: GroupedJobResult | JoinedJobResult | DistributedJobResult) -> Iterator[dict[str, Any]]:
    return (row for batch in result.iter_batches() for row in batch.to_pylist())


def test_grouped_filters_prune_exchange_columns_and_spill(tmp_path: Path) -> None:
    rows = [
        {
            "key": "hot" if i % 6 else (None if i % 12 == 0 else str(i)),
            "price": Decimal(i % 7).scaleb(-2) if i % 9 else None,
            "take": i % 5,
            "position": i,
            "label": str(i % 4),
            "unused": "wide" * 256,
        }
        for i in range(96)
    ]
    schema = pa.schema(
        [
            ("key", pa.string()),
            ("price", pa.decimal128(10, 2)),
            ("take", pa.int64()),
            ("position", pa.int64()),
            ("label", pa.string()),
            ("unused", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    parts = _parts(tmp_path, table, "group")
    keep = (F.col("take") > 1) & F.col("position").isNotNull()
    metrics = (F.sum("price").alias("sales"), F.count().alias("n"), F.max_by("label", "position").alias("recent"))
    plan = scan(parts).filter(keep).select("key", "price", "label", "position").group_by("key").agg(*metrics)
    explanation = plan.explain(reducers=3)
    assert explanation["distribution"] == {"kind": "hash", "keys": ["key"], "version": 1}
    assert explanation["outputOrder"] == "unspecified"
    assert explanation["reducerExecutor"] == "local-native-process"
    assert explanation["exchanges"] == [{"input": "input", "executor": "local-checkpoint-coordinator", "kind": "hash"}]
    side = explanation["scans"]["input"]
    assert side["exchangeColumns"] == ["key", "price", "label", "position"]
    assert side["requiredColumns"] == ["key", "label", "position", "price", "take"]
    assert side["estimatedInputBytes"] == sum(Path(p.path).stat().st_size for p in parts)

    with Session() as native:
        expected = native.createDataFrame(table).filter(keep).groupBy("key").agg(*metrics).collect()
    root = tmp_path / "grouped"
    result = plan.run(root, reducers=3, max_state_rows=2, max_memory_bytes=256 << 10, batch_size=4)
    assert isinstance(result, GroupedJobResult)
    assert _bag(_rows(result)) == _bag(expected)
    assert sorted(r.bucket for r in result.reducers) == [0, 1, 2]
    assert sum(r.input_rows for r in result.reducers) == sum(row["n"] for row in expected) < table.num_rows
    assert any(row["key"] is None for row in expected) and max(row["n"] for row in expected) > 40
    assert len({r.worker for r in result.reducers}) == 3
    for r in result.exchanges:
        with pa.ipc.open_stream(r.path) as reader:
            assert reader.schema.names == side["exchangeColumns"]
    records = [json.loads(p.read_bytes()) for p in root.glob("maps/*/winner/commit.json")]
    assert all(r["outputRows"] < r["inputRows"] for r in records)
    meta = json.loads((root / "grouped.json").read_bytes())
    assert meta["placement"]["planDigest"] == explanation["planDigest"]
    assert all(len(p["sha256"]) == 64 for p in meta["inputs"])


def test_left_join_side_filters_preserve_null_extension_and_duplicates(tmp_path: Path) -> None:
    left = pa.table({"k": [1, 1, None, 2, 3, 4], "l": ["x", "x", "nil", "two", "three", "four"], "unused": [100] * 6})
    right = pa.table(
        {
            "k": [1, None, 2, 1, 4, 3],
            "r": ["yes", "nil", "skip", "yes", "skip", "yes"],
            "flag": [True, True, False, True, None, False],
            "unused": [200] * 6,
        }
    )
    lp, rp = _parts(tmp_path, left, "left"), _parts(tmp_path, right, "right")
    left_scan = scan(lp).select("k", "l")
    right_scan = scan(rp).filter(F.col("flag")).select("k", "r")
    plan = left_scan.join(right_scan, "k", "left")
    assert [e["input"] for e in plan.explain()["exchanges"]] == ["left", "right"]
    result = plan.run(tmp_path / "left-join", max_state_rows=1, max_memory_bytes=256 << 10, batch_size=3)
    assert isinstance(result, JoinedJobResult)
    assert _bag(_rows(result)) == Counter(
        {(1, "x", "yes"): 4, (None, "nil", None): 1, (2, "two", None): 1, (3, "three", None): 1, (4, "four", None): 1}
    )
    with pa.ipc.open_stream(result.reducers[0].path) as reader:
        assert reader.schema.names == ["k", "l", "r"] and reader.schema.field("r").nullable
    assert sum(r.right_rows for r in result.reducers) == 3
    assert _bag(_rows(left_scan.join(right_scan, "k").run(tmp_path / "inner-join"))) == Counter({(1, "x", "yes"): 4})


@pytest.mark.parametrize("how", ["left_semi", "left_anti"])
def test_existence_joins_require_local_placement(tmp_path: Path, how: str) -> None:
    parts = [jobs.Partition("part", tmp_path / "input.parquet", "parquet")]
    source = scan(parts)
    with pytest.raises(PlacementError, match="Only inner and left equijoins are distributed"):
        source.join(source, "id", how)
    with pytest.raises(ValueError, match="how must be 'inner' or 'left'"):
        shuffle.run_partitioned_join(parts, parts, tmp_path / "job", keys=["id"], how=how)
    assert not list(tmp_path.iterdir())


def test_parquet_map_pushes_down_scalar_columns_past_unused_nested_input(tmp_path: Path) -> None:
    # Only the predicate and output columns should reach the physical scan.
    path = tmp_path / "nested.parquet"
    pq.write_table(
        pa.table({"k": [1, 1, None], "include": [1, 0, 1], "nested": [[1], [2, 3], []]}), path, row_group_size=1
    )
    plan = (
        scan([jobs.Partition("source", path, "parquet")])
        .filter(F.col("include") == 1)
        .group_by("k")
        .agg(F.count().alias("n"))
    )
    assert plan.explain()["scans"]["input"]["requiredColumns"] == ["include", "k"]
    assert _bag(_rows(plan.run(tmp_path / "nested"))) == Counter({(1, 1): 1, (None, 1): 1})


def test_remote_recovery_pins_clock_plan_semantic_profile_and_file_identity(
    tmp_path: Path, remote_workers: RemoteWorkers, monkeypatch: pytest.MonkeyPatch
) -> None:
    from repark_dotnet import distributed

    pool, _ = remote_workers
    clock = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
    table = pa.table(
        {"k": [1, 2, 1, 3], "event": [clock - timedelta(seconds=1), clock, clock, clock + timedelta(seconds=1)]}
    )
    parts = _parts(tmp_path, table, "clock")
    source = scan(parts)
    cutoff = F.col("event") <= current_timestamp()
    plan = source.filter(cutoff).group_by("k").agg(F.count().alias("n"))
    with pytest.raises(PlacementError, match="explicit query_clock"):
        plan.explain()
    assert plan.explain(backend=pool, query_clock=clock)["reducerExecutor"] == "remote-reducer-backend"
    root = tmp_path / "recover"
    calls = []
    original = pool.reduce

    def disconnect(bucket: int, *args: Any, **kwargs: Any) -> str:
        calls.append(bucket)
        if bucket == 1:
            assert (root / "reducers/part-00000000/winner/commit.json").is_file()
            raise jobs.JobError("remote_unavailable", "injected interrupted transfer", retryable=True)
        return original(bucket, *args, **kwargs)

    monkeypatch.setattr(pool, "reduce", disconnect)
    opts: dict[str, Any] = {"query_clock": clock, "backend": pool, "max_workers": 1, "max_attempts": 1}
    with pytest.raises(jobs.JobError) as failed:
        plan.run(root, **opts)
    assert failed.value.code == "remote_unavailable" and calls == [0, 1]
    assert not (root / "complete.json").exists()
    committed = {f: f.read_bytes() for f in root.rglob("winner/commit.json")}
    assert len(committed) == 2 + 2 + 1

    changed = source.filter(F.col("event") < current_timestamp()).group_by("k").agg(F.count().alias("n"))
    for alternate, kwargs in [
        (changed, opts),
        (plan, {**opts, "query_clock": clock + timedelta(seconds=1)}),
        (plan, {**opts, "reducers": 3}),
    ]:
        with pytest.raises(jobs.JobError) as mismatch:
            alternate.run(root, **kwargs)
        assert mismatch.value.code == "checkpoint_mismatch"
    with monkeypatch.context() as override:
        override.setattr(distributed, "_PROFILE", "different-semantic-profile")
        with pytest.raises(jobs.JobError) as mismatch:
            plan.run(root, **opts)
        assert mismatch.value.code == "checkpoint_mismatch"
    assert calls == [0, 1]

    def resume(bucket: int, *args: Any, **kwargs: Any) -> str:
        calls.append(bucket)
        return original(bucket, *args, **kwargs)

    monkeypatch.setattr(pool, "reduce", resume)
    equivalent_clock = clock.astimezone(timezone(timedelta(hours=2)))
    result = plan.run(root, **{**opts, "query_clock": equivalent_clock})
    assert isinstance(result, GroupedJobResult)
    assert calls == [0, 1, 1] and len({r.worker for r in result.reducers}) == 2
    assert _bag(_rows(result)) == Counter({(1, 2): 1, (2, 1): 1})
    assert all(f.read_bytes() == data for f, data in committed.items())
    assert plan.run(root, **opts).fingerprint == result.fingerprint and calls == [0, 1, 1]

    changed_table = table.slice(1, 1)
    with pa.ipc.new_stream(str(parts[0].path), changed_table.schema) as writer:
        writer.write_table(changed_table)
    with pytest.raises(jobs.JobError) as mismatch:
        plan.run(root, **opts)
    assert mismatch.value.code == "checkpoint_mismatch" and calls == [0, 1, 1]


def test_unsupported_operators_and_schema_fail_before_any_task(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = scan(_parts(tmp_path, pa.table({"k": [1, 2], "v": [1, 2]}), "input"))
    count = F.count().alias("n")
    plan = source.group_by("k").agg(count)
    for operation in [
        lambda: source.group_by(),
        lambda: source.order_by("k"),
        lambda: plan.order_by(F.col("n") + 1),
        lambda: source.window("k"),
        lambda: source.join(source, "k", "full"),
        lambda: plan.filter(F.col("n") > 1),
        lambda: source.group_by("k").agg(F.sum(F.col("v") + 1)),
        lambda: plan.window("position", F.row_number().over(Window.orderBy("n"))),
        lambda: plan.explain(backend=object()),  # type: ignore[arg-type]  # Reject an invalid backend at runtime.
    ]:
        with pytest.raises(PlacementError):
            operation()
    monkeypatch.setattr(shuffle._transport, "_host_command", lambda: pytest.fail("native host lookup called"))
    monkeypatch.setattr(jobs, "_engine_build", lambda *args: pytest.fail("native build probe called"))
    monkeypatch.setattr(shuffle, "_side", lambda *args: pytest.fail("mapper job called"))
    rejected = [
        source.select("k").filter(F.col("v") > 0).group_by("k").agg(count),
        source.filter(F.col("v")).group_by("k").agg(count),
        source.filter((F.col("v") + 1) > 0).group_by("k").agg(count),
        source.filter(F.col("v") == "1").group_by("k").agg(count),
        source.group_by("missing").agg(count),
        plan.order_by("missing"),
        plan.window("n", F.rank().over(Window.partitionBy("k").orderBy("n"))),
    ]
    for invalid in rejected:
        with pytest.raises(PlacementError):
            invalid.run(tmp_path / "never")
    enormous = source.filter(F.col("k") == "x" * (4 << 20)).group_by("k").agg(count)
    with pytest.raises(PlacementError, match="Incompatible filter operands"):
        enormous.run(tmp_path / "never")
    too_many = source
    for _ in range(25):
        too_many = too_many.filter(F.col("k") > 0)
    with pytest.raises(PlacementError, match="Too many input filters"):
        too_many.group_by("k").agg(count).run(tmp_path / "never")
    other = scan(_parts(tmp_path, pa.table({"k": pa.array([1, 2], type=pa.int32())}), "other"))
    with pytest.raises(jobs.JobError, match="different input types"):
        source.join(other, "k").run(tmp_path / "never")
    assert not (tmp_path / "never").exists()


@pytest.mark.parametrize("spill", [False, True])
def test_global_sort_limit_merges_all_buckets_and_preserves_ties(tmp_path: Path, spill: bool) -> None:
    source = scan(_parts(tmp_path, pa.table({"k": list(range(145)), "v": [i % 7 for i in range(145)]}), "order"))
    grouped = source.group_by("k").agg(F.max("v").alias("v"))
    plan = grouped.order_by(F.col("v").desc()).limit(23)
    layout = plan.explain(reducers=5)
    assert layout["distribution"] == {"kind": "single"}
    assert layout["outputOrder"] == [{"column": "v", "descending": True}]
    assert layout["stages"][0]["count"] == 23
    assert layout["exchanges"][-1]["kind"] == "ordered-merge"
    options: dict[str, Any] = dict(
        reducers=5, batch_size=5, spill=spill, max_state_rows=2 if spill else 1_000, max_memory_bytes=128 << 10
    )
    result = plan.run(tmp_path / "order-run", **options)
    assert isinstance(result, DistributedJobResult)
    base_rows = list(_rows(result.base))
    assert sum(p.rows > 0 for p in result.base.reducers) == 5
    assert list(_rows(result)) == sorted(base_rows, key=lambda r: -r["v"])[:23]
    assert len(result.stages[0].intermediate) == 8 and len(result.partitions) == 1
    assert plan.run(result.checkpoint, **options) == result

    prefix = grouped.limit(12).run(tmp_path / "prefix", **options)
    assert isinstance(prefix, DistributedJobResult)
    assert list(_rows(prefix)) == list(_rows(prefix.base))[:12]
    empty = grouped.order_by("k").limit(0).run(tmp_path / "empty", **options)
    assert isinstance(empty, DistributedJobResult)
    assert list(_rows(empty)) == [] and empty.partitions[0].rows == 0
    with pa.ipc.open_stream(empty.partitions[0].path) as reader:
        assert reader.schema.names == ["k", "v"]


def test_window_repartitions_join_output_and_orders_ranking(tmp_path: Path) -> None:
    left = pa.table({"k": list(range(31)), "segment": [None if i % 2 else "hot" for i in range(31)]})
    right = pa.table({"k": list(range(25)), "value": [i % 3 for i in range(25)]})
    joined = scan(_parts(tmp_path, left, "wl")).join(scan(_parts(tmp_path, right, "wr")), "k", "left")
    rank = F.rank().over(Window.partitionBy("segment").orderBy(F.col("value").desc()))
    plan = joined.window("rank", rank).order_by("rank", "k")
    opts: dict[str, Any] = dict(reducers=3, batch_size=3, max_state_rows=2, max_memory_bytes=256 << 10)
    result = plan.run(tmp_path / "window", **opts)
    assert isinstance(result, DistributedJobResult)
    description = plan.explain(reducers=3)
    assert description["stages"][0]["distribution"]["keys"] == ["segment"]
    assert len(result.stages[0].maps) == 3 and len(result.stages[0].exchanges) == 3
    assert sum(part.rows for part in result.stages[0].partitions) == 31
    with Session() as native:
        expected = (
            native.createDataFrame(left)
            .join(native.createDataFrame(right), "k", "left")
            .withColumn("rank", rank)
            .orderBy("rank", "k")
            .collect()
        )
    assert list(_rows(result)) == expected
    assert result == plan.run(result.checkpoint, **opts)


def test_ordered_merge_preserves_native_null_float_timestamp_and_utf8_order(tmp_path: Path) -> None:
    keys = list(range(42))
    score = [None, float("-inf"), -1.0, -0.0, 0.0, float("inf"), float("nan")]
    times = [1, 3, 2]
    text = ["q", "\ue000", "\U00010000"]
    table = pa.table(
        {
            "k": keys,
            "score": [score[k % 7] for k in keys],
            "time": pa.array([times[k // 7 % 3] for k in keys]).cast(pa.timestamp("ns")),
            "text": [text[k // 3 % 3] for k in keys],
        }
    )
    left = scan(_parts(tmp_path, table, "typed-left"))
    right = scan(_parts(tmp_path, pa.table({"k": keys}), "typed-right"))
    result = (
        left.join(right, "k")
        .order_by("score", F.col("time").desc(), "text", "k")
        .run(tmp_path / "typed-order", reducers=3, batch_size=4, max_state_rows=2)
    )
    order = [0, 1, 2, 3, 3, 4, 5]  # Null, -inf, finite (both zeros tie), inf, NaN.
    expected = sorted(keys, key=lambda k: (order[k % 7], -times[k // 7 % 3], text[k // 3 % 3], k))
    assert [key for batch in result.iter_batches() for key in batch["k"].to_pylist()] == expected


def test_merge_cancel_resume_and_rejects_changed_checkpoint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from repark_dotnet import _distributed_stages

    source = scan(_parts(tmp_path, pa.table({"k": list(range(35)), "v": list(range(35))}), "recover-merge"))
    grouped = source.group_by("k").agg(F.max("v").alias("v"))
    plan = grouped.order_by(F.col("v").desc()).limit(10)
    checkpoint = tmp_path / "recover-merge"
    cancel = Event()
    original = _distributed_stages._merge

    def interrupt(*args: Any) -> None:
        cancel.set()
        return original(*args)

    with monkeypatch.context() as patch:
        patch.setattr(_distributed_stages, "_merge", interrupt)
        with pytest.raises(jobs.JobError) as failed:
            plan.run(checkpoint, reducers=3, max_workers=1, cancel=cancel)
    assert failed.value.code == "cancelled"
    assert not (checkpoint / "complete.json").exists()
    committed = {p: p.read_bytes() for p in checkpoint.rglob("winner/commit.json")}
    assert len(committed) == 11
    with pytest.raises(jobs.JobError) as mismatch:
        grouped.order_by("v").limit(10).run(checkpoint, reducers=3)
    assert mismatch.value.code == "checkpoint_mismatch"
    result = plan.run(checkpoint, reducers=3)
    assert isinstance(result, DistributedJobResult)
    assert [r["v"] for r in _rows(result)] == list(range(34, 24, -1))
    assert all(p.read_bytes() == data for p, data in committed.items())
    assert (checkpoint / "complete.json").is_file()
    result.partitions[0].path.write_bytes(b"broken")
    with pytest.raises(jobs.JobError) as corrupt:
        plan.run(checkpoint, reducers=3)
    assert corrupt.value.code == "checkpoint_corrupt"


def test_partial_aggregation_after_filter_and_raw_fallback(tmp_path: Path) -> None:
    table = pa.table({"key": [1, 1, 2, None] * 30, "v": [1, 2, None, 3] * 30})
    parts = _parts(tmp_path, table, "partial")
    grouped = scan(parts).filter(F.col("v") > 1).group_by("key")
    plan = grouped.agg(F.count().alias("n"), F.max("v").alias("v"))
    assert plan.explain(partial_aggregation=True)["partialAggregation"]
    job = plan.run(tmp_path / "combined", partial_aggregation=True)
    assert isinstance(job, GroupedJobResult)
    assert sum(r.input_rows for r in job.reducers) == 4
    assert _bag(_rows(job)) == Counter({(1, 30, 2): 1, (None, 30, 3): 1})
    raw = grouped.agg(F.sum("v").alias("v"))
    assert not raw.explain(partial_aggregation=True)["partialAggregation"]
    fallback = raw.run(tmp_path / "raw", partial_aggregation=True)
    assert isinstance(fallback, GroupedJobResult)
    assert sum(r.input_rows for r in fallback.reducers) == 60
    assert _bag(_rows(fallback)) == Counter({(1, 60): 1, (None, 90): 1})


@pytest.mark.parametrize("descending", [True, False])
def test_distributed_null_placement_survives_topk_merge_and_replay(tmp_path: Path, descending: bool) -> None:
    keys = list(range(45))
    values = [None if k % 4 == 1 else k % 7 for k in keys]
    table = pa.table({"k": keys, "value": values})
    left = scan(_parts(tmp_path, table, "custom-left"))
    right = scan(_parts(tmp_path, pa.table({"k": keys}), "custom-right"))
    order = F.col("value").desc_nulls_first() if descending else F.col("value").asc_nulls_last()
    plan = left.join(right, "k").order_by(order, "k").limit(29)
    opts: dict[str, Any] = dict(reducers=3, batch_size=5, max_state_rows=8)
    result = plan.run(tmp_path / "custom", **opts)

    def key(i: int) -> tuple[bool, int, int]:
        v = values[i]
        if descending:
            return v is not None, -(v or 0), i
        return v is None, v or 0, i

    assert [r["k"] for r in _rows(result)] == sorted(keys, key=key)[:29]
    assert result == plan.run(result.checkpoint, **opts)


def test_distributed_offset_failure_after_output_retries_then_resumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail between native completion and publication, then run out of retries on the second shard."""
    table = pa.table({"id": list(range(31)), "team": [i % 4 for i in range(31)]})
    grouped = scan(_parts(tmp_path, table, "offset-input")).group_by("id").agg(F.max("team").alias("team"))
    spec = Window.partitionBy("team").orderBy("id")
    plan = grouped.window("next_id", F.lead("id", 1, -1).over(spec)).order_by("id")
    checkpoint = tmp_path / "offset-fault"
    options: dict[str, Any] = dict(
        reducers=3, batch_size=2, max_workers=1, max_attempts=2, max_state_rows=4, max_memory_bytes=1 << 20, spill=True
    )
    original = shuffle._local_plan
    attempts: list[Path] = []

    def fail_after_write(*args: Any, **kwargs: Any) -> str:
        result = original(*args, **kwargs)
        if args[5].get("op") == "withColumn":
            output = Path(args[4])
            assert output.is_file()
            attempts.append(output)
            if len(attempts) in (1, 3, 4):
                raise jobs.JobError("worker_failed", "injected loss before publication", retryable=True)
        return result

    monkeypatch.setattr(shuffle, "_local_plan", fail_after_write)
    with pytest.raises(jobs.JobError, match="injected loss") as failed:
        plan.run(checkpoint, **options)
    assert failed.value.code == "worker_failed" and failed.value.retryable
    assert len(attempts) == len(set(attempts)) == 4
    assert not list(checkpoint.rglob(".attempt-*"))
    assert not (checkpoint / "complete.json").exists()
    first = attempts[1].parent.parent / "winner" / "result.arrows"
    assert first.is_file()
    previous = (first.stat().st_ino, first.read_bytes())
    monkeypatch.setattr(shuffle, "_local_plan", original)
    changed = grouped.window("next_id", F.lead("id", 2, -1).over(spec)).order_by("id")
    with pytest.raises(jobs.JobError) as mismatch:
        changed.run(checkpoint, **options)
    assert mismatch.value.code == "checkpoint_mismatch"
    result = plan.run(checkpoint, **options)
    assert isinstance(result, DistributedJobResult)
    assert previous == (first.stat().st_ino, first.read_bytes())
    assert list(_rows(result)) == [{"id": i, "team": i % 4, "next_id": i + 4 if i + 4 < 31 else -1} for i in range(31)]
    assert not list(checkpoint.rglob(".attempt-*"))
    assert result == plan.run(checkpoint, **options)
