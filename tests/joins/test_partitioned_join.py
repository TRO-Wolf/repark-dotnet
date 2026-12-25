from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Iterable
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session, shuffle
from repark_dotnet.jobs import JobError, Partition
from repark_dotnet.shuffle import run_partitioned_join

if TYPE_CHECKING:
    from repark_dotnet.shuffle import JoinedJobResult


KEYS = ["team", "price"]
LEFT = pa.schema([("team", pa.string()), ("price", pa.decimal128(8, 2)), pa.field("event", pa.int64(), False)])
RIGHT = pa.schema([pa.field("offer", pa.string(), False), ("price", pa.decimal128(8, 2)), ("team", pa.string())])


def write(root: Path, name: str, table: pa.Table, fmt: str = "ipc", part_id: str | None = None) -> Partition:
    path = root / name
    if fmt == "ipc":
        with pa.ipc.new_stream(str(path), table.schema) as stream:
            stream.write_table(table, max_chunksize=6)
    else:
        pq.write_table(table, path, row_group_size=6)
    return Partition(part_id or name, path, fmt)


def inputs(root: Path) -> tuple[list[Partition], list[Partition], pa.Table, pa.Table]:
    left_rows = []
    right_rows = []
    for i in range(30):
        # Identical duplicate payloads on each side exercise full Cartesian multiplicity.
        left_rows.append({"team": "hot", "price": Decimal("10.50"), "event": i % 3})
    for i in range(13):
        right_rows.append({"team": "hot", "price": Decimal("10.50"), "offer": str(i % 2)})
    for team, price in [
        (None, Decimal("10.50")),
        ("null-price", None),
        (None, None),
        ("both", Decimal("-1.01")),
        ("single", Decimal("0.00")),
    ]:
        left_rows.append({"team": team, "price": price, "event": 82})
        right_rows.append({"team": team, "price": price, "offer": "same"})
    left_rows.append({"team": "unmatched-left", "price": Decimal("9"), "event": 101})
    right_rows.append({"team": "unmatched-right", "price": Decimal("9"), "offer": "other"})
    left = pa.Table.from_pylist(left_rows, schema=LEFT)
    right = pa.Table.from_pylist(right_rows, schema=RIGHT)
    # Side-local ids may coincide. Different partitions can have different encodings.
    lp = [write(root, "l0", left.slice(0, 15), "parquet", "one"), write(root, "l1", left.slice(15), "ipc", "two")]
    rp = [write(root, "r0", right.slice(0, 7), "ipc", "one"), write(root, "r1", right.slice(7), "parquet", "two")]
    return lp, rp, left, right


def bag(rows: Iterable[dict[str, Any]]) -> Counter[tuple[Any, ...]]:
    return Counter(tuple(r.values()) for r in rows)


def compare(result: JoinedJobResult, expected: pa.Table) -> None:
    assert bag(row for batch in result.iter_batches() for row in batch.to_pylist()) == bag(expected.to_pylist())
    seen: set[tuple[Any, ...]] = set()
    for r in result.reducers:
        with pa.ipc.open_stream(r.path) as reader:
            assert reader.schema == expected.schema
            current = {(k["team"], k["price"]) for b in reader for k in b.to_pylist()}
            assert current.isdisjoint(seen)
            seen.update(current)
        left, right = result.left_exchanges[r.bucket], result.right_exchanges[r.bucket]
        assert (r.left_rows, r.left_bytes, r.left_sha256) == (left.rows, left.bytes, left.sha256)
        assert (r.right_rows, r.right_bytes, r.right_sha256) == (right.rows, right.bytes, right.sha256)
        receipt = json.loads((r.path.parent / "commit.json").read_bytes())
        assert receipt["worker"] == r.worker and receipt["attempt"] == r.attempt
        assert receipt["sha256"] == r.sha256 and receipt["rows"] == r.rows
    assert sum(r.rows for r in result.reducers) == expected.num_rows


@pytest.mark.parametrize("how", ["inner", "left"])
@pytest.mark.parametrize("remote", [False, True], ids=["native-processes", "mtls-workers"])
def test_duplicate_null_and_outer_semantics(
    tmp_path: Path, how: str, remote: bool, request: pytest.FixtureRequest
) -> None:
    pool = request.getfixturevalue("remote_workers")[0] if remote else None
    lp, rp, left, right = inputs(tmp_path)
    with Session() as session:
        expected = session.createDataFrame(left).join(session.createDataFrame(right), KEYS, how).toArrow()
    result = run_partitioned_join(
        lp,
        rp,
        tmp_path / "job",
        keys=KEYS,
        how=how,
        backend=pool,
        reducers=2,
        max_workers=2,
        max_state_rows=4,
        max_memory_bytes=256 << 10,
        batch_size=12,
    )
    assert expected.num_rows == (396 if how == "left" else 392)
    assert len(set(r.worker for r in result.reducers)) == 2
    if remote:
        assert pool is not None
        assert [r.worker for r in result.reducers] == [e["worker"] for e in pool.ready()]
    assert sum(r.left_rows for r in result.reducers) == left.num_rows
    assert sum(r.right_rows for r in result.reducers) == right.num_rows
    compare(result, expected)


@pytest.mark.parametrize("left_size,right_size,how", [(0, 0, "left"), (0, 3, "left"), (4, 0, "left"), (4, 0, "inner")])
def test_empty_sides_keep_schema(tmp_path: Path, left_size: int, right_size: int, how: str) -> None:
    _, _, left, right = inputs(tmp_path)
    left, right = left.slice(0, left_size), right.slice(0, right_size)
    result = run_partitioned_join(
        [write(tmp_path, "empty-l", left)], [write(tmp_path, "empty-r", right)], tmp_path / "empty", keys=KEYS, how=how
    )
    with Session() as session:
        expected = session.createDataFrame(left).join(session.createDataFrame(right), KEYS, how).toArrow()
    compare(result, expected)


def test_join_recovery_and_checkpoint_drift(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lp, rp, _, _ = inputs(tmp_path)
    root = tmp_path / "job"
    original = shuffle._local_join
    calls = []

    def disconnect(command: list[str], lease: int, bucket: int, *args: Any) -> str:
        calls.append(bucket)
        if bucket == 1:
            deadline = time.monotonic() + 15
            while not (root / "reducers/part-00000000/winner/commit.json").is_file():
                assert time.monotonic() < deadline
                time.sleep(0.02)
            raise JobError("remote_unavailable", "interrupted join", retryable=True)
        return original(command, lease, bucket, *args)

    monkeypatch.setattr(shuffle, "_local_join", disconnect)
    with pytest.raises(JobError) as e:
        run_partitioned_join(lp, rp, root, keys=KEYS, max_attempts=1)
    assert e.value.code == "remote_unavailable" and sorted(calls) == [0, 1]
    commits = {f: f.read_bytes() for f in root.rglob("winner/commit.json")}
    assert len(commits) == 9 and not (root / "complete.json").exists()
    changes: list[dict[str, Any]] = [dict(keys=KEYS[::-1]), dict(keys=KEYS, how="left"), dict(keys=KEYS, reducers=3)]
    for changed in changes:
        with pytest.raises(JobError) as error:
            run_partitioned_join(lp, rp, root, **changed)
        assert error.value.code == "checkpoint_mismatch"
    with pytest.raises(JobError) as error:
        run_partitioned_join(rp, lp, root, keys=KEYS)
    assert error.value.code == "checkpoint_mismatch"
    calls.clear()

    def recover(command: list[str], lease: int, bucket: int, *args: Any) -> str:
        calls.append(bucket)
        return original(command, lease, bucket, *args)

    monkeypatch.setattr(shuffle, "_local_join", recover)
    result = run_partitioned_join(lp, rp, root, keys=KEYS)
    assert calls == [1] and sum(r.rows for r in result.reducers) == 392
    assert all(path.read_bytes() == data for path, data in commits.items())
    run_partitioned_join(lp, rp, root, keys=KEYS)
    assert calls == [1]
    receipt_path = result.reducers[0].path.parent / "commit.json"
    receipt = json.loads(receipt_path.read_bytes())
    receipt["rightRows"] += 1
    receipt_path.write_text(json.dumps(receipt))
    with pytest.raises(JobError) as error:
        run_partitioned_join(lp, rp, root, keys=KEYS)
    assert error.value.code == "checkpoint_corrupt" and calls == [1]


@pytest.mark.parametrize("mismatch", ["within-side", "key-type", "key-missing", "duplicate-output"])
def test_join_schema_compatibility(tmp_path: Path, mismatch: bool) -> None:
    left = pa.table({"k": pa.array([2], pa.int32()), "l": ["x"]})
    right = pa.table({"k": pa.array([2], pa.int32()), "r": ["y"]})
    lparts = [write(tmp_path, "l", left)]
    if mismatch == "within-side":
        lparts.append(write(tmp_path, "l-drift", left.rename_columns(["k", "l1"])))
    elif mismatch == "key-type":
        right = right.cast(pa.schema([("k", pa.int64()), ("r", pa.string())]))
    elif mismatch == "key-missing":
        right = right.rename_columns(["other", "r"])
    else:
        right = right.rename_columns(["k", "l"])
    with pytest.raises(JobError) as error:
        run_partitioned_join(lparts, [write(tmp_path, "r", right)], tmp_path / "invalid", keys="k")
    assert error.value.code in ("invalid_query", "schema_mismatch")
    assert not (tmp_path / "invalid/complete.json").exists()
    assert not list((tmp_path / "invalid/reducers").glob("part-*/winner"))


def test_duplicate_explosion_obeys_streamed_result_quota(tmp_path: Path) -> None:
    lp = [write(tmp_path, "l", pa.table({"k": [1] * 64, "l": ["x" * 16] * 64}))]
    rp = [write(tmp_path, "r", pa.table({"k": [1] * 64, "r": ["y" * 16] * 64}))]
    root = tmp_path / "quota"
    with pytest.raises(JobError) as e:
        run_partitioned_join(lp, rp, root, keys="k", max_output_bytes=24 << 10, batch_size=32)
    assert e.value.code == "resource_limit"
    assert len(list(root.glob("*/exchanges/part-*/winner"))) == 4
    assert not (root / "complete.json").exists()
    assert not list(root.rglob(".attempt-*"))


def test_partitioned_join_matches_pinned_spark(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    lp, rp, left, right = inputs(tmp_path)
    lpq, rpq = tmp_path / "oracle-l.parquet", tmp_path / "oracle-r.parquet"
    pq.write_table(left, lpq)
    pq.write_table(right, rpq)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("repark-partitioned-join")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )
    try:
        for how in ("inner", "left"):
            result = run_partitioned_join(lp, rp, tmp_path / how, keys=KEYS, how=how, max_state_rows=4)
            expected = spark.read.parquet(str(lpq)).join(spark.read.parquet(str(rpq)), KEYS, how)
            actual = bag(row for batch in result.iter_batches() for row in batch.to_pylist())
            assert actual == Counter(tuple(row) for row in expected.select("team", "price", "event", "offer").collect())
    finally:
        spark.stop()
