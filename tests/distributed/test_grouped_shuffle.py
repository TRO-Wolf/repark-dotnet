from __future__ import annotations

import json
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session, shuffle
from repark_dotnet import functions as F
from repark_dotnet.jobs import JobError, Partition
from repark_dotnet.shuffle import run_grouped_aggregate

if TYPE_CHECKING:
    from repark_dotnet.remote import _TransferTiming
    from repark_dotnet.shuffle import GroupedJobResult

    from tests.conftest import RemoteWorkers


SCHEMA = pa.schema(
    [
        ("region", pa.string()),
        ("kind", pa.int64()),
        ("price", pa.decimal128(12, 2)),
        ("label", pa.string()),
        ("unused", pa.string()),
    ]
)
MEASURES = [
    F.sum("price").alias("revenue"),
    F.count().alias("events"),
    F.count("price").alias("known"),
    F.avg("price").alias("average"),
    F.min("label").alias("first_label"),
    F.max("price").alias("maximum"),
]
KEYS = ["region", "kind"]


def sample(tmp_path: Path) -> tuple[list[Partition], pa.Table]:
    parts, tables = [], []
    for i in range(4):
        rows = []
        for j in range(40 + 13 * i):
            hot = j % 7 != 0
            rows.append(
                {
                    "region": "east" if hot else (None if j % 3 else "west"),
                    "kind": 1 if hot else j % 11 if j % 5 else None,
                    "price": None if j % 5 == 0 else Decimal((j % 11 - i) * 23).scaleb(-2),
                    "label": None if j % 13 == 0 else f"order-{j % 3}",
                    "unused": "x" * 128,
                }
            )
        rows.extend(rows[:5])
        table = pa.Table.from_pylist(rows, schema=SCHEMA)
        path = tmp_path / f"input-{i}"
        fmt = "ipc" if i % 2 else "parquet"
        if fmt == "ipc":
            with pa.ipc.new_stream(str(path), SCHEMA) as writer:
                writer.write_table(table, max_chunksize=7)
        else:
            pq.write_table(table, path, row_group_size=7)
        parts.append(Partition(str(i), path, fmt))
        tables.append(table)
    return parts, pa.concat_tables(tables)


def compare(result: GroupedJobResult, expected: pa.Table) -> None:
    bucket_keys: set[tuple[Any, ...]] = set()
    output = []
    for bucket in result.reducers:
        with pa.ipc.open_stream(bucket.path) as reader:
            table = reader.read_all()
        assert table.schema == expected.schema
        assert table.num_rows == bucket.rows
        rows = table.to_pylist()
        keys = {(row["region"], row["kind"]) for row in rows}
        assert len(keys) == len(rows) and keys.isdisjoint(bucket_keys)
        bucket_keys.update(keys)
        output.extend(rows)
    assert Counter(tuple(row.values()) for row in output) == Counter(
        tuple(row.values()) for row in expected.to_pylist()
    )


def test_native_grouped_shuffle_exact_types_and_raw_bucket_ownership(tmp_path: Path) -> None:
    parts, table = sample(tmp_path)
    with Session() as local:
        expected = local.createDataFrame(table).groupBy(*KEYS).agg(*MEASURES).toArrow()
    root = tmp_path / "group"
    result = run_grouped_aggregate(
        parts, root, keys=KEYS, metrics=MEASURES, reducers=2, batch_size=5, max_state_rows=3, max_memory_bytes=128 << 10
    )
    compare(result, expected)
    assert {r.bucket for r in result.reducers} == {0, 1}
    assert len({r.worker for r in result.reducers}) == 2
    assert all(r.input_bytes and r.input_rows for r in result.reducers)
    assert sum(r.input_rows for r in result.reducers) == table.num_rows
    assert any(r.input_rows > table.num_rows // 2 for r in result.reducers)
    for r in result.reducers:
        with pa.ipc.open_stream(result.exchanges[r.bucket].path) as reader:
            assert reader.schema.names == ["region", "kind", "price", "label"]
        receipt = json.loads((r.path.parent / "commit.json").read_bytes())
        assert receipt["worker"] == r.worker and receipt["inputSha256"] == result.exchanges[r.bucket].sha256
    with pytest.raises(JobError, match="differs"):
        run_grouped_aggregate(parts, root, keys=KEYS, metrics=MEASURES, reducers=3)


def test_reducer_failure_keeps_other_winner_and_resumes_only_failed_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parts, _ = sample(tmp_path)
    root = tmp_path / "recover"
    original = shuffle._local_reduce
    calls = []

    def fail(command: list[str], lease: int, bucket: int, *args: Any) -> str:
        calls.append(bucket)
        if bucket == 1:
            # The other native reducer commits before this simulated transport failure.
            import time

            until = time.monotonic() + 5
            while not (root / "reducers/part-00000000/winner/commit.json").exists():
                assert time.monotonic() < until
                time.sleep(0.01)
            raise JobError("remote_unavailable", "injected disconnect", retryable=True)
        return original(command, lease, bucket, *args)

    def launch() -> GroupedJobResult:
        return run_grouped_aggregate(parts, root, keys=KEYS, metrics=MEASURES, max_attempts=1)

    monkeypatch.setattr(shuffle, "_local_reduce", fail)
    with pytest.raises(JobError) as failure:
        launch()
    assert failure.value.code == "remote_unavailable" and set(calls) == {0, 1}
    prior = {p: p.read_bytes() for p in root.glob("*/part-*/winner/commit.json")}
    assert len(prior) == len(parts) + 2 + 1 and not (root / "complete.json").exists()
    calls.clear()

    def count(command: list[str], lease: int, bucket: int, *args: Any) -> str:
        calls.append(bucket)
        return original(command, lease, bucket, *args)

    monkeypatch.setattr(shuffle, "_local_reduce", count)
    launch()
    assert calls == [1] and all(p.read_bytes() == data for p, data in prior.items())
    assert (root / "complete.json").exists()
    corrupt = root / "maps/part-00000000/winner/buckets/bucket-00000.arrows"
    with corrupt.open("ab") as f:
        f.write(b"invalid")
    with pytest.raises(JobError) as error:
        launch()
    assert error.value.code == "checkpoint_corrupt" and calls == [1]


def test_empty_grouped_partitions_preserve_native_schema_and_use_separate_reducers(tmp_path: Path) -> None:
    table = pa.Table.from_batches([], schema=SCHEMA)
    p = tmp_path / "empty.arrows"
    with pa.ipc.new_stream(str(p), table.schema):
        pass
    with Session() as local:
        expected = local.createDataFrame(table).groupBy(*KEYS).agg(*MEASURES).toArrow()
    job = run_grouped_aggregate([Partition("empty", p, "ipc")], tmp_path / "empty-job", keys=KEYS, metrics=MEASURES)
    compare(job, expected)
    assert [(r.input_rows, r.rows) for r in job.reducers] == [(0, 0), (0, 0)]
    assert len({r.worker for r in job.reducers}) == 2


def test_grouped_shuffle_over_two_authenticated_workers(tmp_path: Path, remote_workers: RemoteWorkers) -> None:
    pool, servers = remote_workers
    parts, table = sample(tmp_path)
    with Session() as local:
        expected = local.createDataFrame(table).groupBy(*KEYS).agg(*MEASURES).toArrow()
    workers = [record["worker"] for record in pool.ready()]
    root = tmp_path / "remote-job"
    timings: dict[str, float] = {}
    transfers: list[_TransferTiming] = []
    pool.transfer_observer = transfers.append
    options: dict[str, Any] = dict(keys=KEYS, metrics=MEASURES, reducers=2, max_workers=2, backend=pool)
    result = run_grouped_aggregate(parts, root, phase_timings=timings, **options)
    compare(result, expected)
    assert [r.worker for r in result.reducers] == workers
    assert len(set(workers)) == 2 and len({r.sha256 for r in result.exchanges}) == 2
    assert all(not list(server.scratch.iterdir()) for server in servers)
    assert set(timings) == {
        "inspect_sources_and_prepare_checkpoint_seconds",
        "repartition_and_map_checkpoints_seconds",
        "write_exchange_checkpoints_seconds",
        "reduce_and_publish_checkpoints_seconds",
        "verify_sources_and_publish_completion_seconds",
    }
    assert all(elapsed > 0 for elapsed in timings.values())
    assert len(transfers) == 2
    for trace in transfers:
        reducer = result.reducers[trace["bucket"]]
        assert trace["worker"] == reducer.worker and trace["attempt_index"] == 0
        assert trace["uploaded_arrow_bytes"] == reducer.input_bytes
        assert trace["downloaded_arrow_bytes"] == reducer.bytes
        assert all(
            isinstance(value, (int, float)) and value > 0 for key, value in trace.items() if key.endswith("_seconds")
        )
    assert run_grouped_aggregate(parts, root, **options).fingerprint == result.fingerprint
    assert len(transfers) == 2


def test_decimal_skewed_shuffle_matches_pinned_spark(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    parts, table = sample(tmp_path)
    job = run_grouped_aggregate(parts, tmp_path / "spark-oracle", keys=KEYS, metrics=MEASURES, reducers=2)
    parquet = tmp_path / "oracle.parquet"
    pq.write_table(table, parquet)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("repark-shuffle-oracle")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        session.read.parquet(str(parquet)).createOrReplaceTempView("trades")
        expected = session.sql(
            "SELECT region, kind, SUM(price) AS revenue, COUNT(*) AS events, COUNT(price) AS known, "
            "AVG(price) AS average, MIN(label) AS first_label, MAX(price) AS maximum "
            "FROM trades GROUP BY region, kind"
        )
        actual = [tuple(row.values()) for batch in job.iter_batches() for row in batch.to_pylist()]
        assert Counter(actual) == Counter(tuple(row) for row in expected.collect())
        t = expected.schema
        assert t["revenue"].dataType.simpleString() == "decimal(22,2)"
        assert t["average"].dataType.simpleString() == "decimal(16,6)"
    finally:
        session.stop()


def test_raw_exchange_keeps_global_floating_order_and_integer_overflow(tmp_path: Path) -> None:
    def write(name: str, values: list[object], dtype: pa.DataType) -> Partition:
        p = tmp_path / name
        t = pa.table({"k": [1] * len(values), "v": pa.array(values, dtype)})
        with pa.ipc.new_stream(str(p), t.schema) as writer:
            writer.write_table(t)
        return Partition(name, p, "ipc")

    measures = [F.sum("v").alias("total")]
    parts = [write("f1", [1e16], pa.float64()), write("f2", [-1e16, 1], pa.float64())]
    result = run_grouped_aggregate(parts, tmp_path / "rounding", keys="k", metrics=measures, max_state_rows=1)
    assert [row for batch in result.iter_batches() for row in batch.to_pylist()] == [{"k": 1, "total": 1.0}]
    parts = [write("i1", [2**63 - 1], pa.int64()), write("i2", [1, -1], pa.int64())]
    with pytest.raises(JobError) as error:
        run_grouped_aggregate(parts, tmp_path / "overflow", keys="k", metrics=measures, max_state_rows=1)
    assert error.value.code == "numeric_overflow" and not (tmp_path / "overflow/complete.json").exists()


def test_remote_retry_moves_only_the_failed_bucket(
    tmp_path: Path, remote_workers: RemoteWorkers, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool, _ = remote_workers
    parts, table = sample(tmp_path)
    actual = pool.reduce
    endpoints = [record["worker"] for record in pool.ready()]
    calls = []

    def transient(bucket: int, *args: Any, attempt: int = 0, **kwargs: Any) -> str:
        calls.append((bucket, attempt))
        if bucket == 1 and attempt == 0:
            raise JobError("remote_unavailable", "injected lost connection", retryable=True)
        return actual(bucket, *args, attempt=attempt, **kwargs)

    monkeypatch.setattr(pool, "reduce", transient)
    job = run_grouped_aggregate(parts, tmp_path / "failover", keys=KEYS, metrics=MEASURES, backend=pool, max_attempts=2)
    assert sorted(calls) == [(0, 0), (1, 0), (1, 1)]
    assert [r.worker for r in job.reducers] == [endpoints[0], endpoints[0]]
    with Session() as session:
        compare(job, session.createDataFrame(table).groupBy(*KEYS).agg(*MEASURES).toArrow())


def test_partial_exchange_reduces_rows_and_binds_recovery(tmp_path: Path, remote_workers: RemoteWorkers) -> None:
    parts, table = sample(tmp_path)
    metrics = [
        F.count().alias("n"),
        F.count("price").alias("priced"),
        F.min("price").alias("low"),
        F.max("label").alias("label"),
    ]
    with Session() as local:
        expected = local.createDataFrame(table).groupBy(*KEYS).agg(*metrics).toArrow()
    root = tmp_path / "combine"
    pool, _ = remote_workers

    def run() -> GroupedJobResult:
        return run_grouped_aggregate(
            parts, root, keys=KEYS, metrics=metrics, backend=pool, max_state_rows=3, partial_aggregation=True
        )

    job = run()
    compare(job, expected)
    assert sum(r.input_rows for r in job.reducers) < table.num_rows // 2
    assert run().fingerprint == job.fingerprint
    with pytest.raises(JobError, match="differs"):
        run_grouped_aggregate(parts, root, keys=KEYS, metrics=metrics, max_state_rows=3)
    commit = root / "maps" / "part-00000000" / "winner" / "commit.json"
    receipt = json.loads(commit.read_bytes())
    assert 0 < receipt["outputRows"] < receipt["inputRows"]
    receipt["outputRows"] += 1
    commit.write_text(json.dumps(receipt))
    with pytest.raises(JobError, match="Invalid map winner"):
        run()
