"""Ordered aggregate contract across direct, spilled and authenticated shuffle paths."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet.jobs import JobError, Partition
from repark_dotnet.shuffle import run_grouped_aggregate

if TYPE_CHECKING:
    from tests.conftest import ServiceFactory


SCHEMA = pa.schema(
    [
        ("k", pa.string()),
        ("order", pa.int64()),
        ("value", pa.string()),
        ("amount", pa.decimal128(12, 2)),
        ("unused", pa.string()),
    ]
)
METRICS = [
    F.min_by("value", "order").alias("first"),
    F.max_by(F.col("value"), F.col("order")).alias("last"),
    F.min_by("amount", "order").alias("opening"),
    F.max_by("amount", "order").alias("closing"),
    F.count().alias("n"),
]
OUTPUT = pa.schema(
    [
        ("k", pa.string()),
        ("first", pa.string()),
        ("last", pa.string()),
        ("opening", pa.decimal128(12, 2)),
        ("closing", pa.decimal128(12, 2)),
        pa.field("n", pa.int64(), nullable=False),
    ]
)


def fixture_source(tmp_path: Path) -> tuple[list[Partition], pa.Table, dict]:
    # Order ties in each group cross source partitions and spill runs. The first
    # minimum has a null payload and the first maximum has a null decimal payload.
    keys = [None, "hot", "west", "north", "east", "unknown"]
    parts, tables = [], []
    for i in range(3):
        ordered_rows = [
            (key, order, value, amount, "unneeded" * 100)
            for key in keys
            for order, value, amount in (
                (None, "ignored", Decimal("99.99")),
                (None if key == "unknown" else 1, None if i == 0 else "wrong-first", Decimal("1.23") + i),
                (None if key == "unknown" else 9, f"last-{i}", None if i == 0 else Decimal("9.99")),
                (None if key == "unknown" else 5, "mid", Decimal("5.00")),
            )
        ]
        table = pa.Table.from_pylist([dict(zip(SCHEMA.names, row)) for row in ordered_rows], schema=SCHEMA)
        path = tmp_path / f"p{i}.parquet"
        pq.write_table(table, path, row_group_size=3)
        parts.append(Partition(f"p{i}", path, "parquet"))
        tables.append(table)
    expected = {
        key: {
            "k": key,
            "first": None,
            "last": None if key == "unknown" else "last-0",
            "opening": None if key == "unknown" else Decimal("1.23"),
            "closing": None,
            "n": 12,
        }
        for key in keys
    }
    return parts, pa.concat_tables(tables), expected


def verify(table: pa.Table, expected: dict) -> None:
    assert table.schema == OUTPUT
    assert table.num_rows == len(expected)
    assert {row["k"]: row for row in table.to_pylist()} == expected


def test_python_ordered_metrics_global_grouped_spill_and_parquet(tmp_path: Path) -> None:
    parts, table, expected = fixture_source(tmp_path)
    assert F.min_by("value", "order").alias("first")._wire() == {
        "fn": "min_by",
        "column": "value",
        "orderBy": "order",
        "name": "first",
    }
    with Session(batch_size=3) as session:
        frame = session.createDataFrame(table)
        verify(frame.groupBy("k").agg(METRICS).toArrow(), expected)
        global_result = frame.agg(F.min_by("amount", "order").alias("first"), F.max_by("value", "order").alias("last"))
        assert global_result.collect() == [{"first": Decimal("1.23"), "last": "last-0"}]
        empty = session.createDataFrame(table.slice(0, 0))
        assert empty.agg(F.max_by("value", "order")).collect() == [{"max_by(value, order)": None}]
        verify(empty.groupBy("k").agg(METRICS).toArrow(), {})
        expression = frame.agg(F.min_by(F.col("amount") + 1, -F.col("order")).alias("v"))
        assert expression.collect() == [{"v": None}]
        expression = frame.agg(F.max_by(F.col("amount") + 1, -F.col("order")).alias("v"))
        assert expression.collect() == [{"v": Decimal("2.23")}]
        scan = session.read.parquet(str(parts[0].path)).groupBy("k").agg(METRICS)
        verify(scan.toArrow(), {key: {**row, "n": 4} for key, row in expected.items()})
        assert scan.profile()["parquetColumnChunksRead"] == 4 * 8
    (tmp_path / "spill").mkdir()
    with Session(
        batch_size=3, max_state_rows=3, max_memory_bytes=128 << 10, spill_directory=tmp_path / "spill"
    ) as session:
        frame = session.createDataFrame(table)
        result = frame.groupBy("k").agg(METRICS)
        verify(result.toArrow(), expected)
        assert result.profile()["spillRuns"] > 1


def test_ordered_metric_temporal_order_and_value_and_nan() -> None:
    table = pa.table(
        {
            "t": pa.array([None, 4, 1, 1], type=pa.timestamp("ns", "UTC")),
            "v": pa.array([9, 8, 7, 6], type=pa.date32()),
            "f": [None, float("nan"), -1.0, float("nan")],
        }
    )
    with Session(batch_size=1) as session:
        result = (
            session.createDataFrame(table)
            .agg(
                F.min_by("v", "t").alias("date"),
                F.max_by("t", "f").alias("timestamp"),
            )
            .toArrow()
        )
        assert result.schema == pa.schema([("date", pa.date32()), ("timestamp", pa.timestamp("ns", "UTC"))])
        assert result["date"].cast(pa.int32()).to_pylist() == [7]
        assert result["timestamp"].cast(pa.int64()).to_pylist() == [4]


@pytest.mark.parametrize("backend", ["local", "remote"])
def test_ordered_metrics_checkpointed_shuffle(tmp_path: Path, request: pytest.FixtureRequest, backend: str) -> None:
    parts, _, expected = fixture_source(tmp_path)
    root = tmp_path / "grouped"
    pool, servers = request.getfixturevalue("remote_workers") if backend == "remote" else (None, [])
    opts = {
        "keys": ["k"],
        "metrics": METRICS,
        "reducers": 2,
        "batch_size": 3,
        "max_state_rows": 3,
        "max_memory_bytes": 128 << 10,
        "backend": pool,
    }
    result = run_grouped_aggregate(parts, root, **opts)
    verify(pa.Table.from_batches(result.iter_batches(), schema=OUTPUT), expected)
    assert sum(r.input_rows for r in result.reducers) == 72
    assert len({r.worker for r in result.reducers}) == 2
    for exchange, reducer in zip(result.exchanges, result.reducers):
        with pa.ipc.open_stream(exchange.path) as reader:
            assert reader.schema.names == ["k", "value", "order", "amount"]
        with pa.ipc.open_stream(reducer.path) as reader:
            assert reader.schema == OUTPUT
    if pool is not None:
        assert [r.worker for r in result.reducers] == [r["worker"] for r in pool.ready()]
        assert all(not list(server.scratch.iterdir()) for server in servers)
    spec = json.loads((root / "grouped.json").read_text())
    assert spec["metrics"] == [metric._wire() for metric in METRICS]
    resumed = run_grouped_aggregate(parts, root, **{**opts, "metrics": spec["metrics"]})
    assert resumed.fingerprint == result.fingerprint
    assert [r.attempt for r in resumed.reducers] == [r.attempt for r in result.reducers]
    changed = [F.min_by("value", "amount").alias("first"), *METRICS[1:]]
    with pytest.raises(JobError, match="differs"):
        run_grouped_aggregate(parts, root, **{**opts, "metrics": changed})


def test_ordered_metrics_empty_shuffle_buckets(tmp_path: Path) -> None:
    path = tmp_path / "empty.arrows"
    with pa.ipc.new_stream(str(path), SCHEMA):
        pass
    job = run_grouped_aggregate([Partition("empty", path, "ipc")], tmp_path / "empty", keys="k", metrics=METRICS)
    for result in job.reducers:
        with pa.ipc.open_stream(result.path) as reader:
            verify(reader.read_all(), {})


@pytest.mark.parametrize(
    "metric",
    [
        {"fn": "min_by", "column": "v", "name": "x"},
        {"fn": "max_by", "orderBy": "o", "name": "x"},
        {"fn": "min_by", "column": "v", "orderBy": {"col": "o"}, "name": "x"},
        {"fn": "max_by", "column": "v", "orderBy": "", "name": "x"},
        {"fn": "max_by", "column": "v", "orderBy": "o", "expr": {"col": "v"}, "name": "x"},
        {"fn": "min_by", "column": "v", "orderExpr": {"col": "o"}, "name": "x"},
        {"fn": "sum", "column": "v", "orderBy": "o", "name": "x"},
    ],
)
def test_invalid_ordered_metric_rejected_by_both_validators(metric: F._Metric, tmp_path: Path) -> None:
    from repark_dotnet import remote

    with pytest.raises(ValueError):
        run_grouped_aggregate([], tmp_path / "bad", keys=["k"], metrics=[metric])
    with pytest.raises(JobError) as error:
        remote._plan(["k"], [metric])
    assert error.value.code == "invalid_request"
    assert not (tmp_path / "bad").exists()


def test_authenticated_worker_accepts_only_named_ordered_metric(
    reducer_services: ServiceFactory, tmp_path: Path
) -> None:
    pool, servers = reducer_services()
    table = pa.table({"k": ["x"], "value": ["v"], "order": [1]})
    path = tmp_path / "reducer-input.arrows"
    with pa.ipc.new_stream(str(path), table.schema) as writer:
        writer.write_table(table)
    content = path.read_bytes()
    info = {"bytes": len(content), "rows": 1, "sha256": hashlib.sha256(content).hexdigest()}
    named = {"fn": "max_by", "column": "value", "orderBy": "order", "name": "x"}
    request = {"version": 1, "action": "reduce", "groups": ["k"], "options": {}, "input": info, "build": pool.identity}
    for metric in [
        {**named, "orderBy": ""},
        {**named, "orderExpr": {"col": "order"}},
        {**named, "fn": "sum"},
        {**named, "orderBy": {"col": "order"}},
    ]:
        with pool._connection(pool.endpoints[0], 3, lambda: None) as wire:
            wire.send_header({**request, "measures": [metric]})
            response = wire.header()
            assert response["status"] == "error" and response["code"] == "invalid_request"
    assert not list(servers[0].scratch.iterdir())
