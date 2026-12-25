"""Execution controls and end-to-end checks for sharded integer grouping."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import DataFrame, Session
from repark_dotnet import functions as F


def reductions(frame: DataFrame) -> DataFrame:
    return frame.groupBy("key").agg(
        F.count().alias("n"),
        F.count("amount").alias("present"),
        F.sum("amount").alias("total"),
        F.avg("amount").alias("mean"),
    )


@pytest.mark.parametrize("workers", [0, 9, -1, True, 1.5, "2"])
def test_parallelism_validation(workers: object) -> None:
    with pytest.raises(ValueError, match="execution_parallelism"):
        Session(execution_parallelism=workers)  # type: ignore[arg-type]


def test_predicate_option_requires_boolean() -> None:
    with pytest.raises(ValueError, match="batch_predicates"):
        Session(batch_predicates=1)  # type: ignore[arg-type]


@pytest.mark.parametrize("bits,workers", [(32, 2), (64, 3), (64, 8)])
def test_widened_decimal_and_nullable_keys(tmp_path: Path, bits: int, workers: int) -> None:
    keys = [None, -(2 ** (bits - 1)), 0, 2 ** (bits - 1) - 1, -9, 17, 4, 305]
    # The first half of each group crosses Int128. The exact final sum fits.
    amounts = [None if k is None else Decimal(sign + "9" * 38) for sign in ("", "-") for _ in range(1400) for k in keys]
    data = pa.table(
        {
            "key": pa.array(keys * 2800, pa.int32() if bits == 32 else pa.int64()),
            "amount": pa.array(amounts, pa.decimal128(38, 0)),
        }
    )
    with Session(spill_directory=tmp_path, execution_parallelism=workers) as session:
        query = reductions(session.createDataFrame(data))
        stats = query.profile()
        assert stats["parallelAggregateRows"] == len(data)
        assert 2 <= stats["maxAggregateWorkers"] <= workers
        assert stats["aggregateResidentGroups"] == len(keys)
        assert stats["aggregateOverflowRows"] == stats["spillBytesWritten"] == 0
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        result = query.toArrow()
        assert result.schema.field("key").type == data.schema.field("key").type
        rows = {r["key"]: r for r in result.to_pylist()}
        assert set(rows) == set(keys)
        for k, row in rows.items():
            assert row["n"] == 2800 and row["present"] == (0 if k is None else 2800)
            assert row["total"] == row["mean"] == (None if k is None else Decimal(0))
    assert not list(tmp_path.iterdir())


def test_frozen_shards_and_spill_match_serial_reduction(tmp_path: Path) -> None:
    size = 37021
    data = pa.table(
        {
            "key": [None if i % 19 == 0 else i * 733 % 6007 - 3000 for i in range(size)],
            "amount": pa.array([None if i % 11 == 0 else Decimal(i - 17) for i in range(size)], pa.decimal128(17, 2)),
        }
    )
    with Session() as serial:
        expected = reductions(serial.createDataFrame(data)).orderBy("key").toArrow()
    with Session(batch_size=20000, max_state_rows=4096, execution_parallelism=4, spill_directory=tmp_path) as s:
        query = reductions(s.createDataFrame(data))
        assert query.orderBy("key").toArrow().equals(expected)
        stats = query.profile()
        assert stats["aggregateResidentGroups"] == 512 and stats["spillRuns"] > 1
        assert stats["aggregateResidentRows"] + stats["aggregateOverflowRows"] == size
        assert stats["parallelAggregateRows"] == size and stats["maxAggregateWorkers"] == 4
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("workers,limit", [(1, 10000), (4, 64)])
def test_default_and_small_budgets_keep_serial_grouping(tmp_path: Path, workers: int, limit: int) -> None:
    with Session(spill_directory=tmp_path, max_state_rows=limit, execution_parallelism=workers) as s:
        query = s.createDataFrame({"key": [1, 2] * 4096}).groupBy("key").agg(F.count().alias("n"))
        assert query.profile()["parallelAggregateRows"] == 0
        assert sorted(r["n"] for r in query.collect()) == [4096, 4096]


@pytest.mark.parametrize("enabled", [False, True])
def test_predicate_control_reaches_worker(enabled: bool) -> None:
    with Session(batch_predicates=enabled) as session:
        frame = session.createDataFrame({"code": ["é", None, "b", "a", ""] * 301})
        query = frame.filter((F.col("code") == "é") | (F.col("code") == "b"))
        assert query.profile()["batchPredicateRows"] == (1505 if enabled else 0)
        assert query.toArrow()["code"].to_pylist() == ["é", "b"] * 301


def test_repeated_runs_keep_partial_aggregation_before_spilling(tmp_path: Path) -> None:
    # A single early miss from a full shard can hide the runs from the reducer.
    data = pa.table(
        {
            "key": [i // 4 for i in range(32768)],
            "amount": pa.array([Decimal(3)] * 32768, pa.decimal128(15, 2)),
        }
    )
    with Session(spill_directory=tmp_path, execution_parallelism=4, max_state_rows=4096) as s:
        query = s.createDataFrame(data).groupBy("key").agg(F.sum("amount").alias("total"))
        p = query.profile()
        assert p["parallelAggregateRows"] == 0 and p["arrowScans"] == 1
        assert p["partialAggregationInputRows"] == 4 * p["partialAggregationOutputRows"] > 0
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
        assert query.orderBy("key").toArrow().to_pydict() == {
            "key": list(range(8192)),
            "total": [Decimal("12.00")] * 8192,
        }
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("tail", [511, 512])
def test_short_windows_share_shards_and_preserve_overflow(tmp_path: Path, tail: int) -> None:
    # Start with full windows, then mix resident keys, nulls and new keys
    # around the parallel cutoff. The small state budget forces ordered spill.
    keys = [None if i % 19 == 0 else i for i in range(3 * 4096)]
    keys += [i + 20000 if i % 3 == 0 else keys[i] for i in range(tail)]
    table = pa.table(
        {
            "key": pa.array(keys, pa.int32()),
            "amount": pa.array([Decimal(i - 900) for i in range(len(keys))], pa.decimal128(17, 2)),
        }
    )
    with Session() as serial:
        expected = reductions(serial.createDataFrame(table)).orderBy("key").toArrow()
    with Session(
        batch_size=4096,
        execution_parallelism=4,
        max_state_rows=4096,
        max_memory_bytes=16 << 20,
        spill_directory=tmp_path,
    ) as session:
        query = reductions(session.createDataFrame(table))
        assert query.orderBy("key").toArrow().equals(expected)
        stats = query.profile()
        assert stats["parallelAggregateRows"] == (3 * 4096 if tail == 511 else len(keys))
        assert stats["aggregateResidentRows"] + stats["aggregateOverflowRows"] == len(keys)
        assert stats["aggregateOverflowRows"] > 0 and stats["spillRuns"] > 0
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_short_windows_around_parallel_batch_keep_wide_decimal_state(tmp_path: Path) -> None:
    keys = [None, -(2**63), 0, 2**63 - 1] * 256
    amounts = [None if k is None else Decimal(sign + "9" * 38) for sign in ("", "-") for k in keys[:512]]
    table = pa.table({"key": pa.array(keys, pa.int64()), "amount": pa.array(amounts, pa.decimal128(38, 0))})
    batches = [table.slice(start, size).to_batches()[0] for start, size in [(0, 256), (256, 512), (768, 256)]]
    with Session(spill_directory=tmp_path, execution_parallelism=4) as session:
        stream = pa.RecordBatchReader.from_batches(table.schema, batches)
        query = reductions(session.createDataFrame(stream))
        result = query.collect()
        assert len(result) == 4 and {row["key"] for row in result} == set(keys)
        for row in result:
            assert row["n"] == 256 and row["present"] == (0 if row["key"] is None else 256)
            assert row["total"] == row["mean"] == (None if row["key"] is None else Decimal(0))
        profile = query.profile()
        assert profile["arrowBatchesRead"] == 3 and profile["parallelAggregateRows"] == 512
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
