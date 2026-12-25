"""Adversarial inputs for sampled admission in spill-enabled integer grouping."""

from collections import Counter
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("bits", [32, 64])
def test_repeated_integer_groups_retain_wide_decimal_totals(tmp_path: Path, workers: int, bits: int) -> None:
    # The first two coefficients overflow Int128 together. Each exact final sum fits.
    start = -(1 << (bits - 1)) if bits == 32 else (1 << 63) - 1536
    cycle = [None, *range(start, start + 1536)]
    values = [None if key is None else Decimal(sign + "9" * 38) for sign in ("", "", "-", "-") for key in cycle]
    table = pa.table(
        {
            "k": pa.array(cycle * 4, pa.int32() if bits == 32 else pa.int64()),
            "v": pa.array(values, pa.decimal128(38, 0)),
        }
    )
    with Session(
        spill_directory=tmp_path,
        batch_size=4096,
        execution_parallelism=workers,
        max_state_rows=4096,
        max_memory_bytes=16 << 20,
        max_spill_bytes=1,
    ) as session:
        session.createDataFrame(table).createOrReplaceTempView("facts")
        query = session.sql("SELECT k, SUM(v) AS total, AVG(v) AS mean, COUNT(v) AS n FROM facts GROUP BY k")
        result = query.toArrow()
        assert result.schema.field("k").type == table.schema.field("k").type
        assert len(result) == len(cycle)
        rows = {row["k"]: row for row in result.to_pylist()}
        assert set(rows) == set(cycle)
        for k, row in rows.items():
            assert row["n"] == (0 if k is None else 4)
            assert row["mean"] == row["total"] == (None if k is None else Decimal(0))
        profile = query.profile()
        assert profile["aggregateResidentGroups"] == len(cycle)
        assert profile["aggregateResidentRows"] == len(table)
        assert profile["parallelAggregateRows"] == (len(table) if workers > 1 else 0)
        assert profile["aggregateOverflowRows"] == profile["spillBytesWritten"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        assert profile["peakMemoryBytes"] <= 16 << 20
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("span", [1024, 3000])
def test_late_domain_shift_keeps_resident_and_spilled_counts_disjoint(tmp_path: Path, workers: int, span: int) -> None:
    keys: list[int | None] = [i % span for i in range(4096)]
    keys += [-(2**63), 2**63 - 1, None] + list(range(10000, 18000))
    keys += [0, 3, 14000, None, 2**63 - 1, 17999, -(2**63)] * 800
    table = pa.table({"k": pa.array(keys, pa.int64())})
    with Session(
        batch_size=4096,
        max_state_rows=4096,
        max_memory_bytes=16 << 20,
        execution_parallelism=workers,
        spill_directory=tmp_path,
        reuse_worker=True,
    ) as session:
        query = session.createDataFrame(table.to_reader(max_chunksize=4096)).groupBy("k").count()
        expected = Counter(keys)
        actual = query.collect()
        assert len(actual) == len(expected)
        assert {row["k"]: row["count"] for row in actual} == expected
        profile = query.profile()
        # The larger sample would consume more than three quarters of the row budget without the cap.
        if span == 3000:
            assert profile["aggregateResidentGroups"] == 3072
        else:
            assert span <= profile["aggregateResidentGroups"] < 3072
        assert profile["aggregateOverflowRows"] > 0 and profile["spillRuns"] > 0
        assert profile["aggregateResidentRows"] + profile["aggregateOverflowRows"] == len(keys)
        assert profile["arrowScans"] == 1 and profile["arrowRowsRead"] == len(keys)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        assert profile["peakMemoryBytes"] <= 16 << 20
        with query.iter_batches() as batches:
            assert next(batches).num_rows
        assert not list(tmp_path.iterdir())
    with Session(
        batch_size=4096,
        max_state_rows=4096,
        execution_parallelism=workers,
        spill_directory=tmp_path,
        max_spill_bytes=1,
        reuse_worker=True,
    ) as session:
        with pytest.raises(QueryError, match="maxSpillBytes"):
            session.createDataFrame(table).groupBy("k").count().collect()
        assert session.sql("SELECT 1 AS ok").collect() == [{"ok": 1}]
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("kind", ["unique", "extremes", "adjacent", "small", "tight"])
def test_sampling_keeps_conservative_limits_without_evidence(tmp_path: Path, kind: str) -> None:
    keys = list(range(1024)) * 8
    if kind == "unique":
        keys = list(range(2048)) * 4
    elif kind == "extremes":
        keys[:2] = [-(2**63), 2**63 - 1]
    elif kind == "adjacent":
        keys.sort()
    limit = (512 << 10) if kind == "tight" else (16 << 20)
    with Session(
        batch_size=512 if kind == "small" else 2048,
        max_state_rows=4096,
        max_memory_bytes=limit,
        spill_directory=tmp_path,
    ) as session:
        query = session.createDataFrame({"k": keys}).groupBy("k").count()
        stats = query.profile()
        assert stats["aggregateResidentGroups"] <= 256
        assert stats["aggregateOverflowRows"] > 0
        assert stats["peakMemoryBytes"] <= limit
        assert {row["k"]: row["count"] for row in query.collect()} == Counter(keys)
    assert not list(tmp_path.iterdir())


def test_two_frequent_distant_keys_do_not_reserve_an_entire_range(tmp_path: Path) -> None:
    with Session(batch_size=4096, max_state_rows=4096, spill_directory=tmp_path) as session:
        query = session.createDataFrame({"k": [0, 2500] * 8192}).groupBy("k").count()
        stats = query.profile()
        assert stats["aggregateResidentGroups"] == 2
        assert stats["peakMemoryBytes"] < 128 << 10
        assert stats["aggregateOverflowRows"] == 0


@pytest.mark.parametrize("workers", [1, 4])
def test_sampled_decimal_overflow_and_retry(tmp_path: Path, workers: int) -> None:
    data = pa.table(
        {
            "k": pa.array(list(range(1024)) * 4, pa.int32()),
            "v": pa.array([Decimal("9" * 38)] * 4096, pa.decimal128(38, 0)),
        }
    )
    with Session(
        batch_size=4096, max_state_rows=4096, execution_parallelism=workers, spill_directory=tmp_path, reuse_worker=True
    ) as session:
        session.createDataFrame(data).createOrReplaceTempView("t")
        with pytest.raises(QueryError) as error:
            session.sql("SELECT k, SUM(v) AS amount FROM t GROUP BY k").collect()
        assert error.value.code == "numeric_overflow"
        result = session.sql("SELECT k, COUNT(v) AS n FROM t GROUP BY k")
        assert result.toArrow()["n"].to_pylist() == [4] * 1024
        assert result.profile()["aggregateOverflowRows"] == 0
        assert not list(tmp_path.iterdir())
