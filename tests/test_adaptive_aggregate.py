"""Spill-enabled aggregation must route every occurrence of a key to one reducer."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from qengine import DataFrame, QueryError, Session
from qengine import functions as F


def totals(frame: DataFrame) -> DataFrame:
    return frame.groupBy("k", "region").agg(
        F.sum("price").alias("total"),
        F.avg("price").alias("mean"),
        F.count("price").alias("present"),
        F.count().alias("n"),
        F.sum("v").alias("v_sum"),
    )


@pytest.mark.parametrize("adaptive", [True, False])
def test_low_cardinality_groups_avoid_spill_with_opt_out(tmp_path: Path, adaptive: bool) -> None:
    data = pa.table(
        {
            "k": [1, 2, 3, None] * 600,
            "region": ["", "x", "界", None] * 600,
            "price": pa.array([Decimal("0.01"), None, Decimal("-0.04"), Decimal("1.00")] * 600, pa.decimal128(15, 2)),
            "v": [1, 2, 3, 4] * 600,
        }
    )
    with Session(spill_directory=tmp_path, max_state_rows=64, adaptive_aggregation=adaptive) as session:
        result = totals(session.createDataFrame(data))
        assert ("adaptive grouping" in result.explain()) == adaptive
        stats = result.profile()
        assert stats["aggregateResidentGroups"] == (4 if adaptive else 0)
        assert stats["aggregateResidentRows"] == (2400 if adaptive else 0)
        assert stats["aggregateOverflowRows"] == 0
        assert (stats["spillBytesWritten"] == 0) == adaptive
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        rows = {r["k"]: r for r in result.collect()}
        assert len(rows) == 4 and rows[None]["total"] == Decimal("600.00")
        assert rows[3]["mean"] == Decimal("-0.04") and rows[1]["v_sum"] == 600
        assert rows[2]["present"] == 0 and rows[2]["total"] is None and rows[2]["mean"] is None
    assert not list(tmp_path.iterdir())


def test_overflow_interleaves_resident_and_sorted_groups_without_replay(tmp_path: Path) -> None:
    # The first two distinct keys stay resident. Every later occurrence of a
    # rejected key must pass through the stable ordered reduction, even after a batch boundary.
    n = 1200
    data = pa.table(
        {
            "k": [None, 1, 2, 3, 4] * (n // 5),
            "region": ["é", "", None, "a", "ß"] * (n // 5),
            "price": pa.array([None if i % 7 == 0 else Decimal(i - 10) for i in range(n)], pa.decimal128(23, 3)),
            "v": [1e16, -1e16, 1.0] * (n // 3),
        }
    )
    with Session() as baseline:
        expected = totals(baseline.createDataFrame(data)).orderBy("k").toArrow()
    with Session(batch_size=11, max_state_rows=32, spill_directory=tmp_path) as s:
        query = totals(s.createDataFrame(data.to_reader(max_chunksize=47)))
        assert query.orderBy("k").toArrow().equals(expected)
        stats = query.profile()
        assert stats["arrowRowsRead"] == n and stats["arrowScans"] == 1
        assert stats["aggregateResidentGroups"] == 2 and stats["aggregateResidentRows"] == 480
        assert stats["aggregateOverflowRows"] == 720 and stats["spillRuns"] > 1
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_memory_stops_admission_before_group_count_limit(tmp_path: Path) -> None:
    with Session(spill_directory=tmp_path, max_memory_bytes=128 << 10, max_state_rows=512) as s:
        wide = "界" * 5000
        query = s.createDataFrame({"k": ["a", wide, "b", wide, "a", "b"]}).groupBy("k").count()
        assert {r["k"]: r["count"] for r in query.collect()} == {"a": 2, "b": 2, wide: 2}
        stats = query.profile()
        assert stats["aggregateResidentGroups"] == 1
        assert stats["aggregateOverflowRows"] == 4 and stats["peakMemoryBytes"] <= 128 << 10
    assert not list(tmp_path.iterdir())


def test_contiguous_overflow_and_checked_arithmetic_cleanup(tmp_path: Path) -> None:
    with Session(batch_size=8, max_state_rows=16, spill_directory=tmp_path) as session:
        groups = [0] + [1] * 100 + [0] * 50
        query = session.createDataFrame({"k": groups}).groupBy("k").count()
        assert {r["k"]: r["count"] for r in query.collect()} == {0: 51, 1: 100}
        assert query.profile()["aggregateOverflowRows"] == 100
        for failing_key in (0, 1):
            keys = [0] + [1] * 100 + [failing_key] * 3
            values = [0] * 101 + [2**63 - 1, 1, -1]
            with pytest.raises(QueryError) as error:
                session.createDataFrame({"k": keys, "v": values}).groupBy("k").agg(F.sum("v")).collect()
            assert error.value.code == "numeric_overflow"
            assert not list(tmp_path.iterdir())
        assert query.count() == 2


def test_invalid_adaptive_option_and_ineligible_metrics(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="adaptive_aggregation"):
        Session(adaptive_aggregation=1)  # type: ignore[arg-type]
    with Session(spill_directory=tmp_path) as session:
        frame = session.createDataFrame({"k": [1, 2], "v": ["x", "y"]})
        for query in (frame.distinct(), frame.groupBy("k").agg(F.max("v"))):
            assert "adaptive grouping" not in query.explain()
            assert query.profile()["aggregateResidentGroups"] == 0


def test_resident_groups_work_under_disk_cap_and_overflow_still_enforces_it(tmp_path: Path) -> None:
    with Session(max_state_rows=32, spill_directory=tmp_path, max_spill_bytes=1) as s:
        query = s.createDataFrame({"k": [0, 1] * 200}).groupBy("k").count()
        assert query.profile()["spillBytesWritten"] == 0
        with pytest.raises(QueryError, match="maxSpillBytes") as error:
            s.createDataFrame({"k": range(200)}).groupBy("k").count().collect()
        assert error.value.code == "resource_limit"
        assert not list(tmp_path.iterdir())
        assert {r["count"] for r in query.collect()} == {200}
