"""Typed whole-row ORDER BY, including the spill merge and ranking paths."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


def _sort_key(value: int | None, descending: bool, first: bool) -> tuple[bool, int]:
    return ((value is None) != first, (-value if descending else value) if value is not None else 0)


def _pairs(count: int) -> pa.Table:
    left = [None, 0, 0, 1, -(2**31), 2**31 - 1, -1]
    right = [0, -1, None, 2**63 - 1, -(2**63), 2**32, 0, None, 7]
    return pa.table(
        {
            "a": pa.array([left[i % len(left)] for i in range(count)], pa.int32()),
            "b": pa.array([right[i % len(right)] for i in range(count)], pa.int64()),
        }
    )


@pytest.mark.parametrize("spill,workers", [(False, 1), (False, 3), (True, 1), (True, 3)])
def test_pair_order_uses_one_comparison_across_runs(tmp_path: Path, spill: bool, workers: int) -> None:
    table = _pairs(100_013 if workers > 1 else 3073)
    pairs = list(zip(table["a"].to_pylist(), table["b"].to_pylist(), strict=True))
    with Session(
        batch_size=4093,
        max_state_rows=(8192 if workers > 1 else 80) if spill else 1_000_000,
        execution_parallelism=workers,
        spill_directory=tmp_path if spill else None,
        reuse_worker=True,
    ) as session:
        session.createDataFrame(table).createOrReplaceTempView("pairs")
        for first, second in (
            ("ASC NULLS LAST", "DESC NULLS FIRST"),
            ("DESC", "ASC"),
            ("DESC NULLS FIRST", "DESC NULLS LAST"),
            ("ASC", "ASC"),
        ):

            def key(row: tuple[int | None, int | None]) -> tuple[tuple[bool, int], tuple[bool, int]]:
                return (
                    _sort_key(row[1], first.startswith("DESC"), first.endswith("FIRST") or first == "ASC"),
                    _sort_key(row[0], second.startswith("DESC"), second.endswith("FIRST") or second == "ASC"),
                )

            query = session.sql(f"SELECT a,b FROM pairs ORDER BY b {first}, a {second}")
            result = query.toArrow()
            assert result.schema.equals(table.schema)
            assert list(zip(result["a"].to_pylist(), result["b"].to_pylist(), strict=True)) == sorted(pairs, key=key)
            profile = query.profile()
            assert profile["integerPairSortRows"] == len(table)
            assert bool(profile["spillRuns"]) == spill
            if workers > 1:
                assert profile["parallelMergeRows" if spill else "parallelSortRows"] > 0
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
            assert not list(tmp_path.iterdir())


def test_rank_prunes_only_unreferenced_columns_and_preserves_ties() -> None:
    table = pa.table({"extra": list("abcdef"), "k": [1, 2, 2, 1, 1, 1], "v": [None, 0, 1, 3, 3, 2]})
    with Session(batch_size=2, reuse_worker=True) as session:
        session.createDataFrame(table).createOrReplaceTempView("t")
        over = "OVER (PARTITION BY k ORDER BY v DESC)"
        narrow = session.sql(f"SELECT k, v, ROW_NUMBER() {over} AS seq, RANK() {over} AS r FROM t")
        assert narrow.toArrow().to_pydict() == {
            "k": [1, 1, 1, 1, 2, 2],
            "v": [3, 3, 2, None, 1, 0],
            "seq": [1, 2, 3, 4, 1, 2],
            "r": [1, 1, 3, 4, 1, 2],
        }
        assert narrow.profile()["integerPairSortRows"] == len(table)
        for selection in ("*", "extra, v"):
            wide = session.sql(f"SELECT {selection}, ROW_NUMBER() {over} AS seq FROM t")
            assert wide.toArrow()["extra"].to_pylist() == list("defacb")
            assert wide.profile()["integerPairSortRows"] == 0
        # A single key cannot discard the encounter order of differing payloads.
        stable = session.sql("SELECT k,v FROM t ORDER BY k")
        assert stable.toArrow()["v"].to_pylist() == [None, 3, 3, 2, 0, 1]
        assert stable.profile()["integerPairSortRows"] == 0


def test_pair_sort_respects_limits_and_disposes_runs(tmp_path: Path) -> None:
    for spill in (False, True):
        with Session(
            batch_size=17,
            max_state_rows=64,
            max_spill_bytes=1,
            spill_directory=tmp_path if spill else None,
            reuse_worker=True,
        ) as session:
            session.createDataFrame(_pairs(521)).createOrReplaceTempView("t")
            with pytest.raises(QueryError, match="maxSpillBytes" if spill else "maxStateRows"):
                session.sql("SELECT * FROM t ORDER BY a DESC, b").collect()
            assert session.sql("SELECT 1 AS ok").collect() == [{"ok": 1}]
            assert not list(tmp_path.iterdir())
    with Session(batch_size=23, max_state_rows=64, spill_directory=tmp_path, reuse_worker=True) as session:
        session.createDataFrame(_pairs(2053)).createOrReplaceTempView("t")
        with session.sql("SELECT * FROM t ORDER BY a DESC, b").iter_batches() as batches:
            assert next(batches).num_rows > 0
        assert not list(tmp_path.iterdir())


def test_tight_resident_budget_keeps_reference_sort() -> None:
    # One more than a 16K page would require overlapping the old and new
    # typed arrays at resize time. The original row references still fit.
    table = _pairs(16385)
    with Session(max_memory_bytes=1 << 20, reuse_worker=True) as session:
        session.createDataFrame(table).createOrReplaceTempView("t")
        query = session.sql("SELECT a,b FROM t ORDER BY a,b")
        rows = list(zip(table["a"].to_pylist(), table["b"].to_pylist(), strict=True))
        expected = sorted(rows, key=lambda row: (_sort_key(row[0], False, True), _sort_key(row[1], False, True)))
        result = query.toArrow()
        assert list(zip(result["a"].to_pylist(), result["b"].to_pylist(), strict=True)) == expected
        assert query.profile()["integerPairSortRows"] == 0


@pytest.mark.parametrize("headroom", [-1, 0])
def test_pair_sort_admits_two_compact_buffers_at_memory_boundary(headroom: int) -> None:
    capacity = 4096
    # No spill directory. Both managed arrays must fit during growth, in
    # addition to the reserved MiB for the rest of the query.
    budget = 2 * 24 * capacity + (1 << 20) + headroom
    table = _pairs(521)
    with Session(max_state_rows=capacity, max_memory_bytes=budget, reuse_worker=True) as session:
        session.createDataFrame(table).createOrReplaceTempView("t")
        query = session.sql("SELECT a, b FROM t ORDER BY b NULLS LAST, a NULLS LAST")
        assert query.toArrow().equals(table.sort_by([("b", "ascending"), ("a", "ascending")]))
        profile = query.profile()
        assert profile["integerPairSortRows"] == (len(table) if headroom == 0 else 0)
        assert profile["peakMemoryBytes"] <= budget
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
