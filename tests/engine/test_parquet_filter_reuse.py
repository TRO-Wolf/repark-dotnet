"""Execution-local Parquet selections across projections, limits and grouped counts."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("readers", [1, 3])
@pytest.mark.parametrize("reuse", [False, True])
@pytest.mark.parametrize("batch", [7, 128])
def test_repeated_filter_reads_only_payload_at_replay(tmp_path: Path, readers: int, reuse: bool, batch: int) -> None:
    path = tmp_path / "input.parquet"
    values = [None if i % 7 == 0 else i % 5 for i in range(521)]
    expected = [i for i, v in enumerate(values) if v is not None and v > 2]
    pq.write_table(pa.table({"x": values, "first": range(521), "second": range(1000, 1521)}), path, row_group_size=71)
    with Session(batch_size=batch, parquet_parallelism=readers, reuse_parquet_filters=reuse) as s:
        df = s.read.parquet(path)
        selected = df.filter(df["x"] > 2)
        q = selected.select("first").unionAll(selected.select("second")).unionAll(selected.select("first"))
        assert q.toArrow().column(0).to_pylist() == expected + [i + 1000 for i in expected] + expected
        p = q.profile()
        assert p["parquetFilterReuseRows"] == (1042 if reuse else 0)
        assert p["parquetFilterColumnsSkipped"] == (2 if reuse else 0)
        assert p["parquetColumnChunksRead"] == (32 if reuse else 48)
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


def test_incomplete_pruned_or_different_predicates_do_not_supply_positions(tmp_path: Path) -> None:
    path = tmp_path / "groups.parquet"
    pq.write_table(pa.table({"x": range(120), "k": range(120)}), path, row_group_size=30)
    with Session(batch_size=8) as s:
        df = s.read.parquet(path)
        all_rows = df.filter(df["x"] >= 0).select("k")
        pruned = df.filter(df["x"] >= 33).select("k")
        other = df.filter(df["x"] < 100).select("k")
        q = all_rows.limit(1).unionAll(all_rows).unionAll(pruned).unionAll(pruned).unionAll(other)
        assert q.toArrow().column(0).to_pylist() == [0, *range(120), *range(33, 120), *range(33, 120), *range(100)]
        p = q.profile()
        assert p["parquetFilterReuseRows"] == 0 and p["parquetRowGroupsSkipped"] == 2
        assert p["currentMemoryBytes"] == 0


@pytest.mark.parametrize("ranged_first", [False, True])
def test_mask_crosses_range_boundaries_both_ways(tmp_path: Path, ranged_first: bool) -> None:
    path = tmp_path / "pairs.parquet"
    pq.write_table(
        pa.table(
            {"v": [i % 3 for i in range(600)], "x": [i % 5 for i in range(600)], "k": [i // 10 for i in range(600)]}
        ),
        path,
        row_group_size=50,
    )
    with Session(batch_size=13, spill_directory=tmp_path, parquet_parallelism=3) as s:
        df = s.read.parquet(path)
        df.createOrReplaceTempView("t")
        grouped = s.sql("SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT v, k FROM t WHERE x > 1) AS d GROUP BY k")
        singles = s.sql("SELECT k, v AS n FROM t WHERE x > 1")
        q = grouped.unionAll(singles) if ranged_first else singles.unionAll(grouped)
        counts = [{"k": i, "n": 3} for i in range(60)]
        raw = [{"k": i // 10, "n": i % 3} for i in range(600) if i % 5 > 1]
        assert q.collect() == (counts + raw if ranged_first else raw + counts)
        p = q.profile()
        assert p["parquetFilterReuseRows"] == 600 and p["rangeDistinctSegments"] == 2
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


def test_masks_are_per_action_and_limits_preserve_errors(tmp_path: Path) -> None:
    path = tmp_path / "fresh.parquet"
    with Session(batch_size=2, reuse_worker=True) as s:
        pq.write_table(pa.table({"x": [1, 2, 0, 0], "k": [3, 4, 5, 6]}), path)
        df = s.read.parquet(path)
        part = df.filter(df["x"] > 0).select("k")
        q = part.unionAll(part)
        assert q.toArrow().column(0).to_pylist() == [3, 4] * 2
        pq.write_table(pa.table({"x": [0, 0, 2, 1], "k": [3, 4, 5, 6]}), path)
        assert q.toArrow().column(0).to_pylist() == [5, 6] * 2
        assert q.limit(1).profile()["currentMemoryBytes"] == 0
        pq.write_table(pa.table({"raw": ["1", "2", "bad"], "k": [11, 12, 13]}), path)
        s.read.parquet(path).createOrReplaceTempView("raw_data")
        cast = s.sql("SELECT k FROM raw_data WHERE CAST(raw AS BIGINT) > 0")
        with pytest.raises(QueryError):
            cast.limit(1).unionAll(cast).collect()


def test_empty_selection_replay_needs_no_data_pages(tmp_path: Path) -> None:
    path = tmp_path / "empty.parquet"
    pq.write_table(pa.table({"x": [0, 2] * 60, "k": range(120)}), path, row_group_size=30)
    with Session(parquet_parallelism=2) as s:
        df = s.read.parquet(path)
        part = df.filter(df["x"] == 1).select("k")
        q = part.unionAll(part)
        assert q.collect() == []
        p = q.profile()
        assert p["parquetFilterReuseRows"] == 120
        assert p["parquetRowGroupsRead"] == 4 and p["parquetColumnChunksRead"] == 8


def test_filter_and_probe_switches_require_booleans() -> None:
    for option in ("reuse_parquet_filters", "sparse_join_probe", "compact_join_replay"):
        with pytest.raises(ValueError, match=option):
            Session(**{option: 1})  # type: ignore[arg-type]
