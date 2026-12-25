"""Bounded replay of repeated Parquet projections within one action."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session


@pytest.mark.parametrize("readers", [1, 3])
@pytest.mark.parametrize("limit,groups", [(5, 0), (53, 1), (79, 2), (1000, 8)])
def test_prefix_ends_at_complete_physical_groups(tmp_path: Path, readers: int, limit: int, groups: int) -> None:
    path = tmp_path / "prefix.parquet"
    data = [None if i % 11 == 0 else i + 100 for i in range(8 * 57)]
    keep = [i % 3 != 0 for i in range(len(data))]
    pq.write_table(pa.table({"x": [int(v) for v in keep], "v": data}), path, row_group_size=57)
    expected = [value for value, selected in zip(data, keep, strict=True) if selected]
    with Session(max_state_rows=limit, batch_size=13, parquet_parallelism=readers) as s:
        df = s.read.parquet(path)
        part = df.filter(df["x"] > 0).select("v")
        q = part.unionAll(part).unionAll(part)
        assert q.toArrow().column(0).to_pylist() == expected * 3
        p = q.profile()
        assert p["parquetPageReuseGroups"] == groups * 2
        assert p["parquetPageReuseRows"] == groups * 38 * 2
        assert p["parquetRowGroupsRead"] == 24 - 2 * groups
        assert p["parquetFilterReuseRows"] == len(data) * 2
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


@pytest.mark.parametrize("reuse,mask,expected", [(True, True, 4), (False, True, 0), (True, False, 0)])
def test_reuse_precedes_renaming_and_payload_reordering(tmp_path: Path, reuse: bool, mask: bool, expected: int) -> None:
    path = tmp_path / "pairs.parquet"
    pq.write_table(
        pa.table({"x": [i % 2 for i in range(200)], "a": range(200), "b": range(200, 400)}), path, row_group_size=50
    )
    with Session(reuse_parquet_pages=reuse, reuse_parquet_filters=mask) as s:
        df = s.read.parquet(path)
        df.createOrReplaceTempView("t")
        q = s.sql("SELECT a AS k, b AS v FROM t WHERE x > 0").unionAll(
            s.sql("SELECT b AS k, a AS v FROM t WHERE x > 0")
        )
        assert q.collect() == [{"k": i, "v": 200 + i} for i in range(1, 200, 2)] + [
            {"k": 200 + i, "v": i} for i in range(1, 200, 2)
        ]
        p = q.profile()
        assert p["parquetPageReuseGroups"] == expected
        assert p["parquetColumnChunksRead"] == 12 + (4 - expected) * (2 if mask else 3)
        assert p["currentMemoryBytes"] == 0


def test_different_payloads_keep_only_the_mask(tmp_path: Path) -> None:
    path = tmp_path / "diff.parquet"
    pq.write_table(
        pa.table({"x": [i % 2 for i in range(130)], "a": range(130), "b": range(130, 260)}), path, row_group_size=65
    )
    with Session() as s:
        df = s.read.parquet(path)
        selected = df.filter(df["x"] > 0)
        q = selected.select("a").unionAll(selected.select("b"))
        assert q.toArrow().column(0).to_pylist() == list(range(1, 260, 2))
        p = q.profile()
        assert p["parquetPageReuseRows"] == 0 and p["parquetFilterReuseRows"] == 130


def test_unsupported_and_low_memory_paths_keep_filtered_results(tmp_path: Path) -> None:
    path = tmp_path / "mixed.parquet"
    pq.write_table(
        pa.table({"x": [i % 3 for i in range(600)], "v": range(600), "text": [str(i) for i in range(600)]}), path
    )
    with Session(max_memory_bytes=8192) as s:
        df = s.read.parquet(path)
        for name in ("v", "text"):
            q = df.filter(df["x"] > 0).select(name)
            both = q.unionAll(q)
            assert (
                both.toArrow().column(0).to_pylist() == [i if name == "v" else str(i) for i in range(600) if i % 3] * 2
            )
            p = both.profile()
            assert p["parquetPageReuseRows"] == 0 and p["currentMemoryBytes"] == 0


def test_controls_require_actual_booleans() -> None:
    for name in ("parallel_join_probe", "fuse_multi_aggregate", "reuse_parquet_pages"):
        with pytest.raises(ValueError, match=name):
            Session(**{name: 1})  # type: ignore[arg-type]


@pytest.mark.parametrize("reuse,limit,groups", [(True, 4096, 5), (True, 87, 2), (False, 4096, 0)])
def test_plain_repeated_scan_can_skip_whole_groups(tmp_path: Path, reuse: bool, limit: int, groups: int) -> None:
    path = tmp_path / "plain.parquet"
    pq.write_table(pa.table({"k": range(185), "other": ["unused"] * 185}), path, row_group_size=37)
    with Session(
        reuse_parquet_pages=reuse,
        reuse_parquet_filters=False,
        max_state_rows=limit,
        batch_size=11,
        parquet_parallelism=3,
    ) as s:
        part = s.read.parquet(path).select("k")
        q = part.unionAll(part)
        assert q.toArrow().column(0).to_pylist() == list(range(185)) * 2
        p = q.profile()
        assert p["parquetPageReuseRows"] == 37 * groups and p["parquetPageReuseGroups"] == groups
        assert p["parquetColumnChunksRead"] == 10 - groups and p["parquetFilterReuseRows"] == 0
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


def test_partial_unfiltered_scan_never_publishes_a_prefix(tmp_path: Path) -> None:
    path = tmp_path / "partial.parquet"
    pq.write_table(pa.table({"k": range(211)}), path, row_group_size=51)
    with Session(batch_size=5, reuse_worker=True) as s:
        part = s.read.parquet(path)
        q = part.limit(67).unionAll(part)
        assert q.toArrow().column(0).to_pylist() == [*range(67), *range(211)]
        assert q.profile()["parquetPageReuseGroups"] == 0
        full = part.unionAll(part)
        assert full.profile()["parquetPageReuseRows"] == 211
        pq.write_table(pa.table({"k": range(101, 132)}), path, row_group_size=8)
        assert full.toArrow().column(0).to_pylist() == list(range(101, 132)) * 2
        assert full.profile()["parquetPageReuseRows"] == 31


@pytest.mark.parametrize("readers", [1, 3])
def test_repeated_exhaustive_scan_keeps_native_decode_runs(tmp_path: Path, readers: int) -> None:
    path = tmp_path / "runs.parquet"
    pq.write_table(pa.table({"k": range(96)}), path, row_group_size=3)
    # Seven full batches fit, ending one row into the tenth physical group.
    with Session(batch_size=4, max_state_rows=31, parquet_parallelism=readers) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        total = s.sql("SELECT SUM(k) AS total FROM t")
        both = total.unionAll(total)
        assert both.collect() == [{"total": sum(range(96))}] * 2
        profile = both.profile()
        assert profile["parquetPageReuseGroups"] == 9
        assert profile["parquetDecodeGroups"] == profile["parquetRowGroupsRead"] == 55
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
