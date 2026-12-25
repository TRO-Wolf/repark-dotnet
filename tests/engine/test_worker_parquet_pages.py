"""Cross-action reuse is limited to unfiltered pages from byte-identical files."""

from __future__ import annotations

import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session

SQL = "SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t WHERE v >= 0 GROUP BY k"


def write(path: Path, delta: int = 0, rows: int = 90001) -> None:
    pq.write_table(
        pa.table({"k": [i % 13 for i in range(rows)], "v": range(delta, rows + delta), "w": range(rows, 0, -1)}),
        path,
        row_group_size=30000,
        use_dictionary=False,
        compression=None,
    )


@pytest.mark.parametrize("replace", [False, True])
def test_equal_length_and_timestamp_cannot_mask_file_change(tmp_path: Path, replace: bool) -> None:
    path = tmp_path / "values.parquet"
    write(path)
    original = path.stat()
    with Session(reuse_worker=True, parquet_parallelism=4) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        query = s.sql(SQL)
        before = query.collect()
        hit = query.profile()
        assert hit["workerParquetReusedRows"] == 90001
        assert hit["workerParquetReusedGroups"] == 4
        assert hit["parquetRowGroupsRead"] == hit["parquetColumnChunksRead"] == 0
        assert path.stat().st_size < hit["workerParquetCacheBytes"] <= 32 << 20
        candidate = tmp_path / "replacement.parquet" if replace else path
        write(candidate, delta=5)
        os.utime(candidate, ns=(original.st_atime_ns, original.st_mtime_ns))
        if replace:
            candidate.replace(path)
        assert path.stat().st_size == original.st_size and path.stat().st_mtime_ns == original.st_mtime_ns
        miss = query.profile()
        assert miss["workerParquetReusedRows"] == 0
        assert miss["parquetRowGroupsRead"] == 4
        assert query.collect() == [{**r, "total": r["total"] + r["n"] * 5} for r in before]
        path.unlink()
        with pytest.raises(QueryError):
            query.collect()


def test_reuse_rechecks_group_pruning_projection_and_predicates(tmp_path: Path) -> None:
    path = tmp_path / "source.parquet"
    write(path)
    with Session(reuse_worker=True, parquet_parallelism=4) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        first = s.sql(SQL).profile()
        assert first["parquetRowGroupsRead"] == 4 and not first["workerParquetReusedGroups"]
        different = s.sql(SQL.replace(">= 0", ">= 123"))
        hit = different.profile()
        assert hit["workerParquetReusedGroups"] == 4
        assert hit["fusedAggregateSelectedRows"] == 90001 - 123
        assert sum(r["total"] for r in different.collect()) == sum(range(123, 90001))
        pruned = s.sql(SQL.replace(">= 0", ">= 61000"))
        miss = pruned.profile()
        assert miss["parquetRowGroupsSkipped"] == 2 and miss["parquetRowGroupsRead"] == 2
        assert miss["workerParquetReusedGroups"] == 0
        assert sum(r["total"] for r in pruned.collect()) == sum(range(61000, 90001))
        changed = s.sql(SQL.replace("v", "w"))
        assert changed.profile()["workerParquetReusedRows"] == 0
        assert sum(r["total"] for r in changed.collect()) == sum(range(1, 90002))


def test_corruption_of_saved_group_raises_and_repair_is_read(tmp_path: Path) -> None:
    path = tmp_path / "source.parquet"
    write(path)
    with Session(reuse_worker=True, parquet_parallelism=4) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        query = s.sql(SQL)
        before = query.collect()
        assert query.profile()["workerParquetReusedGroups"] == 4
        chunk = pq.read_metadata(path).row_group(2).column(1)
        with path.open("r+b") as stream:
            stream.seek(chunk.data_page_offset)
            stream.write(bytes(chunk.total_compressed_size))
        with pytest.raises(QueryError):
            query.collect()
        write(path)
        assert query.collect() == before


@pytest.mark.parametrize("bypass", ["off", "tiny", "rows", "serial", "large", "spill"])
def test_worker_page_bypass_preserves_results(tmp_path: Path, bypass: str) -> None:
    path = tmp_path / "source.parquet"
    rows = 360000 if bypass == "large" else 30001
    write(path, rows=rows)
    if bypass == "large":
        assert path.stat().st_size > 8 << 20
    with Session(
        reuse_worker=True,
        parquet_parallelism=1 if bypass == "serial" else 4,
        reuse_parquet_pages=bypass != "off",
        max_state_rows=500 if bypass == "rows" else 1_000_000,
        max_memory_bytes=4 << 20 if bypass == "tiny" else 256 << 20,
        spill_directory=tmp_path if bypass == "spill" else None,
    ) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        query = s.sql(SQL)
        assert sum(r["total"] for r in query.collect()) == sum(range(rows))
        profile = query.profile()
        assert profile["workerParquetCacheBytes"] == profile["workerParquetReusedRows"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


@pytest.mark.parametrize("wide", [False, True])
def test_cached_raw_page_ranges_follow_new_integer_bounds_and_nulls(tmp_path: Path, wide: bool) -> None:
    path = tmp_path / "bounds.parquet"
    dtype = pa.int64() if wide else pa.int32()
    limit = 2 ** (dtype.bit_width - 1)
    values = [1] * 8192 + [None, -limit, limit - 1, 1, 0] * 2000 + [3] * 9001
    keys = [i % 37 for i in range(len(values))]
    pq.write_table(
        pa.table({"k": keys, "v": pa.array(values, dtype)}), path, row_group_size=16384, write_statistics=False
    )
    with Session(reuse_worker=True, parquet_parallelism=2) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        for condition in ["v >= 1", "v <> 1", "1 < v", "v = 1", "v < 1", "1 >= v", "v > 0", "v >= 0"]:
            sql = f"SELECT k, COUNT(*) AS n FROM t WHERE {condition} GROUP BY k"
            query = s.sql(sql)
            with Session(reuse_worker=True, reuse_parquet_pages=False) as other:
                other.read.parquet(path).createOrReplaceTempView("t")
                assert query.toArrow().equals(other.sql(sql).toArrow())
            assert query.profile()["workerParquetReusedRows"] == len(values)
