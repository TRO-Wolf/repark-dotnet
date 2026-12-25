"""Parquet dependency discovery across the probe side of SQL and DataFrame joins."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


@pytest.mark.parametrize("how", ["left_semi", "left_anti"])
@pytest.mark.parametrize("spill", [False, True])
def test_probe_pushdown_retains_keys_and_filter_inputs(tmp_path: Path, how: str, spill: bool) -> None:
    left = tmp_path / "left.parquet"
    right = tmp_path / "right.parquet"
    pq.write_table(
        pa.table(
            {
                "unused": [["nested"]] * 6,
                "amount": [1, 2, 3, 4, 5, 6],
                "bucket": [0, 0, 0, 1, 1, 1],
                "id": [1, 2, None, 1, 1, 2],
                "keep": [1, 1, 1, 0, 1, 1],
                "flag": [1, 0, 1, 1, 1, 1],
            }
        ),
        left,
        row_group_size=3,
    )
    pq.write_table(pa.table({"bucket": [0, 1, 1], "id": [1, 2, 2], "junk": [""] * 3}), right)
    with Session(batch_size=2, spill_directory=tmp_path if spill else None) as s:
        items = s.read.parquet(left).filter(F.col("keep") > 0)
        joined = items.join(s.read.parquet(right), ["id", "bucket"], how).filter(F.col("flag") > 0)
        result = joined.select((F.col("amount") + 2).alias("v"))
        assert sorted(result.toArrow()["v"].to_pylist()) == ([3, 8] if how == "left_semi" else [5, 7])
        assert result.profile()["parquetColumnChunksRead"] == 12
        # A column used by a condition after the join must not be pushed down as a predicate.
        with pytest.raises(QueryError, match="column"):
            joined.select("unknown").collect()


def test_aggregate_and_limit_read_only_required_chunks(tmp_path: Path) -> None:
    path = tmp_path / "source.parquet"
    pq.write_table(pa.table({"extra": ["x"] * 8, "v": range(8), "id": range(8)}), path, row_group_size=2)
    with Session() as s:
        s.read.parquet(path).createOrReplaceTempView("facts")
        s.createDataFrame({"id": [0, 1, 5, 5, None]}).createOrReplaceTempView("keys_t")
        tail = " FROM facts LEFT SEMI JOIN keys_t USING (id)"
        q = s.sql("SELECT COUNT(*) AS n, SUM(v + 1) AS total" + tail)
        assert q.collect() == [{"n": 3, "total": 9}]
        assert q.profile()["parquetColumnChunksRead"] == 8
        assert s.sql("SELECT COUNT(*) AS n" + tail).profile()["parquetColumnChunksRead"] == 4
        limited = s.sql("SELECT v" + tail + " LIMIT 1")
        assert limited.collect() == [{"v": 0}]
        assert limited.profile()["parquetRowGroupsRead"] == 1
        assert s.sql("SELECT *" + tail).toArrow().column_names == ["id", "extra", "v"]


def test_projection_preserves_pre_join_overflow(tmp_path: Path) -> None:
    path = tmp_path / "overflow.parquet"
    pq.write_table(pa.table({"id": [1, 2], "x": [2**63 - 1, 0]}), path)
    with Session() as s:
        data = s.read.parquet(path).filter(F.col("x") + 1 > 0)
        result = data.join(s.createDataFrame({"id": [2]}), "id", "left_semi").select("id")
        with pytest.raises(QueryError) as error:
            result.collect()
        assert error.value.code == "numeric_overflow"


def test_empty_build_anti_and_constant_projection(tmp_path: Path) -> None:
    path = tmp_path / "facts.parquet"
    pq.write_table(pa.table({"k": [1, 2, 3], "payload": ["a", "b", "c"]}), path)
    with Session() as session:
        facts = session.read.parquet(path)
        empty = session.createDataFrame(pa.table({"k": pa.array([], type=pa.int64())}))
        anti = facts.join(empty, "k", "left_anti")
        kept = anti.select("payload").toArrow()
        assert anti.select(F.lit(9).alias("flag")).collect() == [{"flag": 9}] * 3
        assert anti.agg(F.count().alias("n")).collect() == [{"n": 3}]
        assert facts.join(empty, "k", "left_semi").select("payload").toArrow().num_rows == 0
    assert kept.to_pydict() == {"payload": ["a", "b", "c"]}
