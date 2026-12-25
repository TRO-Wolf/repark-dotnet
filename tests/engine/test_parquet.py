from __future__ import annotations

import math
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F

if TYPE_CHECKING:
    from repark_dotnet import DataFrame


def assert_io(query: DataFrame, *, groups: int, skipped: int, chunks: int) -> None:
    metrics = query.profile()
    assert (
        metrics["parquetRowGroupsRead"],
        metrics["parquetRowGroupsSkipped"],
        metrics["parquetColumnChunksRead"],
    ) == (groups, skipped, chunks)


def test_native_scan_prunes_columns_and_groups_with_sql_residual(tmp_path: Path) -> None:
    path = tmp_path / "sales.parquet"
    table = pa.table(
        {
            "id": pa.array([0, 1, 2, 10, None, 13, 20, 21, 22], pa.int32()),
            "unused": pa.array([[1]] * 9, pa.list_(pa.int32())),
            "value": [str(i) for i in range(9)],
        }
    )
    pq.write_table(table, path, row_group_size=3)
    with Session(batch_size=1) as session:
        session.read.parquet(path).createOrReplaceTempView("sales")
        query = session.sql("SELECT value FROM sales WHERE id >= 11 AND id < 20")
        assert query.collect() == [{"value": "5"}]
        assert_io(query, groups=1, skipped=2, chunks=2)
        no_rows = session.sql("SELECT id FROM sales WHERE 100 < id").toArrow()
        assert no_rows.num_rows == 0 and no_rows.schema.field("id").type == pa.int32()
        with pytest.raises(QueryError, match="column"):
            session.sql("SELECT missing FROM sales WHERE id > 999").collect()


@pytest.mark.parametrize("stats,read,skipped", [(True, 1, 1), (False, 2, 0)])
def test_missing_statistics_and_residual_comparisons(tmp_path: Path, stats: bool, read: int, skipped: int) -> None:
    path = tmp_path / "values.parquet"
    pq.write_table(pa.table({"id": [1, 2, 4, None], "unused": [7] * 4}), path, row_group_size=2, write_statistics=stats)
    with Session() as session:
        df = session.read.parquet(path)
        query = df.filter((df["id"] < 2) | (df["id"] > 99)).select("id")
        assert query.collect() == [{"id": 1}]
        assert_io(query, groups=read, skipped=skipped, chunks=read)


def test_float_nan_and_nulls_fall_back_to_residual_filter(tmp_path: Path) -> None:
    path = tmp_path / "nullable.parquet"
    pq.write_table(pa.table({"x": [None, None, 0.0, math.nan]}), path, row_group_size=2)
    with Session() as session:
        rows = session.read.parquet(path)
        query = rows.filter(F.col("x") > 100).select("x")
        assert math.isnan(query.collect()[0]["x"])
        assert_io(query, groups=2, skipped=0, chunks=2)
        assert rows.filter(F.col("x").isNull()).count() == 2


def test_aggregate_projection_and_metadata_count(tmp_path: Path) -> None:
    path = tmp_path / "groups.parquet"
    pq.write_table(
        pa.table(
            {"n": [0, 0, 1, 2], "value": [1.0, 2.0, None, 4.0], "group": ["a", "b", "b", "b"], "unused": [False] * 4}
        ),
        path,
        row_group_size=2,
    )
    with Session() as session:
        df = session.read.parquet(path)
        query = df.filter(df["n"] > 0).groupBy("group").agg(F.sum("value").alias("total"))
        assert query.collect() == [{"group": "b", "total": 4.0}]
        assert_io(query, groups=1, skipped=1, chunks=3)
        count = df.agg(F.count().alias("n"))
        assert count.collect() == [{"n": 4}]
        assert_io(count, groups=2, skipped=0, chunks=0)
        assert df.select(F.lit("x").alias("v")).collect() == [{"v": "x"}] * 4


def test_scan_schema_empty_and_batch_limit(tmp_path: Path) -> None:
    table = pa.table(
        {"id": [1, 2, 3], "label": ["é", None, "z"], "ok": [True, None, False], "number": [1.0, None, 3.5]}
    )
    path = tmp_path / "scalars.parquet"
    with Session(batch_size=1) as session:
        pq.write_table(table, path, row_group_size=2)
        df = session.read.parquet(path)
        with df.iter_batches() as reader:
            assert [batch.num_rows for batch in reader] == [1, 1, 1]
        assert df.toArrow().equals(table)
        assert_io(df.limit(1), groups=1, skipped=0, chunks=4)
        empty = tmp_path / "empty.parquet"
        pq.write_table(table.slice(0, 0), empty)
        assert session.read.parquet(empty).toArrow().equals(table.slice(0, 0))


def test_pruning_keeps_expression_errors_observable(tmp_path: Path) -> None:
    path = tmp_path / "overflow.parquet"
    pq.write_table(pa.table({"id": [0, 0], "n": [2**63 - 1, 1]}), path, row_group_size=1)
    with Session() as session:
        df = session.read.parquet(path)
        overflowing = df["n"] + 1 > 0
        with pytest.raises(QueryError) as error:
            df.filter(overflowing).filter(df["id"] > 1000).select("id").collect()
        assert error.value.code == "numeric_overflow"
