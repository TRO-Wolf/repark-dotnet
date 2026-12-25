from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session, Window
from repark_dotnet import functions as F


@pytest.mark.parametrize("spill", [False, True])
def test_window_ranks_match_across_batches_and_cleanup(tmp_path: Path, spill: bool) -> None:
    size = 180
    data = pa.table(
        {
            "id": range(size),
            "grp": [None if i % 7 == 0 else i % 3 for i in range(size)],
            "score": [None if i % 5 == 0 else i % 4 for i in range(size)],
        }
    )
    directory = tmp_path / "spill"
    directory.mkdir()
    with Session(
        batch_size=3,
        max_state_rows=8 if spill else 1000,
        max_memory_bytes=256 * 1024,
        spill_directory=directory if spill else None,
    ) as session:
        frame = session.createDataFrame(data)
        ties = Window.partitionBy("grp").orderBy(F.col("score").desc())
        sequence = Window.partitionBy("grp").orderBy(F.col("score").desc(), "id")
        result = frame.select(
            "*",
            F.rank().over(ties).alias("r"),
            F.dense_rank().over(ties).alias("d"),
            F.row_number().over(sequence).alias("n"),
        )
        rows = result.collect()
        assert result.toArrow().schema.types[-3:] == [pa.int32()] * 3
        assert all(
            not result_field.nullable
            for result_field in result.toArrow().schema
            if result_field.name in {"r", "d", "n"}
        )
        expected = {}
        for grp in {row["grp"] for row in data.to_pylist()}:
            members = [row for row in data.to_pylist() if row["grp"] == grp]
            members.sort(key=lambda row: (row["score"] is None, -(row["score"] or 0), row["id"]))
            previous, rank, dense = None, 0, 0
            for n, row in enumerate(members, 1):
                if n == 1 or row["score"] != previous:
                    rank = n
                    dense += 1
                expected[row["id"]] = (rank, dense, n)
                previous = row["score"]
        assert {row["id"]: (row["r"], row["d"], row["n"]) for row in rows} == expected
        stats = result.profile()
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        if spill:
            assert stats["spillRuns"] > 2
            single = frame.select(F.rank().over(ties).alias("r")).profile()
            shared = frame.select(F.rank().over(ties).alias("r"), F.dense_rank().over(ties).alias("d")).profile()
            assert single["spillRuns"] == shared["spillRuns"]
            with result.iter_batches() as batches:
                assert next(batches).num_rows > 0
        assert list(directory.iterdir()) == []


def test_window_columns_bind_against_original_schema_and_replace_in_place() -> None:
    with Session(batch_size=1) as session:
        df = session.createDataFrame({"__repark_window_0": ["orig", "next"], "id": [5, 3]})
        spec = Window.orderBy("id")
        projection = df.withColumn("id", F.row_number().over(spec) + 10).orderBy("id")
        assert projection.collect() == [
            {"__repark_window_0": "next", "id": 11},
            {"__repark_window_0": "orig", "id": 12},
        ]
        with pytest.raises(QueryError, match="Unknown column"):
            df.select("__repark_window_1", F.rank().over(spec)).collect()
        with pytest.raises(QueryError, match="Unknown column"):
            df.select(F.rank().over(Window.orderBy("missing"))).limit(0).collect()


def test_parquet_window_keeps_exact_timestamp_and_decimal_keys(tmp_path: Path) -> None:
    file = tmp_path / "ranks.parquet"
    table = pa.table(
        {
            "k": pa.array([Decimal("1.0000000000000000000000001")] * 3 + [None], pa.decimal128(38, 25)),
            "time": pa.array([-2, -1, -1, None], pa.timestamp("ns", "UTC")),
            "unused": pa.array([[1], [2], [3], []]),
        }
    )
    pq.write_table(table, file, row_group_size=2)
    with Session(batch_size=1) as session:
        session.read.parquet(file).createOrReplaceTempView("ranks")
        query = session.sql("""SELECT time, RANK() OVER (PARTITION BY k ORDER BY time DESC NULLS LAST
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS r FROM ranks ORDER BY time""")
        result = query.toArrow()
        assert result["time"].cast(pa.int64()).to_pylist() == [None, -2, -1, -1]
        assert result["r"].to_pylist() == [1, 3, 1, 1]
        assert query.profile()["parquetColumnChunksRead"] == 4


def test_ranking_window_empty_and_rejected_frames() -> None:
    with Session() as session:
        df = session.createDataFrame(pa.table({"id": pa.array([], pa.int32())}))
        df.createOrReplaceTempView("empty")
        assert (
            session.sql("SELECT *, RANK() OVER (ORDER BY id) AS r FROM empty").toArrow().schema.types
            == [pa.int32()] * 2
        )
        supported = Window.orderBy("id").rowsBetween(Window.unboundedPreceding, Window.currentRow)
        assert df.withColumn("r", F.dense_rank().over(supported)).collect() == []
        for invalid in (
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
        ):
            with pytest.raises(QueryError, match="Ranking supports only ROWS"):
                session.sql(f"SELECT RANK() OVER (ORDER BY id {invalid}) AS r FROM empty").collect()
        with pytest.raises(ValueError, match="Ranking supports only ROWS"):
            F.rank().over(Window.orderBy("id").rowsBetween(-1, 0))
        with pytest.raises(QueryError, match="require ORDER BY"):
            session.sql("SELECT RANK() OVER (PARTITION BY id) FROM empty").collect()
