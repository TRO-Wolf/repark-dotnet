from __future__ import annotations

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session, Window
from repark_dotnet import functions as F


def test_with_columns_does_not_fuse_multiple_generators() -> None:
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "a": pa.array([[10, 20], [30]], type=pa.list_(pa.int32())),
            "b": pa.array([["x", "y"], ["z"]], type=pa.list_(pa.string())),
        }
    )
    with Session() as session:
        df = session.createDataFrame(table)
        fused = df.with_columns(F.explode("a").alias("ea"), F.explode("b").alias("eb"))
        sequential = df.withColumn("ea", F.explode("a")).withColumn("eb", F.explode("b"))
        assert fused.select("id", "ea", "eb").sort("id", "ea", "eb").collect() == (
            sequential.select("id", "ea", "eb").sort("id", "ea", "eb").collect()
        )
        assert len(fused.collect()) == 5


def test_with_columns_generator_and_window_matches_sequential() -> None:
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "a": pa.array([[10, 20], [30]], type=pa.list_(pa.int32())),
        }
    )
    win = Window.orderBy("id")
    with Session() as session:
        df = session.createDataFrame(table)
        # Window before explode must assign row numbers over pre-exploded rows.
        wc_first = df.with_columns(rn=F.row_number().over(win), ea=F.explode("a"))
        seq_first = df.withColumn("rn", F.row_number().over(win)).withColumn("ea", F.explode("a"))
        assert wc_first.select("id", "rn", "ea").sort("id", "ea").collect() == (
            seq_first.select("id", "rn", "ea").sort("id", "ea").collect()
        )
        assert [r["rn"] for r in wc_first.select("rn", "ea").sort("ea").collect()] == [1, 1, 2]

        # Explode before window assigns row numbers over post-exploded rows.
        wc_second = df.with_columns(ea=F.explode("a"), rn=F.row_number().over(Window.orderBy("id", "ea")))
        seq_second = df.withColumn("ea", F.explode("a")).withColumn(
            "rn", F.row_number().over(Window.orderBy("id", "ea"))
        )
        assert wc_second.select("id", "rn", "ea").sort("id", "ea").collect() == (
            seq_second.select("id", "rn", "ea").sort("id", "ea").collect()
        )
        assert [r["rn"] for r in wc_second.select("rn", "ea").sort("ea").collect()] == [1, 2, 3]


def test_with_columns_generator_and_throwing_scalar_preserves_order() -> None:
    table = pa.table(
        {
            "x": pa.array([0], type=pa.int32()),
            "empty": pa.array([[]], type=pa.list_(pa.int32())),
        }
    )
    with Session() as session:
        df = session.createDataFrame(table)
        # Throwing scalar before empty explode must throw.
        with pytest.raises(QueryError):
            df.with_columns(bad=F.lit(1) / F.col("x"), e=F.explode("empty")).collect()

        # Empty explode before throwing scalar drops the row before division runs.
        assert df.with_columns(e=F.explode("empty"), bad=F.lit(1) / F.col("x")).collect() == []


def test_with_columns_duplicate_target_preserves_earlier_throwing_expr() -> None:
    table = pa.table({"x": pa.array([0], type=pa.int32())})
    with Session() as session:
        df = session.createDataFrame(table)
        with pytest.raises(QueryError):
            df.with_columns((F.lit(1) / F.col("x")).alias("t"), F.lit(2).alias("t")).collect()

        # Independent non-generator distinct columns still fuse into one project node.
        fused = df.with_columns((F.col("x") + 1).alias("a"), (F.col("x") + 2).alias("b"))
        assert fused._plan["op"] == "project"
        assert fused.collect() == [{"x": 0, "a": 1, "b": 2}]
