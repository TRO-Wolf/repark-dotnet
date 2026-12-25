"""Spark-style collection projections and row expansion over synthetic Arrow batches."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as Q
from repark_dotnet.spark.sql import DataFrame, SparkSession, Window
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql import types as T


def data() -> pa.Table:
    xs = pa.array([None, [], [None, 4, 4], [5]], type=pa.list_(pa.int64()))
    lookup = pa.array(
        [None, [], [("β", [2, None]), ("a", None)], [("b", [])]], type=pa.map_(pa.string(), pa.list_(pa.int64()))
    )
    payload = pa.StructArray.from_arrays([xs, lookup], names=["items", "by.name"])
    return pa.table({"id": [0, 1, 2, 3], "payload": payload})


@pytest.fixture
def frame() -> Iterator[DataFrame]:
    with SparkSession.builder.create() as spark:
        yield spark.createDataFrame(data())


def test_array_and_map_projections_preserve_shapes(frame: DataFrame) -> None:
    mapping = "payload.`by.name`"
    values = F.map_values(mapping)
    query = frame.select(
        F.array_size("payload.items").alias("length"),
        F.cardinality(mapping).alias("entries"),
        F.size(values).alias("values_length"),
        F.map_keys(mapping).alias("keys"),
        values.alias("values"),
        F.get(F.get(values, 0), 0).alias("first"),
        F.get(F.map_keys(mapping), F.col("id") - 2).alias("dynamic"),
    )
    assert query.schema["length"].dataType == T.IntegerType()
    assert query.schema["keys"].dataType == T.ArrayType(T.StringType(), True)
    assert query.schema["values"].dataType == T.ArrayType(T.ArrayType(T.LongType()))
    assert [tuple(r) for r in query.collect()] == [
        (None, None, None, None, None, None, None),
        (0, 0, 0, [], [], None, None),
        (3, 2, 2, ["β", "a"], [[2, None], None], 2, "β"),
        (1, 1, 1, ["b"], [[]], None, None),
    ]
    assert [tuple(r) for r in frame.select(F.size("payload.items")).collect()] == [(None,), (0,), (3,), (1,)]


def test_aggregate_and_filter_on_collection_lengths(frame: DataFrame) -> None:
    size = F.size("payload.items")
    assert frame.agg(F.sum(size).alias("total")).take(1)[0][0] == 4
    assert [r.id for r in frame.filter(size > 0).select("id").collect()] == [2, 3]
    assert frame.select(F.array_size(F.lit(None)).alias("n")).take(1)[0][0] is None


def test_array_expansion_defaults_star_and_with_column(frame: DataFrame) -> None:
    query = frame.select("id", F.explode("payload.items"))
    assert query.columns == ["id", "col"]
    assert [tuple(r) for r in query.collect()] == [(2, None), (2, 4), (2, 4), (3, 5)]
    expected = [(0, None), (1, None), (2, None), (2, 4), (2, 4), (3, 5)]
    outer = F.explode_outer("payload.items")
    projected = frame.select("*", outer.alias("item"))
    assert projected.columns == ["id", "payload", "item"]
    assert [tuple(r) for r in projected.select("id", "item").collect()] == expected
    assert [tuple(r) for r in frame.withColumn("item", outer).select("id", "item").collect()] == expected
    assert [r.id for r in frame.withColumn("id", outer).select("id").collect()] == [v for _, v in expected]
    assert query.limit(0).columns == query.columns
    assert query.distinct().count() == 3


def test_map_expansion_and_chained_array_generator(frame: DataFrame) -> None:
    mapping = F.col("payload")["by.name"]
    entries = F.explode(mapping)
    plain = frame.select("id", entries)
    assert plain.columns == ["id", "key", "value"]
    assert not plain.schema["key"].nullable
    assert [tuple(r) for r in plain.collect()] == [(2, "β", [2, None]), (2, "a", None), (3, "b", [])]
    pairs = frame.select("id", F.explode_outer(mapping).alias("k", "values"))
    assert pairs.schema["k"].nullable and pairs.schema["values"].nullable
    expanded = pairs.select("id", "k", F.explode_outer("values").alias("v"))
    assert [tuple(r) for r in expanded.collect()] == [
        (0, None, None),
        (1, None, None),
        (2, "β", 2),
        (2, "β", None),
        (2, "a", None),
        (3, "b", None),
    ]
    assert [r.col for r in frame.select(F.explode(F.map_keys(mapping))).collect()] == ["β", "a", "b"]
    assert frame.select(entries.alias("one", "two")).columns == ["one", "two"]
    assert frame.select(entries).columns == ["key", "value"]


def test_window_after_expansion_ranks_generated_rows(frame: DataFrame) -> None:
    number = F.row_number().over(Window.orderBy("id"))
    mixed = frame.select(number.alias("n"), F.explode("payload.items").alias("item"))
    assert [r.n for r in mixed.orderBy("n").collect()] == [1, 2, 3, 4]
    # Generated positions can be referenced by a window even when its select item comes first.
    by_position = F.row_number().over(Window.partitionBy("id").orderBy("offset"))
    rows = frame.select("id", by_position.alias("n"), F.posexplode_outer("payload.items").alias("offset", "v"))
    assert [tuple(r) for r in rows.orderBy("id", "n").collect()] == [
        (0, 1, None, None),
        (1, 1, None, None),
        (2, 1, 0, None),
        (2, 2, 1, 4),
        (2, 3, 2, 4),
        (3, 1, 0, 5),
    ]
    expanded = frame.select("id", F.explode("payload.items").alias("item"))
    assert [r.n for r in expanded.select(number.alias("n")).orderBy("n").collect()] == [1, 2, 3, 4]


def test_reject_invalid_collection_expressions_before_reading_rows(frame: DataFrame) -> None:
    with pytest.raises(TypeError):
        F.col("id").alias("x", "y")
    with pytest.raises(ValueError):
        F.explode("payload.items").alias("x", "x")
    with pytest.raises(ValueError):
        F.explode("payload.items").alias("x", "y", "z")
    for expr in [
        F.size("id"),
        F.map_keys("payload.items"),
        F.array_size("payload.`by.name`"),
        F.explode("id"),
        F.explode(F.lit(None)),
        F.explode("payload.items").alias("x", "y"),
        F.explode("payload.`by.name`").alias("only"),
        F.size(F.explode("payload.items")),
        F.explode(F.explode("payload.items")),
    ]:
        with pytest.raises(QueryError):
            frame.select(expr).limit(0).toArrow()
    with pytest.raises(QueryError):
        frame.select(F.explode("payload.items"), F.explode("payload.items").alias("other")).collect()


def test_skewed_single_list_streams_in_bounded_batches() -> None:
    count = 100_003
    data = pa.table({"items": pa.ListArray.from_arrays([0, count], pa.array(range(count))), "k": [7]})
    with Session(batch_size=257) as session:
        frame = session.createDataFrame(data).select("k", Q.explode("items").alias("item"))
        assert frame.take(2) == [{"k": 7, "item": 0}, {"k": 7, "item": 1}]
        seen = 0
        with frame.iter_batches() as batches:
            for batch in batches:
                assert 0 < batch.num_rows <= 257
                assert batch.column(1).equals(pa.array(range(seen, seen + batch.num_rows)))
                seen += batch.num_rows
        assert seen == count


@pytest.mark.parametrize("readers", [1, 4])
def test_filtered_parquet_expansion_and_distinct_count(tmp_path: Path, readers: int) -> None:
    path = tmp_path / "flat.parquet"
    pq.write_table(data(), path, row_group_size=2)
    with Session(batch_size=2, parquet_parallelism=readers) as session:
        frame = session.read.parquet(str(path)).filter(Q.col("id") > 1)
        query = frame.select(Q.explode(Q.col("payload")["items"]).alias("item"))
        assert query.collect() == [{"item": x} for x in [None, 4, 4, 5]]
        assert query.distinct().count() == 3


def test_position_defaults_map_order_and_chained_arrays(frame: DataFrame) -> None:
    array = frame.select(F.posexplode("payload.items"), "id")
    assert array.columns == ["pos", "col", "id"]
    assert array.schema["pos"].dataType == T.IntegerType() and not array.schema["pos"].nullable
    assert [tuple(r) for r in array.collect()] == [(0, None, 2), (1, 4, 2), (2, 4, 2), (0, 5, 3)]
    mapping = F.col("payload")["by.name"]
    assert frame.select(F.posexplode(mapping)).limit(0).columns == ["pos", "key", "value"]
    entries = frame.select("id", F.posexplode_outer(mapping).alias("p", "k", "v"))
    assert all(entries.schema[name].nullable for name in ["p", "k", "v"])
    assert [tuple(r) for r in entries.collect()] == [
        (0, None, None, None),
        (1, None, None, None),
        (2, 0, "β", [2, None]),
        (2, 1, "a", None),
        (3, 0, "b", []),
    ]
    assert [tuple(r) for r in entries.select("k", F.posexplode("v")).collect()] == [("β", 0, 2), ("β", 1, None)]


def test_inline_struct_children_and_outer_nulls() -> None:
    item = pa.struct(
        [pa.field("a", pa.int32(), nullable=False), ("b", pa.string()), ("c", pa.list_(pa.int64())), ("d", pa.bool_())]
    )
    values = pa.array([None, [], [None, {"a": 2, "b": "ok", "c": [1, None], "d": False}]], type=pa.list_(item))
    source = pa.table({"id": [0, 1, 2], "xs": values})
    with SparkSession.builder.create() as spark:
        df = spark.createDataFrame(source)
        inner = df.select(F.inline("xs"), "id")
        assert inner.columns == ["a", "b", "c", "d", "id"] and inner.schema["a"].nullable
        assert [tuple(r) for r in inner.collect()] == [(None, None, None, None, 2), (2, "ok", [1, None], False, 2)]
        out = df.select("*", F.inline_outer("xs").alias("n", "label", "items", "flag"))
        assert out.columns == ["id", "xs", "n", "label", "items", "flag"]
        assert [tuple(r) for r in out.select("id", "n").collect()] == [(0, None), (1, None), (2, None), (2, 2)]
        with pytest.raises(QueryError):
            df.select(F.inline("xs").alias("n")).limit(0).toArrow()
    with Session(batch_size=1) as session:
        core = session.createDataFrame(source)
        assert core.select(Q.inline_outer("xs")).select("a").collect() == [{"a": None}] * 3 + [{"a": 2}]
        assert core.select(Q.posexplode("xs")).select("pos").collect() == [{"pos": 0}, {"pos": 1}]


def test_invalid_position_and_inline_bindings(frame: DataFrame) -> None:
    with pytest.raises(ValueError):
        F.inline("xs").alias("v", "q", "v")
    with pytest.raises(ValueError):
        F.posexplode("xs").alias("v", "x", "z", "q")
    for expression in [
        F.inline("payload.items"),
        F.inline_outer("payload.`by.name`"),
        F.posexplode("payload.items").alias("v"),
    ]:
        with pytest.raises(QueryError):
            frame.select(expression).limit(0).toArrow()
    with pytest.raises(QueryError):
        frame.withColumn("x", F.posexplode("payload.items")).collect()
