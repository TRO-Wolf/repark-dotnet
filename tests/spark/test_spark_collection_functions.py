"""Collection access uses small synthetic Arrow values and native execution only."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from typing import cast

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as core
from repark_dotnet.spark.sql import Row, SparkSession
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql import types as T


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    with SparkSession.builder.appName("synthetic-collection-access").create() as session:
        yield session


def test_collection_expression_builders_preserve_key_semantics_and_wrappers() -> None:
    for functions in (core, F):
        source = functions.col("items")
        expected = {"op": "getItem", "arg": {"col": "items"}, "key": {"lit": "a.b"}}
        assert source["a.b"]._expr == expected
        assert source.getItem("a.b")._expr == expected
        assert source[functions.col("key")]._expr["key"] == {"col": "key"}
        assert functions.get("items", "index")._expr == {"op": "get", "arg": {"col": "items"}, "key": {"col": "index"}}
        assert functions.get("items", 0)._expr["key"] == {"lit": 0}
        assert functions.element_at("items", "key")._expr["key"] == {"lit": "key"}
        assert functions.element_at("items", functions.col("key"))._expr["key"] == {"col": "key"}
        assert functions.try_element_at("items", "key")._expr["key"] == {"col": "key"}
        assert functions.try_element_at("items", functions.lit("key"))._expr["key"] == {"lit": "key"}
        assert source.getField("a.b")._expr == {"op": "getField", "arg": {"col": "items"}, "field": "a.b"}
    for expression in (
        F.col("items")[0],
        F.col("items").getItem(F.col("index")),
        F.get("items", 0),
        F.element_at("items", 1),
        F.try_element_at("items", F.lit(1)),
    ):
        assert isinstance(expression, F.Column)
        assert isinstance(expression.alias("renamed"), F.Column)
        assert isinstance(expression.getField("child"), F.Column)
        assert isinstance(expression[0], F.Column)


def test_collection_functions_resolve_spark_dotted_columns() -> None:
    child = {"op": "getField", "arg": {"col": "payload"}, "field": "items"}
    index = {"op": "getField", "arg": {"col": "payload"}, "field": "index"}
    assert F.get("payload.items", "payload.index")._expr == {"op": "get", "arg": child, "key": index}
    assert F.element_at("payload.items", F.col("payload.index"))._expr["key"] == index
    assert F.try_element_at("payload.items", "payload.index")._expr["key"] == index
    assert F.get("`payload.items`", 0)._expr["arg"] == {"col": "payload.items"}


@pytest.mark.parametrize("key", [slice(0, 1), [0], (0,), {"key": 0}, object()])
def test_collection_indexing_rejects_unsupported_literal_shapes(key: object) -> None:
    for functions in (core, F):
        with pytest.raises(TypeError, match="Unsupported literal type"):
            functions.col("items")[cast(core.Scalar, key)]
        with pytest.raises(TypeError, match="Unsupported literal type"):
            functions.col("items").getItem(cast(core.Scalar, key))


@pytest.mark.parametrize("index", [True, False, 1.5, None, [1], slice(0, 1)])
def test_get_rejects_noninteger_literal_indices(index: object) -> None:
    for functions in (core, F):
        with pytest.raises(TypeError, match="integer, column name or Column"):
            functions.get("items", cast(int, index))


@pytest.mark.parametrize("key", [1, True, None, 1.5, [1]])
def test_try_element_at_requires_column_or_name_for_extraction(key: object) -> None:
    for functions in (core, F):
        with pytest.raises(TypeError, match="Column or a column name"):
            functions.try_element_at("items", cast(core.Column, key))


def test_collection_columns_remain_noniterable() -> None:
    for functions in (core, F):
        with pytest.raises(TypeError, match="not iterable"):
            iter(functions.col("items"))


def test_array_getitem_get_and_signed_element_access(spark: SparkSession) -> None:
    schema = T.StructType(
        [
            T.StructField("items", T.ArrayType(T.IntegerType())),
            T.StructField("zero", T.IntegerType()),
            T.StructField("one", T.IntegerType()),
        ]
    )
    frame = spark.createDataFrame([([10, None, 30], 2, -1), ([40], 0, 1), ([], None, None), (None, 0, 1)], schema)
    result = frame.select(
        F.col("items")[F.col("zero")].alias("bracket"),
        F.col("items").getItem(F.col("zero")).alias("item"),
        F.get("items", "zero").alias("get"),
        F.element_at("items", F.col("one")).alias("element"),
        F.try_element_at("items", "one").alias("try"),
    )
    assert result.collect() == [
        Row(30, 30, 30, 30, 30),
        Row(40, 40, 40, 40, 40),
        Row(*([None] * 5)),
        Row(*([None] * 5)),
    ]
    assert result.toArrow().schema.types == [pa.int32()] * 5
    assert frame.limit(1).select(F.col("items")[0], F.element_at("items", -3)).collect() == [(10, 10)]
    assert frame.limit(1).select(F.col("items")[1], F.try_element_at("items", F.lit(2))).collect() == [(None, None)]


def test_get_and_try_element_at_return_null_outside_array_bounds(spark: SparkSession) -> None:
    schema = T.StructType([T.StructField("items", T.ArrayType(T.LongType()))])
    frame = spark.createDataFrame([([10],), ([],), (None,)], schema)
    for index in (-(2**63), -2, -1, 1, 2, 2**63 - 1):
        assert frame.select(F.get("items", index).alias("value")).collect() == [(None,), (None,), (None,)]
    for index in (-(2**63), -2, 2, 2**63 - 1):
        assert frame.select(F.try_element_at("items", F.lit(index)).alias("value")).collect() == [
            (None,),
            (None,),
            (None,),
        ]


@pytest.mark.parametrize("operation", ["getitem", "getItem", "element_at", "try_element_at"])
def test_strict_array_bounds_and_one_based_zero_fail(spark: SparkSession, operation: str) -> None:
    frame = spark.createDataFrame([([10],)], T.StructType([T.StructField("items", T.ArrayType(T.LongType()))]))
    indices = [0] if operation == "try_element_at" else [-1, 1] if operation in ("getitem", "getItem") else [0, -2, 2]
    for index in indices:
        expression = (
            F.col("items")[index]
            if operation == "getitem"
            else F.col("items").getItem(index)
            if operation == "getItem"
            else F.element_at("items", index)
            if operation == "element_at"
            else F.try_element_at("items", F.lit(index))
        )
        with pytest.raises(QueryError):
            frame.select(expression.alias("value")).collect()


def test_map_keys_are_literal_or_dynamic_and_missing_keys_return_null(spark: SparkSession) -> None:
    schema = T.StructType(
        [T.StructField("items", T.MapType(T.StringType(), T.LongType())), T.StructField("key", T.StringType())]
    )
    frame = spark.createDataFrame(
        [({"key": 10, "a.b": 20}, "a.b"), ({}, "key"), (None, "key"), ({"key": 40}, None)], schema
    )
    assert frame.select(
        F.col("items")["key"],
        F.col("items").getItem("a.b"),
        F.col("items")[F.col("key")],
        F.element_at("items", "key"),
        F.try_element_at("items", "key"),
        F.try_element_at("items", F.lit("key")).alias("literal_try"),
    ).collect() == [(10, 20, 20, 10, 20, 10), (None,) * 6, (None,) * 6, (40, None, None, 40, None, 40)]


def test_struct_getitem_keeps_exact_dots_and_parent_nulls(spark: SparkSession) -> None:
    schema = T.StructType(
        [
            T.StructField(
                "payload", T.StructType([T.StructField("a.b", T.LongType()), T.StructField("a", T.StringType())])
            ),
            T.StructField("payload.a.b", T.LongType()),
            T.StructField("key", T.StringType()),
        ]
    )
    frame = spark.createDataFrame([((10, "kept"), 20, "a.b"), (None, 30, "a.b")], schema)
    assert frame.select(
        F.col("payload")["a.b"].alias("bracket"),
        F.col("payload").getItem("a.b").alias("item"),
        F.col("payload").getField("a.b").alias("field"),
        F.col("payload.`a.b`").alias("path"),
        F.col("`payload.a.b`").alias("literal"),
    ).collect() == [(10, 10, 10, 10, 20), (None, None, None, None, 30)]
    with pytest.raises(QueryError):
        frame.select(F.col("payload")[F.col("key")]).collect()


def test_boolean_map_keys_remain_valid_literals(spark: SparkSession) -> None:
    schema = T.StructType([T.StructField("items", T.MapType(T.BooleanType(), T.LongType()))])
    frame = spark.createDataFrame([({True: 10, False: 20},), ({},), (None,)], schema)
    assert frame.select(
        F.col("items")[True],
        F.element_at("items", False),
        F.try_element_at("items", F.lit(True)),
    ).collect() == [(10, 20, 10), (None,) * 3, (None,) * 3]


@pytest.mark.parametrize(
    ("dtype", "value"),
    [
        (pa.decimal128(12, 2), Decimal("12.30")),
        (pa.date32(), date(2026, 12, 7)),
        (pa.timestamp("us", "UTC"), datetime.fromisoformat("2026-12-07T01:02:03+00:00")),
        (pa.binary(), b"\x00\xff"),
        (pa.list_(pa.int32()), [1, None]),
        (pa.map_(pa.string(), pa.int64()), [("a", 1)]),
        (pa.struct([("a.b", pa.int64())]), {"a.b": 7}),
    ],
)
def test_native_collection_results_preserve_arrow_value_types(dtype: pa.DataType, value: object) -> None:
    table = pa.table(
        {
            "items": pa.array([[value, None], None, []], pa.list_(dtype)),
            "mapping": pa.array([[("chosen", value), ("null", None)], None, []], pa.map_(pa.string(), dtype)),
            "index": [0, None, None],
        }
    )
    with Session(batch_size=1) as session:
        frame = session.createDataFrame(table)
        result = frame.select(
            core.col("items")[core.col("index")].alias("item"),
            core.get("items", "index").alias("get"),
            core.element_at("items", core.col("index") + 1).alias("element"),
            core.try_element_at("items", core.col("index") + 1).alias("try"),
            core.col("mapping")["chosen"].alias("map_item"),
            core.element_at("mapping", "chosen").alias("map_element"),
            core.try_element_at("mapping", core.lit("chosen")).alias("map_try"),
            core.col("mapping")["null"].alias("map_null"),
        ).toArrow()
        result.validate(full=True)
        assert result.schema.types == [dtype] * 8
        expected = pa.array([value, None, None], dtype).to_pylist()
        assert result.to_pydict() == {
            **dict.fromkeys(["item", "get", "element", "try", "map_item", "map_element", "map_try"], expected),
            "map_null": [None, None, None],
        }


def test_collection_access_rejects_invalid_source_and_key_types(spark: SparkSession) -> None:
    frame = spark.createDataFrame(
        [([10], {"a": 1}, 1)],
        T.StructType(
            [
                T.StructField("items", T.ArrayType(T.LongType())),
                T.StructField("mapping", T.MapType(T.StringType(), T.LongType())),
                T.StructField("scalar", T.LongType()),
            ]
        ),
    )
    for expression in (
        F.col("items")[True],
        F.col("items")[1.5],
        F.col("items")["a"],
        F.get("items", F.lit(True)),
        F.get("mapping", 0),
        F.element_at("scalar", 1),
        F.try_element_at("scalar", F.lit(1)),
        F.col("mapping")[F.col("items")],
    ):
        with pytest.raises(QueryError):
            frame.select(expression.alias("invalid")).collect()
