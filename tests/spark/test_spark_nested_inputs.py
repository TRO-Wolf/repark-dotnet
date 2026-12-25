"""Typed nested creation uses only small, synthetic local input values."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast

import pyarrow as pa
import pytest
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import Row, SparkSession
from repark_dotnet.spark.sql import types as T


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    with SparkSession.builder.appName("synthetic-nested-input").create() as session:
        yield session


def _schema() -> T.StructType:
    detail = T.StructType(
        [
            T.StructField("id", T.LongType(), False, {"unit": "synthetic"}),
            T.StructField("rates", T.ArrayType(T.FloatType(), False)),
        ]
    )
    return T.StructType(
        [
            T.StructField("detail", detail),
            T.StructField("items", T.ArrayType(detail, False)),
            T.StructField("lookup", T.MapType(T.StringType(), T.ArrayType(detail), False)),
        ]
    )


def test_nested_struct_array_map_inputs_accept_tuples_dicts_and_rows(spark: SparkSession) -> None:
    schema = _schema()
    values = [
        (None, None, None),
        ({"id": 1, "rates": []}, [], {}),
        (Row(id=2, rates=(1.25,)), [(3, None)], {"group": [None, Row(4, [2.5])]}),
    ]
    frame = spark.createDataFrame(values, schema)
    assert frame.schema == schema
    assert frame.collect() == [
        Row(detail=None, items=None, lookup=None),
        Row(detail=Row(id=1, rates=[]), items=[], lookup={}),
        Row(
            detail=Row(id=2, rates=[1.25]),
            items=[Row(id=3, rates=None)],
            lookup={"group": [None, Row(id=4, rates=[2.5])]},
        ),
    ]
    assert frame.toArrow().schema == T._to_arrow(schema)
    mapped = spark.createDataFrame([{"detail": (5, []), "items": [], "lookup": [("empty", [])]}], schema)
    assert mapped.collect() == [Row(detail=Row(id=5, rates=[]), items=[], lookup={"empty": []})]


def test_nested_column_mapping_and_typed_empty_frame(spark: SparkSession) -> None:
    schema = _schema()
    frame = spark.createDataFrame({"detail": [(1, [])], "items": [[Row(2, None)]], "lookup": [{}]}, schema)
    assert frame.collect() == [Row(detail=Row(id=1, rates=[]), items=[Row(id=2, rates=None)], lookup={})]
    empty = spark.createDataFrame([], schema)
    assert empty.schema == schema
    assert empty.collect() == []


def test_nested_fields_preserve_existing_primitive_values(spark: SparkSession) -> None:
    detail = (
        T.StructType()
        .add("number", T.IntegerType(), False)
        .add("large", T.LongType())
        .add("measure", T.DoubleType())
        .add("active", T.BooleanType())
        .add("text", T.StringType())
        .add("payload", T.BinaryType())
        .add("day", T.DateType())
        .add("stamp", T.TimestampType())
        .add("local", T.TimestampNTZType())
        .add("amount", T.DecimalType(10, 2))
    )
    values = (
        1,
        2**40,
        1.25,
        True,
        "β",
        b"\x00\xff",
        date(2026, 1, 2),
        datetime(2026, 1, 2, 3, 4, 5),
        datetime(2026, 1, 2, 3, 4, 5),
        Decimal("12.30"),
    )
    frame = spark.createDataFrame([(values,)], T.StructType([T.StructField("detail", detail)]))
    assert frame.collect() == [Row(detail=Row._named(detail.names, values))]


@pytest.mark.parametrize("kind", ["table", "batch", "reader"])
def test_nested_explicit_arrow_inputs_preserve_schema(spark: SparkSession, kind: str) -> None:
    schema = T._to_arrow(_schema())
    table = pa.Table.from_pylist(
        [{"detail": None, "items": [], "lookup": [("group", [None, {"id": 7, "rates": []}])]}], schema=schema
    )
    data = table if kind == "table" else table.to_batches()[0] if kind == "batch" else table.to_reader()
    frame = spark.createDataFrame(data)
    assert frame.schema == _schema()
    assert frame.collect() == [Row(detail=None, items=[], lookup={"group": [None, Row(id=7, rates=[])]})]
    assert frame.toArrow().schema == schema


@pytest.mark.parametrize(
    ("values", "path"),
    [
        (({"id": None}, [], {}), "detail.id"),
        ((None, [None], {}), "items[]"),
        ((None, [(1, [None])], {}), "items[].rates[]"),
        ((None, [], {"group": None}), "lookup[value]"),
        ((None, [], {"group": [(None, [])]}), "lookup[value][].id"),
    ],
)
@pytest.mark.parametrize("kind", ["rows", "table", "reader"])
def test_nested_nullability_is_checked_recursively(
    spark: SparkSession, values: tuple[object, ...], path: str, kind: str
) -> None:
    schema = _schema()
    if kind == "rows":
        with pytest.raises(ValueError, match="Nonnullable") as error:
            spark.createDataFrame([values], schema)
    else:
        arrow_schema = T._to_arrow(schema)
        table = pa.Table.from_arrays(
            [pa.array([value], type=field.type) for value, field in zip(values, arrow_schema)], schema=arrow_schema
        )
        with pytest.raises(ValueError, match="Nonnullable") as error:
            spark.createDataFrame(table if kind == "table" else table.to_reader())
    assert path in str(error.value)
    assert not spark._session._sources


def test_null_parent_does_not_require_hidden_struct_children(spark: SparkSession) -> None:
    child = T.StructType([T.StructField("required", T.LongType(), False)])
    schema = T.StructType([T.StructField("parent", child), T.StructField("array", T.ArrayType(child))])
    assert spark.createDataFrame([(None, [None])], schema).collect() == [Row(parent=None, array=[None])]


def test_arrow_target_nullability_ignores_children_of_null_parents(spark: SparkSession) -> None:
    source = pa.table({"parent": pa.array([None, {"required": 1}], type=pa.struct([pa.field("required", pa.int64())]))})
    target = T.StructType([T.StructField("parent", T.StructType([T.StructField("required", T.LongType(), False)]))])
    frame = spark.createDataFrame(source, target)
    assert frame.collect() == [Row(parent=None), Row(parent=Row(required=1))]
    assert frame.schema == target


def test_arrow_validation_respects_slices_and_hidden_null_parent_values(spark: SparkSession) -> None:
    required = pa.field("required", pa.int64(), False)
    parent = pa.StructArray.from_arrays(
        [pa.array([None, None, 7], type=pa.int64())], fields=[required], mask=pa.array([False, True, False])
    )
    array = pa.ListArray.from_arrays(
        pa.array([0, 1, 2, 3]),
        pa.array([None, None, 7], type=pa.int64()),
        type=pa.list_(pa.field("element", pa.int64(), False)),
        mask=pa.array([False, True, False]),
    )
    mapping = pa.MapArray.from_arrays(
        pa.array([0, 2, 4, 5]),
        pa.array(["duplicate", "duplicate", "hidden", "hidden", "ok"]),
        pa.array([None, None, None, None, 7], type=pa.int64()),
        type=pa.map_(pa.string(), pa.field("value", pa.int64(), False)),
        mask=pa.array([False, True, False]),
    )
    table = pa.table({"parent": parent, "array": array, "mapping": mapping}).slice(1, 2)
    assert spark.createDataFrame(table.to_reader()).collect() == [
        Row(parent=None, array=None, mapping=None),
        Row(parent=Row(required=7), array=[7], mapping={"ok": 7}),
    ]
    with pytest.raises(ValueError, match="duplicate keys"):
        spark.createDataFrame(pa.table({"mapping": mapping}).slice(0, 1))


def test_arrow_map_input_rejects_duplicate_nan_keys(spark: SparkSession) -> None:
    mapping = pa.array([[(float("nan"), 1), (float("nan"), 2)]], type=pa.map_(pa.float64(), pa.int64()))
    with pytest.raises(ValueError, match="duplicate keys"):
        spark.createDataFrame(pa.table({"mapping": mapping}))


@pytest.mark.parametrize("values", [[(None, 1)], [("same", 1), ("same", 2)]])
def test_map_input_rejects_null_and_duplicate_keys(spark: SparkSession, values: list[tuple[object, int]]) -> None:
    schema = T.StructType([T.StructField("values", T.ArrayType(T.MapType(T.StringType(), T.LongType())))])
    with pytest.raises(ValueError, match="(null|duplicate) keys"):
        spark.createDataFrame([([values],)], schema)
    assert not spark._session._sources


def test_arrow_map_input_rejects_duplicate_keys_in_readers(spark: SparkSession) -> None:
    table = pa.table({"values": pa.array([[("same", 1), ("same", 2)]], type=pa.map_(pa.string(), pa.int64()))})
    with pytest.raises(ValueError, match="duplicate keys"):
        spark.createDataFrame(table.to_reader())
    assert not spark._session._sources


@pytest.mark.parametrize(
    ("key", "arrow_key"),
    [
        (T.StructType([T.StructField("id", T.LongType())]), pa.struct([("id", pa.int64())])),
        (T.ArrayType(T.LongType()), pa.list_(pa.int64())),
        (T.MapType(T.StringType(), T.LongType()), pa.map_(pa.string(), pa.int64())),
    ],
)
def test_creation_rejects_nested_map_key_types(spark: SparkSession, key: T.DataType, arrow_key: pa.DataType) -> None:
    schema = T.StructType([T.StructField("values", T.MapType(key, T.LongType()))])
    with pytest.raises(TypeError, match="primitive map keys"):
        spark.createDataFrame([], schema)
    arrow_schema = pa.schema([("values", pa.map_(arrow_key, pa.int64()))])
    with pytest.raises(TypeError, match="primitive map keys"):
        spark.createDataFrame(pa.Table.from_batches([], schema=arrow_schema))


def test_nested_inputs_keep_unrelated_creation_rejections(spark: SparkSession) -> None:
    with pytest.raises(TypeError, match="unsupported"):
        spark.createDataFrame([(1.25,)], T.StructType([T.StructField("value", T.FloatType())]))
    with pytest.raises(NotImplementedError, match="verification"):
        spark.createDataFrame([], _schema(), verifySchema=False)
    with pytest.raises(ValueError, match="Every struct"):
        spark.createDataFrame([((1,), [], {})], _schema())
    with pytest.raises(TypeError, match="containsNull"):
        T.ArrayType(T.LongType(), cast(bool, 1))


def test_nested_writer_v2_create_and_dynamic_overwrite_readback(spark: SparkSession, tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["synthetic"])
    catalog.create_namespace("synthetic")
    spark.register_catalog("local", catalog)
    detail = T.StructType([T.StructField("label", T.StringType()), T.StructField("count", T.LongType(), False)])
    schema = T.StructType(
        [
            T.StructField("id", T.LongType(), False),
            T.StructField("bucket", T.StringType(), False),
            T.StructField("detail", detail),
            T.StructField("items", T.ArrayType(detail)),
            T.StructField("lookup", T.MapType(T.StringType(), detail)),
        ]
    )
    initial = spark.createDataFrame(
        [
            {"id": 1, "bucket": "a", "detail": None, "items": None, "lookup": None},
            {"id": 2, "bucket": "b", "detail": Row("kept", 2), "items": [], "lookup": {}},
            {
                "id": 3,
                "bucket": "a",
                "detail": ("old", 3),
                "items": [None, Row("old", 4)],
                "lookup": {"missing": None, "value": {"label": "old", "count": 5}},
            },
        ],
        schema,
    )
    table = "local.synthetic.nested_values"
    initial.writeTo(table).using("iceberg").partitionedBy("bucket").create()
    pinned = spark.table(table)
    assert pinned.orderBy("id").collect() == initial.orderBy("id").collect()
    replacement = spark.createDataFrame(
        [
            Row(id=10, bucket="a", detail=None, items=[], lookup={}),
            Row(
                id=11,
                bucket="a",
                detail=Row("new", 11),
                items=[None, {"label": None, "count": 12}],
                lookup={"new": Row("new", 13), "null": None},
            ),
        ],
        schema,
    )
    replacement.writeTo(table).overwritePartitions()
    assert spark.table(table).orderBy("id").collect() == [
        initial.orderBy("id").collect()[1],
        *replacement.orderBy("id").collect(),
    ]
    assert pinned.orderBy("id").collect() == initial.orderBy("id").collect()
