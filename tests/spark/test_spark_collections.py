"""Spark collection reads against synthetic Arrow result streams."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import cast

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet._transport import BatchStream
from repark_dotnet.dataframe import DataFrame as NativeDataFrame
from repark_dotnet.spark.sql import DataFrame, Row, SparkSession
from repark_dotnet.spark.sql import types as T
from repark_dotnet.spark.sql.dataframe import _row_converter


class _ArrowSession:
    """Supply batches at the native execution boundary without creating a table."""

    def __init__(self, table: pa.Table) -> None:
        self.table = table

    def _execute(self, plan: object) -> BatchStream:
        return cast(BatchStream, self.table.to_reader(max_chunksize=1))

    def _analyze(self, plan: object) -> pa.Schema:
        return self.table.schema


def _result(table: pa.Table) -> DataFrame:
    native = NativeDataFrame(cast(Session, _ArrowSession(table)), {})
    return DataFrame(cast(SparkSession, None), native)


def test_collection_schema_descriptors_preserve_child_nullability_and_metadata() -> None:
    schema = pa.schema(
        [
            pa.field(
                "items",
                pa.list_(
                    pa.field(
                        "element",
                        pa.struct(
                            [pa.field("id", pa.int64(), False), pa.field("rates", pa.map_(pa.string(), pa.float32()))]
                        ),
                        False,
                    )
                ),
                False,
                {b"repark.spark": b'{"source":"synthetic"}'},
            ),
            pa.field("required_values", pa.map_(pa.string(), pa.field("value", pa.list_(pa.int32()), False))),
        ]
    )
    expected = T.StructType(
        [
            T.StructField(
                "items",
                T.ArrayType(
                    T.StructType(
                        [
                            T.StructField("id", T.LongType(), False),
                            T.StructField("rates", T.MapType(T.StringType(), T.FloatType())),
                        ]
                    ),
                    False,
                ),
                False,
                {"source": "synthetic"},
            ),
            T.StructField("required_values", T.MapType(T.StringType(), T.ArrayType(T.IntegerType()), False)),
        ]
    )
    frame = _result(pa.Table.from_batches([], schema=schema))
    assert frame.schema == expected
    assert frame.schema.jsonValue() == expected.jsonValue()
    assert frame.dtypes == [
        ("items", "array<struct<id:bigint,rates:map<string,float>>>"),
        ("required_values", "map<string,array<int>>"),
    ]
    assert expected["items"].dataType.jsonValue() == {
        "type": "array",
        "elementType": {
            "type": "struct",
            "fields": [
                {"name": "id", "type": "long", "nullable": False, "metadata": {}},
                {
                    "name": "rates",
                    "type": {"type": "map", "keyType": "string", "valueType": "float", "valueContainsNull": True},
                    "nullable": True,
                    "metadata": {},
                },
            ],
        },
        "containsNull": False,
    }
    assert frame.collect() == []


def test_collect_recurses_through_lists_maps_structs_and_timestamps() -> None:
    stamp = datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone(timedelta(hours=2)))
    scalar_list = pa.list_(pa.int64())
    details = pa.struct([("at", pa.timestamp("us", "+02:00")), ("groups", pa.map_(pa.string(), scalar_list))])
    schema = pa.schema(
        [
            ("numbers", scalar_list),
            ("items", pa.list_(details)),
            ("lookup", pa.map_(pa.string(), details)),
            ("nested", pa.struct([("items", pa.list_(pa.map_(pa.string(), pa.list_(details))))])),
        ]
    )
    detail = {"at": stamp, "groups": [("a", [1, None]), ("empty", []), ("null", None)]}
    table = pa.Table.from_pylist(
        [
            {"numbers": None, "items": None, "lookup": None, "nested": None},
            {"numbers": [], "items": [], "lookup": [], "nested": {"items": []}},
            {
                "numbers": [1, None, 2],
                "items": [None, detail, {"at": None, "groups": None}],
                "lookup": [("missing", None), ("present", detail)],
                "nested": {"items": [None, [("nested", [None, detail])], []]},
            },
        ],
        schema=schema,
    )
    frame = _result(table)
    converted = Row(at=datetime(2026, 1, 2, 1, 4, 5, 6), groups={"a": [1, None], "empty": [], "null": None})
    expected = [
        Row(numbers=None, items=None, lookup=None, nested=None),
        Row(numbers=[], items=[], lookup={}, nested=Row(items=[])),
        Row(
            numbers=[1, None, 2],
            items=[None, converted, Row(at=None, groups=None)],
            lookup={"missing": None, "present": converted},
            nested=Row(items=[None, {"nested": [None, converted]}, {}]),
        ),
    ]
    assert frame.collect() == expected
    assert list(frame.toLocalIterator()) == expected
    last = frame.collect()[-1]
    assert isinstance(last.items[1], Row)
    assert isinstance(last.lookup["present"], Row)
    assert last.asDict()["items"][1] is last.items[1]
    recursive = last.asDict(recursive=True)
    plain = {"at": datetime(2026, 1, 2, 1, 4, 5, 6), "groups": {"a": [1, None], "empty": [], "null": None}}
    assert recursive == {
        "numbers": [1, None, 2],
        "items": [None, plain, {"at": None, "groups": None}],
        "lookup": {"missing": None, "present": plain},
        "nested": {"items": [None, {"nested": [None, plain]}, {}]},
    }
    assert frame.toArrow().equals(table)
    assert isinstance(frame.toArrow()["lookup"][2].as_py(), list)
    assert frame._frame.toArrow().equals(table)


def test_map_struct_keys_become_hashable_rows() -> None:
    table = pa.table(
        {"values": pa.array([[({"id": 7}, "yes")]], type=pa.map_(pa.struct([("id", pa.int64())]), pa.string()))}
    )
    assert _result(table).collect() == [Row(values={Row(id=7): "yes"})]


@pytest.mark.parametrize("nested", [False, True])
def test_duplicate_map_keys_raise_without_changing_arrow_entries(nested: bool) -> None:
    dtype = pa.map_(pa.string(), pa.int64())
    value: object = [("same", 1), ("same", 2)]
    if nested:
        dtype = pa.list_(pa.struct([("values", dtype)]))
        value = [{"values": value}]
    table = pa.table({"values": pa.array([value], type=dtype)})
    frame = _result(table)
    with pytest.raises(ValueError, match="duplicate keys.*toArrow"):
        frame.collect()
    assert frame.toArrow().to_pylist() == table.to_pylist()
    assert frame._frame.collect() == table.to_pylist()


def test_map_null_and_unhashable_keys_are_explicit_conversion_errors() -> None:
    convert = _row_converter(pa.map_(pa.string(), pa.int64()))
    assert convert is not None
    with pytest.raises(ValueError, match="null keys.*toArrow"):
        convert([(None, 1)])
    table = pa.table({"values": pa.array([[([1, 2], "value")]], type=pa.map_(pa.list_(pa.int64()), pa.string()))})
    frame = _result(table)
    with pytest.raises(ValueError, match="hashable keys.*toArrow"):
        frame.collect()
    assert frame.toArrow().equals(table)


def test_collection_descriptors_support_creation_and_preserve_nullability() -> None:
    for dtype in (T.ArrayType(T.LongType()), T.MapType(T.StringType(), T.LongType())):
        schema = T.StructType([T.StructField("values", dtype)])
        assert T._from_arrow(T._to_arrow(schema)) == schema
    for dtype in (pa.list_(pa.int64()), pa.map_(pa.string(), pa.int64())):
        assert T._to_arrow(T._from_arrow(pa.schema([("values", dtype)]))).field("values").type.equals(dtype)
    assert T.ArrayType(T.LongType()) != T.ArrayType(T.LongType(), False)
    assert T.MapType(T.StringType(), T.LongType()) != T.MapType(T.StringType(), T.LongType(), False)
    with pytest.raises(TypeError, match="containsNull"):
        T.ArrayType(T.LongType(), cast(bool, 1))
    with pytest.raises(TypeError, match="valueContainsNull"):
        T.MapType(T.StringType(), T.LongType(), cast(bool, 1))
