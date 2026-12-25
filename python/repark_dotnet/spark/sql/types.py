"""Spark-shaped type declarations for native Arrow-backed frames."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import overload

import pyarrow as pa


class DataType:
    """A Spark-shaped type descriptor."""

    _spark_name = ""
    _physical: pa.DataType | None = None

    def simpleString(self) -> str:
        return self._spark_name

    def jsonValue(self) -> str | dict[str, object]:
        return _JSON_NAMES.get(type(self), self.simpleString())

    def __repr__(self) -> str:
        return f"{type(self).__name__}()"

    def __eq__(self, other: object) -> bool:
        return type(self) is type(other)


class ByteType(DataType):
    _spark_name, _physical = "tinyint", pa.int8()


class ShortType(DataType):
    _spark_name, _physical = "smallint", pa.int16()


class IntegerType(DataType):
    _spark_name, _physical = "int", pa.int32()


class LongType(DataType):
    _spark_name, _physical = "bigint", pa.int64()


class FloatType(DataType):
    _spark_name, _physical = "float", pa.float32()


class DoubleType(DataType):
    _spark_name, _physical = "double", pa.float64()


class BooleanType(DataType):
    _spark_name, _physical = "boolean", pa.bool_()


class StringType(DataType):
    _spark_name, _physical = "string", pa.string()


class BinaryType(DataType):
    _spark_name, _physical = "binary", pa.binary()


class DateType(DataType):
    _spark_name, _physical = "date", pa.date32()


class TimestampType(DataType):
    _spark_name, _physical = "timestamp", pa.timestamp("us", "UTC")


class TimestampNTZType(DataType):
    _spark_name, _physical = "timestamp_ntz", pa.timestamp("us")


@dataclass(frozen=True)
class DecimalType(DataType):
    precision: int = 10
    scale: int = 0

    def __post_init__(self) -> None:
        if (
            type(self.precision) is not int
            or type(self.scale) is not int
            or not 1 <= self.precision <= 38
            or not 0 <= self.scale <= self.precision
        ):
            raise ValueError("DecimalType requires 1 <= precision <= 38 and 0 <= scale <= precision")

    # Decimal uses a per-instance Arrow type, while the scalar types hold constants.
    @property
    def _physical(self) -> pa.DataType:  # type: ignore[override]
        return pa.decimal128(self.precision, self.scale)

    def simpleString(self) -> str:
        return f"decimal({self.precision},{self.scale})"


@dataclass(frozen=True)
class ArrayType(DataType):
    elementType: DataType
    containsNull: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.elementType, DataType) or type(self.containsNull) is not bool:
            raise TypeError("ArrayType requires a DataType and a boolean containsNull flag")

    def simpleString(self) -> str:
        return f"array<{self.elementType.simpleString()}>"

    def jsonValue(self) -> dict[str, object]:
        return {"type": "array", "elementType": self.elementType.jsonValue(), "containsNull": self.containsNull}


@dataclass(frozen=True)
class MapType(DataType):
    keyType: DataType
    valueType: DataType
    valueContainsNull: bool = True

    def __post_init__(self) -> None:
        if (
            not isinstance(self.keyType, DataType)
            or not isinstance(self.valueType, DataType)
            or type(self.valueContainsNull) is not bool
        ):
            raise TypeError("MapType requires key/value DataTypes and a boolean valueContainsNull flag")

    def simpleString(self) -> str:
        return f"map<{self.keyType.simpleString()},{self.valueType.simpleString()}>"

    def jsonValue(self) -> dict[str, object]:
        return {
            "type": "map",
            "keyType": self.keyType.jsonValue(),
            "valueType": self.valueType.jsonValue(),
            "valueContainsNull": self.valueContainsNull,
        }


@dataclass
class StructField:
    name: str
    dataType: DataType
    nullable: bool = True
    metadata: dict[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError("StructField requires a nonempty name")
        if not isinstance(self.dataType, DataType) or type(self.nullable) is not bool:
            raise TypeError("StructField requires a DataType and a boolean nullable flag")
        if not isinstance(self.metadata, dict):
            raise TypeError("StructField metadata must be a dict")

    def simpleString(self) -> str:
        return f"{self.name}:{self.dataType.simpleString()}"

    def jsonValue(self) -> dict[str, object]:
        return {
            "name": self.name,
            "type": self.dataType.jsonValue(),
            "nullable": self.nullable,
            "metadata": dict(self.metadata),
        }


class StructType(DataType):
    def __init__(self, fields: Iterable[StructField] | None = None) -> None:
        self.fields = [] if fields is None else list(fields)
        if not all(isinstance(item, StructField) for item in self.fields):
            raise TypeError("StructType fields must be StructField instances")

    @property
    def names(self) -> list[str]:
        return self.fieldNames()

    def fieldNames(self) -> list[str]:
        return [item.name for item in self.fields]

    @overload
    def __getitem__(self, index: int | str) -> StructField: ...

    @overload
    def __getitem__(self, index: slice) -> StructType: ...

    def __getitem__(self, index: int | str | slice) -> StructField | StructType:
        if isinstance(index, str):
            for item in self.fields:
                if item.name == index:
                    return item
            raise KeyError(index)
        if isinstance(index, slice):
            return StructType(self.fields[index])
        return self.fields[index]

    def __iter__(self) -> Iterator[StructField]:
        return iter(self.fields)

    def __len__(self) -> int:
        return len(self.fields)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, StructType) and self.fields == other.fields

    def __repr__(self) -> str:
        return f"StructType({self.fields!r})"

    def add(
        self,
        field: StructField | str,
        data_type: DataType | str | None = None,
        nullable: bool = True,
        metadata: dict[str, object] | None = None,
    ) -> StructType:
        if isinstance(field, str):
            if isinstance(data_type, str):
                data_type = _parse_type(data_type)
            if data_type is None:
                raise TypeError("StructField requires a DataType and a boolean nullable flag")
            field = StructField(field, data_type, nullable, {} if metadata is None else metadata)
        elif not isinstance(field, StructField) or data_type is not None or metadata is not None:
            raise TypeError("add expects a StructField or a name and data type")
        self.fields.append(field)
        return self

    def simpleString(self) -> str:
        return "struct<" + ",".join(item.simpleString() for item in self.fields) + ">"

    def jsonValue(self) -> dict[str, object]:
        return {"type": "struct", "fields": [item.jsonValue() for item in self.fields]}

    def json(self) -> str:
        return json.dumps(self.jsonValue(), separators=(",", ":"), sort_keys=True)


_TYPES = (
    ByteType,
    ShortType,
    IntegerType,
    LongType,
    FloatType,
    DoubleType,
    BooleanType,
    StringType,
    BinaryType,
    DateType,
    TimestampType,
    TimestampNTZType,
)
_NATIVE_TYPES = (
    IntegerType,
    LongType,
    DoubleType,
    BooleanType,
    StringType,
    BinaryType,
    DateType,
    TimestampType,
    TimestampNTZType,
    DecimalType,
)
_NUMERIC_TYPES = (IntegerType, LongType, DoubleType, DecimalType)
_JSON_NAMES = {ByteType: "byte", ShortType: "short", IntegerType: "integer", LongType: "long"}
_NAMES = {dtype._spark_name: dtype for dtype in _TYPES}
_NAMES.update(byte=ByteType, short=ShortType, integer=IntegerType, long=LongType, bool=BooleanType)
_TYPE_TOKEN = r"[A-Za-z_]+(?:\s*\(\s*\d+\s*(?:,\s*\d+\s*)?\))?"
_FIELD = re.compile(
    rf"\s*(`(?:[^`]|\x60\x60)+`|[A-Za-z_]\w*)\s*(?::\s*|\s+)({_TYPE_TOKEN})(?:\s+(NOT\s+NULL))?\s*", re.IGNORECASE
)


def _parse_type(value: str) -> DataType:
    value = value.strip().lower()
    if value in _NAMES:
        return _NAMES[value]()
    if value == "decimal":
        return DecimalType()
    match = re.fullmatch(r"decimal\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)", value)
    if match:
        return DecimalType(int(match[1]), int(match[2] or 0))
    raise ValueError(f"Unsupported SQL type {value!r}")


def _parse_schema(ddl: str) -> StructType:
    remaining = ddl.strip()
    fields = []
    while remaining:
        match = _FIELD.match(remaining)
        if not match:
            raise ValueError("Expected schema DDL such as 'id BIGINT, label STRING'")
        name, dtype, required = match.groups()
        if name.startswith("`"):
            name = name[1:-1].replace("``", "`")
        fields.append(StructField(name, _parse_type(dtype), required is None))
        remaining = remaining[match.end() :]
        if remaining:
            if not remaining.startswith(",") or not remaining[1:].strip():
                raise ValueError("Expected a comma followed by another field in schema DDL")
            remaining = remaining[1:]
    if not fields:
        raise ValueError("Schema DDL must contain at least one field")
    return StructType(fields)


def _to_arrow(schema: str | StructType) -> pa.Schema:
    if isinstance(schema, str):
        schema = _parse_schema(schema)
    if not isinstance(schema, StructType):
        raise TypeError("Schema requires StructType or SQL field declarations")
    return pa.schema(_to_arrow_fields(schema, nested=False))


def _to_arrow_fields(schema: StructType, *, nested: bool) -> list[pa.Field]:
    if not schema.fields or len(set(schema.names)) != len(schema):
        raise ValueError("Native schemas require at least one uniquely named field")
    return [
        pa.field(
            item.name,
            _to_arrow_type(item.dataType, nested=nested),
            item.nullable,
            {b"repark.spark": json.dumps(item.metadata).encode()} if item.metadata else None,
        )
        for item in schema
    ]


def _to_arrow_type(dtype: DataType, *, nested: bool) -> pa.DataType:
    if isinstance(dtype, StructType):
        return pa.struct(_to_arrow_fields(dtype, nested=True))
    if isinstance(dtype, ArrayType):
        return pa.list_(pa.field("element", _to_arrow_type(dtype.elementType, nested=True), dtype.containsNull))
    if isinstance(dtype, MapType):
        if isinstance(dtype.keyType, (StructType, ArrayType, MapType)):
            raise TypeError("Native map creation requires primitive map keys")
        return pa.map_(
            _to_arrow_type(dtype.keyType, nested=True),
            pa.field("value", _to_arrow_type(dtype.valueType, nested=True), dtype.valueContainsNull),
        )
    if type(dtype) not in _NATIVE_TYPES and not (nested and isinstance(dtype, FloatType)):
        raise TypeError("Schema contains a type unsupported by the native engine")
    assert dtype._physical is not None
    return dtype._physical


_BY_PHYSICAL = {dtype._physical: dtype for dtype in _NATIVE_TYPES if dtype is not DecimalType}


def _from_arrow_field(item: pa.Field, *, read_schema: bool, nested: bool = False) -> StructField:
    arrow_type = item.type
    dtype: DataType
    if pa.types.is_struct(arrow_type):
        fields = [_from_arrow_field(child, read_schema=read_schema, nested=True) for child in arrow_type]
        dtype = StructType(fields)
        if not read_schema and (not fields or len(set(dtype.names)) != len(fields)):
            raise ValueError("Native schemas require at least one uniquely named field")
    elif pa.types.is_list(arrow_type):
        element = _from_arrow_field(arrow_type.value_field, read_schema=read_schema, nested=True)
        dtype = ArrayType(element.dataType, element.nullable)
    elif pa.types.is_map(arrow_type):
        if not read_schema and pa.types.is_nested(arrow_type.key_type):
            raise TypeError("Native map creation requires primitive map keys")
        key = _from_arrow_field(arrow_type.key_field, read_schema=read_schema, nested=True)
        value = _from_arrow_field(arrow_type.item_field, read_schema=read_schema, nested=True)
        dtype = MapType(key.dataType, value.dataType, value.nullable)
    elif (read_schema or nested) and pa.types.is_float32(arrow_type):
        dtype = FloatType()
    elif pa.types.is_decimal128(arrow_type):
        dtype = DecimalType(arrow_type.precision, arrow_type.scale)
    elif pa.types.is_timestamp(arrow_type) and arrow_type.unit in ("us", "ns"):
        dtype = TimestampType() if arrow_type.tz is not None else TimestampNTZType()
    elif pa.types.is_fixed_size_binary(arrow_type):
        dtype = BinaryType()
    elif arrow_type in _BY_PHYSICAL:
        dtype = _BY_PHYSICAL[arrow_type]()
    else:
        raise TypeError(f"Unsupported Arrow field {item.name!r} of type {arrow_type}")
    raw_meta = item.metadata or {}
    metadata = json.loads(raw_meta.get(b"repark.spark") or raw_meta.get(b"qengine.spark", "{}"))
    return StructField(item.name, dtype, item.nullable, metadata)


def _from_arrow(schema: pa.Schema, *, read_schema: bool = False) -> StructType:
    return StructType(_from_arrow_field(item, read_schema=read_schema) for item in schema)


__all__ = [
    "DataType",
    "ByteType",
    "ShortType",
    "IntegerType",
    "LongType",
    "FloatType",
    "DoubleType",
    "BooleanType",
    "StringType",
    "BinaryType",
    "DateType",
    "TimestampType",
    "TimestampNTZType",
    "DecimalType",
    "ArrayType",
    "MapType",
    "StructField",
    "StructType",
]
