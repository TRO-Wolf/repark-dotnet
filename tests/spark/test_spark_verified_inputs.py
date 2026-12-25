"""Declared Python input values are verified before any Arrow coercion or write."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import Row, SparkSession
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql import types as T


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    with SparkSession.builder.appName("synthetic-verified-input").create() as session:
        yield session


def _assert_unstaged(spark: SparkSession) -> None:
    assert not spark._session._sources
    assert list(Path(spark._session._temp.name).iterdir()) == []


@pytest.mark.parametrize("kind", ["tuple", "row", "mapping", "columns"])
@pytest.mark.parametrize("schema_kind", ["ddl", "struct", "arrow"])
@pytest.mark.parametrize("value", [12.9, -3.8])
def test_fractional_integer_inputs_fail_before_staging(
    spark: SparkSession, kind: str, schema_kind: str, value: float
) -> None:
    schema = T.StructType([T.StructField("amount", T.IntegerType())])
    target = "amount int" if schema_kind == "ddl" else T._to_arrow(schema) if schema_kind == "arrow" else schema
    with pytest.raises(TypeError, match="amount.*int32.*float"):
        if kind == "tuple":
            spark.createDataFrame([(1,), (value,)], target)
        elif kind == "row":
            spark.createDataFrame([Row(amount=1), Row(amount=value)], target)
        elif kind == "mapping":
            spark.createDataFrame([{"amount": 1}, {"amount": value}], target)
        else:
            spark.createDataFrame({"amount": iter([1, value])}, target)
    _assert_unstaged(spark)


@pytest.mark.parametrize(
    ("dtype", "value", "error"),
    [
        (T.LongType(), 12.9, TypeError),
        (T.IntegerType(), True, TypeError),
        (T.LongType(), False, TypeError),
        (T.BooleanType(), 1, TypeError),
        (T.DoubleType(), 1, TypeError),
        (T.DoubleType(), True, TypeError),
        (T.IntegerType(), -(2**31) - 1, ValueError),
        (T.IntegerType(), 2**31, ValueError),
        (T.LongType(), -(2**63) - 1, ValueError),
        (T.LongType(), 2**63, ValueError),
        (T.DecimalType(5, 2), 12, TypeError),
        (T.DecimalType(5, 2), 12.3, TypeError),
        (T.DecimalType(5, 2), Decimal("1.234"), ValueError),
        (T.DecimalType(5, 2), Decimal("1000"), ValueError),
        (T.DecimalType(5, 2), Decimal("NaN"), ValueError),
        (T.DecimalType(5, 2), Decimal("Infinity"), ValueError),
        (T.StringType(), b"text", TypeError),
        (T.StringType(), 12, TypeError),
        (T.BinaryType(), "text", TypeError),
        (T.DateType(), datetime(2026, 1, 2, 3, 4, 5), TypeError),
        (T.DateType(), "2026-01-02", TypeError),
        (T.TimestampType(), date(2026, 1, 2), TypeError),
        (T.TimestampNTZType(), date(2026, 1, 2), TypeError),
    ],
)
@pytest.mark.parametrize("kind", ["rows", "columns"])
def test_declared_scalar_types_and_bounds(
    spark: SparkSession, dtype: T.DataType, value: object, error: type[Exception], kind: str
) -> None:
    schema = T.StructType([T.StructField("value", dtype)])
    with pytest.raises(error, match="value"):
        if kind == "rows":
            spark.createDataFrame([(value,)], schema)
        else:
            spark.createDataFrame({"value": [value]}, schema)
    _assert_unstaged(spark)


@pytest.mark.parametrize(
    ("dtype", "value", "path", "error"),
    [
        (T.ArrayType(T.IntegerType()), [1.9], "value[]", TypeError),
        (T.StructType().add("amount", T.LongType()), Row(amount=-3.8), "value.amount", TypeError),
        (T.StructType().add("amount", T.LongType()), {"amount": True}, "value.amount", TypeError),
        (T.MapType(T.IntegerType(), T.StringType()), [(1.9, "bad")], "value[key]", TypeError),
        (T.MapType(T.StringType(), T.LongType()), {"bad": -3.8}, "value[value]", TypeError),
        (T.ArrayType(T.DecimalType(5, 2)), [Decimal("1.234")], "value[]", ValueError),
        (T.ArrayType(T.FloatType()), [1e39], "value[]", ValueError),
        (T.ArrayType(T.FloatType()), [-1e39], "value[]", ValueError),
        (T.ArrayType(T.IntegerType(), False), [None], "value[]", ValueError),
        (T.StructType().add("required", T.LongType(), False), {}, "value.required", ValueError),
        (T.MapType(T.StringType(), T.LongType(), False), {"bad": None}, "value[value]", ValueError),
    ],
)
def test_nested_scalar_verification_has_field_paths(
    spark: SparkSession, dtype: T.DataType, value: object, path: str, error: type[Exception]
) -> None:
    schema = T.StructType([T.StructField("value", dtype)])
    with pytest.raises(error) as failure:
        spark.createDataFrame([(value,)], schema)
    assert path in str(failure.value)
    _assert_unstaged(spark)


def test_exact_values_and_supported_timestamp_microseconds_survive(spark: SparkSession) -> None:
    schema = (
        T.StructType()
        .add("small", T.IntegerType(), False)
        .add("large", T.LongType(), False)
        .add("active", T.BooleanType())
        .add("measure", T.DoubleType())
        .add("text", T.StringType())
        .add("payload", T.BinaryType())
        .add("day", T.DateType())
        .add("stamp", T.TimestampType())
        .add("local", T.TimestampNTZType())
        .add("amount", T.DecimalType(38, 2))
    )
    stamp = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone(timedelta(hours=3)))
    amount = Decimal("9" * 36 + ".9900")
    with localcontext() as context:
        context.prec = 2  # Verification must not round via the ambient decimal context.
        frame = spark.createDataFrame(
            [
                (-(2**31), -(2**63), True, 1.25, "β", bytearray(b"\x00\xff"), date(2026, 1, 2), stamp, stamp, amount),
                (2**31 - 1, 2**63 - 1, False, float("inf"), None, None, None, None, None, Decimal("0.000")),
            ],
            schema,
        )
    values = frame.toArrow().to_pylist()
    assert values[0] == {
        "small": -(2**31),
        "large": -(2**63),
        "active": True,
        "measure": 1.25,
        "text": "β",
        "payload": b"\x00\xff",
        "day": date(2026, 1, 2),
        "stamp": stamp.astimezone(timezone.utc),
        "local": stamp.replace(tzinfo=None),
        "amount": amount,
    }
    assert values[1]["small"] == 2**31 - 1 and values[1]["large"] == 2**63 - 1
    assert values[1]["amount"] == Decimal("0.00")


def test_nested_float32_bounds_and_explicit_infinities_survive(spark: SparkSession) -> None:
    limit = float.fromhex("0x1.fffffep127")
    values = [limit, -limit, 1.25, float("inf"), float("-inf")]
    schema = T.StructType([T.StructField("values", T.ArrayType(T.FloatType()))])
    assert spark.createDataFrame([(values,)], schema).collect() == [Row(values=values)]


def test_exact_decimal_rescaling_preserves_bounds_exponents_and_zero(spark: SparkSession) -> None:
    values = [Decimal("-999.99"), Decimal("999.9900"), Decimal("1E+2"), Decimal("0E+1000")]
    frame = spark.createDataFrame({"value": values}, "value decimal(5,2)")
    assert frame.collect() == [Row(value=value) for value in values]


@pytest.mark.parametrize("kind", ["table", "batch", "columns", "chunked_columns"])
def test_arrow_inputs_keep_the_separate_safe_cast_contract(spark: SparkSession, kind: str) -> None:
    def create(value: float) -> list[Row]:
        array = pa.array([value], type=pa.float64())
        if kind == "columns":
            return spark.createDataFrame({"value": array}, "value int").collect()
        if kind == "chunked_columns":
            return spark.createDataFrame({"value": pa.chunked_array([array])}, "value int").collect()
        table = pa.table({"value": array})
        return spark.createDataFrame(table if kind == "table" else table.to_batches()[0], "value int").collect()

    assert create(1.0) == [Row(value=1)]
    with pytest.raises(pa.ArrowInvalid, match="truncated"):
        create(1.9)


def test_intended_numeric_conversion_remains_an_explicit_cast(spark: SparkSession) -> None:
    frame = spark.createDataFrame([(12.9,), (-3.8,)], "amount double")
    assert frame.select(F.col("amount").cast("int")).collect() == [Row(amount=12), Row(amount=-3)]


def _inventory(root: Path) -> dict[str, str | None]:
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
        for path in root.rglob("*")
    }


def test_rejected_public_iceberg_create_and_append_have_no_mutation(spark: SparkSession, tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["synthetic"])
    catalog.create_namespace("synthetic")
    spark.register_catalog("local", catalog)
    spark.createDataFrame([(1, 12)], "id bigint, amount int").writeTo("local.synthetic.existing").create()
    before_head = catalog.inspect("synthetic.existing")
    before_files = _inventory(tmp_path)
    stage_root = Path(spark._session._temp.name)
    before_stages = _inventory(stage_root)
    before_sources = dict(spark._session._sources)
    with pytest.raises(TypeError, match="amount"):
        spark.createDataFrame([(1, 12.9), (2, -3.8)], "id bigint, amount int").writeTo(
            "local.synthetic.rejected"
        ).using("iceberg").create()
    with pytest.raises(TypeError, match="amount"):
        spark.createDataFrame([Row(id=2, amount=-3.8)], "id bigint, amount int").writeTo(
            "local.synthetic.existing"
        ).append()
    assert not catalog.table_exists("synthetic.rejected")
    assert catalog.inspect("synthetic.existing") == before_head
    assert _inventory(tmp_path) == before_files
    assert _inventory(stage_root) == before_stages
    assert spark._session._sources == before_sources
    assert spark.table("local.synthetic.existing").collect() == [Row(id=1, amount=12)]
