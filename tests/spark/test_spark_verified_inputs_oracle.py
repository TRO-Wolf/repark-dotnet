"""Small optional Classic Spark oracle for verified scalar inputs."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark", reason="Install pyspark==4.3.0 for the verified-input oracle")
from pyspark.sql import SparkSession as ClassicSparkSession
from pyspark.sql import types as P
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import types as T


@pytest.fixture(scope="module")
def engines(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[ClassicSparkSession, SparkSession]]:
    warehouse: Path = tmp_path_factory.mktemp("verified-input-spark")
    classic = (
        ClassicSparkSession.builder.master("local[1]")
        .appName("synthetic-verified-input-oracle")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.caseSensitive", "true")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .getOrCreate()
    )
    try:
        with SparkSession.builder.appName("synthetic-verified-input-oracle").create() as native:
            yield classic, native
    finally:
        classic.stop()


@pytest.mark.parametrize(
    ("dtype", "value", "error"),
    [
        (T.IntegerType(), 12.9, TypeError),
        (T.LongType(), -3.8, TypeError),
        (T.IntegerType(), True, TypeError),
        (T.BooleanType(), 1, TypeError),
        (T.DoubleType(), 1, TypeError),
        (T.IntegerType(), 2**31, ValueError),
        (T.LongType(), -(2**63) - 1, ValueError),
        (T.DecimalType(5, 2), 1.23, TypeError),
        (T.TimestampType(), date(2026, 1, 2), TypeError),
        (T.ArrayType(T.IntegerType()), [1.9], TypeError),
        (T.StructType().add("amount", T.IntegerType()), (1.9,), TypeError),
        (T.MapType(T.IntegerType(), T.StringType()), {1.9: "bad"}, TypeError),
        (T.MapType(T.StringType(), T.IntegerType()), {"bad": 1.9}, TypeError),
        (T.ArrayType(T.IntegerType(), False), [None], ValueError),
    ],
)
def test_classic_and_native_reject_original_invalid_values(
    engines: tuple[ClassicSparkSession, SparkSession], dtype: T.DataType, value: object, error: type[Exception]
) -> None:
    classic, native = engines
    schema = T.StructType([T.StructField("value", dtype)])
    with pytest.raises(error):
        classic.createDataFrame([(value,)], P.StructType.fromJson(schema.jsonValue()), verifySchema=True)
    with pytest.raises(error):
        native.createDataFrame([(value,)], schema, verifySchema=True)
    assert not native._session._sources


def test_classic_and_native_preserve_boundaries_decimal_and_timestamp_microseconds(
    engines: tuple[ClassicSparkSession, SparkSession],
) -> None:
    classic, native = engines
    schema = (
        T.StructType()
        .add("small", T.IntegerType())
        .add("large", T.LongType())
        .add("amount", T.DecimalType(5, 2))
        .add("stamp", T.TimestampType())
        .add("local", T.TimestampNTZType())
    )
    stamp = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone(timedelta(hours=3)))
    rows = [(-(2**31), 2**63 - 1, Decimal("12.300"), stamp, stamp)]
    reference = classic.createDataFrame(rows, P.StructType.fromJson(schema.jsonValue())).collect()[0]
    actual = native.createDataFrame(rows, schema).collect()[0]
    # Classic collects TimestampType in the Python driver's local timezone.
    # Compare the same instant in UTC, keeping TimestampNTZ as wall-clock time.
    assert reference.stamp.astimezone(timezone.utc) == stamp.astimezone(timezone.utc)
    assert actual.stamp == stamp.astimezone(timezone.utc).replace(tzinfo=None)
    assert actual.local == reference.local == stamp.replace(tzinfo=None)
    assert tuple(actual)[:3] == tuple(reference)[:3]


def test_native_requires_explicit_date_extraction_and_exact_decimal_scale(
    engines: tuple[ClassicSparkSession, SparkSession],
) -> None:
    classic, native = engines
    stamp = datetime(2026, 1, 2, 3, 4, 5)
    assert classic.createDataFrame([(stamp,)], "value date").collect()[0].value == stamp.date()
    assert classic.createDataFrame([(Decimal("1.234"),)], "value decimal(5,2)").collect()[0].value == Decimal("1.23")
    with pytest.raises(TypeError):
        native.createDataFrame([(stamp,)], "value date")
    with pytest.raises(ValueError, match="scale"):
        native.createDataFrame([(Decimal("1.234"),)], "value decimal(5,2)")
