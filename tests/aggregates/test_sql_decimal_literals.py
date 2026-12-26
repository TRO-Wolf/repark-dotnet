"""SELECT numeric semantics across the native, PySpark-style and Repark entry points."""

from __future__ import annotations

from decimal import Decimal

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, ReparkSession, Session, sql, stop
from repark_dotnet.spark.sql import SparkSession


def test_exact_literals_and_quotients_share_schema_through_both_apis() -> None:
    query = """SELECT 0.1 + 0.2 AS exact, -.125 AS small, +0.0010 AS scaled, 1.0 / 3 AS q,
               1.25e0 AS approximate, 1.25D + 0.5 AS mixed, 1.20 / NULL AS missing,
               CAST(2.675 AS DECIMAL(4, 2)) AS rounded, 1.0 + CAST(1 AS INT) AS widened"""
    with Session() as session:
        expected = session.sql(query).toArrow()
    assert expected.schema.types == [
        pa.decimal128(2, 1),
        pa.decimal128(3, 3),
        pa.decimal128(4, 4),
        pa.decimal128(7, 6),
        pa.float64(),
        pa.float64(),
        pa.decimal128(9, 6),
        pa.decimal128(4, 2),
        pa.decimal128(12, 1),
    ]
    assert [field.nullable for field in expected.schema] == [
        False,
        False,
        False,
        True,
        False,
        False,
        True,
        False,
        False,
    ]
    assert expected.to_pylist() == [
        {
            "exact": Decimal("0.3"),
            "small": Decimal("-0.125"),
            "scaled": Decimal("0.0010"),
            "q": Decimal("0.333333"),
            "approximate": 1.25,
            "mixed": 1.75,
            "missing": None,
            "rounded": Decimal("2.68"),
            "widened": Decimal("2.0"),
        }
    ]
    try:
        implicit = sql(query)
        assert implicit.to_arrow().equals(expected)
        assert ReparkSession.builder.get_or_create() is implicit.sparkSession
        assert SparkSession.builder.getOrCreate().sql(query).toArrow().equals(expected)
    finally:
        stop()


def test_mixed_numeric_columns_and_decimal_membership() -> None:
    with Session() as session:
        data = pa.table({"d": pa.array([1, 2, None], pa.decimal128(10, 2)), "x": [1.25, 1.5, None]})
        session.createDataFrame(data).createOrReplaceTempView("numbers")
        frame = session.sql("""SELECT d + 0.25 AS exact, x + 0.25 AS approx, d * 1.5D AS product,
                             d IN (1.0, 2.0D) AS member FROM numbers WHERE x >= 1.25""")
        result = frame.toArrow()
        assert result.schema.types == [pa.decimal128(11, 2), pa.float64(), pa.float64(), pa.bool_()]
        assert result.to_pylist() == [
            {"exact": Decimal("1.25"), "approx": 1.5, "product": 1.5, "member": True},
            {"exact": Decimal("2.25"), "approx": 1.75, "product": 3.0, "member": True},
        ]


@pytest.mark.parametrize(
    ("expression", "code"),
    [
        ("9" * 39, "invalid_query"),
        ("0." + "0" * 38 + "1", "invalid_query"),
        ("1.2e999", "invalid_query"),
        ("1.2e+", "invalid_query"),
        ("1.5e99f", "invalid_query"),
        ("1.0bad", "invalid_query"),
        ("1.2 / -0.00", "division_by_zero"),
        ("CAST(9223372036854775808 AS BIGINT)", "numeric_overflow"),
        ("9" * 38 + ". + 1.", "numeric_overflow"),
    ],
)
def test_sql_numeric_failures_leave_worker_usable(expression: str, code: str) -> None:
    with Session(reuse_worker=True) as session:
        with pytest.raises(QueryError) as failure:
            session.sql(f"SELECT {expression} AS value").collect()
        assert failure.value.code == code
        assert session.sql("SELECT TRY_DIVIDE(1.2, 0) AS q").collect() == [{"q": None}]
