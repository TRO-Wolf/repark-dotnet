"""Compare generated Parquet and source-free queries in Classic Spark and the native Python API."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from compare import assert_result
from fixtures import ORDER_QUERIES, order_fixture
from repark_dotnet.spark.sql import SparkSession

if TYPE_CHECKING:
    from classic import ClassicFixture


@pytest.mark.parametrize("case", ORDER_QUERIES)
def test_generated_orders(spark: ClassicFixture, case: str) -> None:
    classic, directory, _ = spark
    path = str(order_fixture(directory / case))
    classic.read.parquet(path).createOrReplaceTempView("orders")
    try:
        expected = classic.sql(ORDER_QUERIES[case])
        with SparkSession.builder.create() as native:
            native.read.parquet(path).createOrReplaceTempView("orders")
            actual = native.sql(ORDER_QUERIES[case])
            assert_result(
                expected.schema.jsonValue(),
                expected.collect(),
                actual.schema.jsonValue(),
                actual.collect(),
            )
    finally:
        classic.catalog.dropTempView("orders")


@pytest.mark.parametrize(
    "query",
    [
        pytest.param("SELECT 5 / 2 AS q", id="division"),
        pytest.param("SELECT COUNT(*) AS n", id="count"),
        pytest.param("SELECT 1 AS n WHERE false", id="filtered"),
        pytest.param(
            "SELECT 0.0010 AS a, +.125 AS b, -000.000 AS c, 20. AS d, 0003.01 AS e",
            id="decimal-literals",
        ),
        pytest.param(
            "SELECT 9223372036854775808 AS wide, -9223372036854775808 AS low, "
            "12345678901234567890123456789012345678 AS biggest",
            id="numeric-boundaries",
        ),
        pytest.param(
            "SELECT 0.1 + 0.2 = 0.3 AS exact, 1.2 + 1 AS n, CAST(2.675 AS DECIMAL(4,2)) AS rounded, "
            "CAST(1.2 AS INT) AS i",
            id="decimal-arithmetic",
        ),
        pytest.param(
            "SELECT 1.0 / 3 AS a, 5 / 2.0 AS b, 1.20 / 3.00 AS c, TRY_DIVIDE(1.2, 0) AS d, CAST(NULL "
            "AS DECIMAL(5,2)) / 1.2 AS e",
            id="decimal-division",
        ),
        pytest.param(
            "SELECT 1e2 + 0.5 AS a, 1.5D * 2.0 AS b, 1.2 = 1.2d AS c, 1.2 IN (1.2D, 2.0) AS d, 1.01e3BD AS e",
            id="decimal-double",
        ),
        pytest.param(
            "SELECT 1.2 BETWEEN 1 AND 2 AS a, 1.2 BETWEEN 1.0 AND 2.0 AS b, 1 BETWEEN 1.0 AND 2 AS c, "
            "1.2 BETWEEN 1234567890 AND 2.0 AS d, 1.2 BETWEEN CAST(1 AS INT) AND 2.0 AS e, "
            "1.2 NOT BETWEEN 1 AND 2.0 AS f, 1.2 BETWEEN 1 AND 2.0D AS g",
            id="decimal-between",
        ),
    ],
)
def test_source_free_select(spark: ClassicFixture, query: str) -> None:
    from repark_dotnet import sql

    classic, _, _ = spark
    expected = classic.sql(query)
    schema = expected.schema.jsonValue()
    rows = expected.collect()
    with SparkSession.builder.create() as native:
        for actual in (native.sql(query), sql(query)):
            assert_result(schema, rows, actual.schema.jsonValue(), actual.collect())


@pytest.mark.parametrize(
    ("expression", "spark_code", "native_code"),
    [
        pytest.param("1.2 / -0.00", "DIVIDE_BY_ZERO", "division_by_zero", id="division-by-zero"),
        pytest.param("CAST(9223372036854775808 AS BIGINT)", "CAST_OVERFLOW", "numeric_overflow", id="cast-overflow"),
        pytest.param(
            "99999999999999999999999999999999999999. + 1.",
            "NUMERIC_VALUE_OUT_OF_RANGE",
            "numeric_overflow",
            id="decimal-overflow",
        ),
    ],
)
def test_decimal_failure(spark: ClassicFixture, expression: str, spark_code: str, native_code: str) -> None:
    from pyspark.errors import ArithmeticException as SparkArithmeticError
    from repark_dotnet import QueryError, sql

    classic, _, _ = spark
    query = f"SELECT {expression} AS n"
    with pytest.raises(SparkArithmeticError) as expected:
        classic.sql(query).collect()
    # Spark 4.3 appends a subcondition to NUMERIC_VALUE_OUT_OF_RANGE.
    assert str(expected.value).split("]", 1)[0].split(".", 1)[0] == f"[{spark_code}"
    with SparkSession.builder.create() as native:
        for execute in (native.sql, sql):
            with pytest.raises(QueryError) as actual:
                execute(query).collect()
            assert actual.value.code == native_code


@pytest.mark.parametrize(
    ("query", "counter", "expected_rows"),
    [
        pytest.param(
            "SELECT region, SUM(amount * (1 - rate)) AS net, "
            "SUM(amount * (1 - rate) * (1 + tax)) AS gross "
            "FROM invoices WHERE keep_row > 0 GROUP BY region",
            "reusedDecimalRows",
            7,
            id="products",
        ),
        pytest.param(
            "SELECT account, COUNT(*) AS n FROM (SELECT DISTINCT account, item FROM invoices) AS d GROUP BY account",
            "typedDistinctCountRows",
            8,
            id="distinct",
        ),
    ],
)
def test_invoice_aggregates(spark: ClassicFixture, query: str, counter: str, expected_rows: int) -> None:
    from decimal import Decimal

    import pyarrow as pa
    import pyarrow.parquet as pq
    from repark_dotnet import sql

    classic, directory, _ = spark
    path = directory / f"invoice-{counter}.parquet"
    data = pa.table(
        {
            "region": ["east", "east", "west", "east", "west", "west", "east", "west"],
            "amount": pa.array([21, -5, 2, None, 9, 11, 8, 6], pa.decimal128(12, 2)),
            "rate": pa.array([Decimal("0.07"), None, Decimal("0.22"), 0] * 2, pa.decimal128(6, 2)),
            "tax": pa.array([Decimal("0.05"), 0, None, 0] * 2, pa.decimal128(6, 2)),
            "keep_row": [1, 1, 1, 1, 0, 1, 1, 1],
            "account": pa.array([1, 1, 1, 2, 2, 2, 3, 1], pa.int32()),
            "item": pa.array([7, 8, 7, 12, 12, 13, 4, 8], pa.int64()),
        }
    )
    pq.write_table(data, path)
    classic.read.parquet(str(path)).createOrReplaceTempView("invoices")
    try:
        expected = classic.sql(query)
        with SparkSession.builder.create() as native:
            native.read_parquet(path).create_or_replace_temp_view("invoices")
            actual = sql(query)
            assert_result(
                expected.schema.jsonValue(),
                expected.collect(),
                actual.schema.jsonValue(),
                actual.collect(),
            )
            assert actual.profile()[counter] == expected_rows
    finally:
        classic.catalog.dropTempView("invoices")
