"""Compare generated Parquet and source-free queries in Classic Spark and the native Python API."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from compare import assert_result
from fixtures import ORDER_QUERIES, order_fixture
from qengine.spark.sql import SparkSession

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
    ],
)
def test_source_free_select(spark: ClassicFixture, query: str) -> None:
    from qengine import sql

    classic, _, _ = spark
    expected = classic.sql(query)
    with SparkSession.builder.create():
        actual = sql(query)
        assert_result(
            expected.schema.jsonValue(),
            expected.collect(),
            actual.schema.jsonValue(),
            actual.collect(),
        )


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
    from qengine import sql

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
