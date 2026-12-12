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
