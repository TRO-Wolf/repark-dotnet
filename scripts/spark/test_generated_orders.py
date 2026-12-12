"""Exercise the same six generated Parquet queries in Classic Spark and the native Python API."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from compare import assert_result
from fixtures import order_fixture
from qengine.spark.sql import SparkSession

if TYPE_CHECKING:
    from classic import ClassicFixture

QUERIES = {
    "positive": "SELECT customer_id, amount FROM orders WHERE amount > 0",
    "missing": "SELECT customer_id, amount FROM orders WHERE customer_id IS NULL OR amount IS NULL",
    "credits": "SELECT customer_id AS account, -amount AS credit FROM orders WHERE amount < 0",
    "totals": "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id",
    "counts": "SELECT customer_id, COUNT(*) AS n, COUNT(amount) AS known FROM orders GROUP BY customer_id",
    "distinct": "SELECT DISTINCT customer_id, amount FROM orders",
}


@pytest.mark.parametrize("case", QUERIES)
def test_generated_orders(spark: ClassicFixture, case: str) -> None:
    classic, directory, _ = spark
    path = str(order_fixture(directory / case))
    classic.read.parquet(path).createOrReplaceTempView("orders")
    try:
        expected = classic.sql(QUERIES[case])
        with SparkSession.builder.create() as native:
            native.read.parquet(path).createOrReplaceTempView("orders")
            actual = native.sql(QUERIES[case])
            assert_result(
                expected.schema.jsonValue(),
                expected.collect(),
                actual.schema.jsonValue(),
                actual.collect(),
            )
    finally:
        classic.catalog.dropTempView("orders")
