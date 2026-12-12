"""Exercise the same six generated Parquet queries in Classic Spark and the native Python API."""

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
