"""Exercise an installed Linux wheel at the supported Python and PyArrow floor."""

from __future__ import annotations

import sys
from decimal import Decimal
from importlib.metadata import distributions

import pyarrow as pa
from qengine import Session
from qengine.spark.sql import SparkSession


def main() -> None:
    packages = {dist.metadata["Name"].lower(): dist.version for dist in distributions()}
    if (
        sys.version_info[:2] != (3, 10)
        or packages.get("pyarrow") != "18.0.0"
        or set(packages) != {"qengine", "pyarrow"}
    ):
        raise RuntimeError(f"Expected Python 3.10 with only QEngine and PyArrow 18.0.0, found {sys.version} {packages}")

    orders = pa.table(
        {
            "code": ["a", "b", "a", "a", "a"],
            "amount": pa.array([Decimal("1.23"), None, Decimal("-2.00"), None, Decimal("2.01")], pa.decimal128(9, 2)),
        }
    )
    query = """
        SELECT code, SUM(amount * 2) AS doubled, AVG(amount) AS mean, COUNT(*) AS n
        FROM orders WHERE code = 'a' GROUP BY code
    """
    expected = [{"code": "a", "doubled": Decimal("2.48"), "mean": Decimal("0.413333"), "n": 4}]
    with Session() as session:
        session.createDataFrame(orders).createOrReplaceTempView("orders")
        frame = session.sql(query)
        reference = frame.toArrow()
        if reference.to_pylist() != expected or frame.profile()["workerGc"]["allocatedBytes"] <= 0:
            raise AssertionError("Unexpected native decimal result or missing worker diagnostics")

    spark = SparkSession.builder.create()
    try:
        spark.createDataFrame(orders).createOrReplaceTempView("orders")
        actual = spark.sql(query)
        if not actual.toArrow().equals(reference) or [row.asDict() for row in actual.collect()] != expected:
            raise AssertionError("Spark and native results differ")
    finally:
        spark.stop()
    if SparkSession.getActiveSession() is not None:
        raise AssertionError("Stopped session is still active")
    print(f"Passed on Python {sys.version.split()[0]} with {packages}")


if __name__ == "__main__":
    main()
