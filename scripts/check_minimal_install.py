"""Exercise an installed Linux wheel at the supported Python and PyArrow floor."""

from __future__ import annotations

import sys
from decimal import Decimal
from importlib.metadata import distributions

import pyarrow as pa
import qengine


def main() -> None:
    if "qengine.spark.sql" in sys.modules or not {"ReparkSession", "sql", "stop"} <= set(dir(qengine)):
        raise AssertionError("The module SQL API should be discoverable without importing Spark")
    from qengine import ReparkSession, Session, sql, stop
    from qengine.spark.sql import SparkSession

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

    spark = ReparkSession.builder.create()
    try:
        spark.createDataFrame(orders).createOrReplaceTempView("orders")
        actual = sql(query)
        if actual.sparkSession is not spark or not actual.to_arrow().equals(reference):
            raise AssertionError("Module SQL did not reuse the active session and view")
        if not actual.toArrow().equals(reference) or [row.asDict() for row in actual.collect()] != expected:
            raise AssertionError("Spark and native results differ")
    finally:
        spark.stop()
    try:
        if sql("SELECT 5 / 2 AS q").collect()[0].q != 2.5:
            raise AssertionError("Unexpected source-free SQL result")
    finally:
        stop()
    if SparkSession.getActiveSession() is not None or SparkSession.getDefaultSession() is not None:
        raise AssertionError("Stopped session is still active")
    if "qengine.iceberg" in sys.modules:
        raise AssertionError("Query-only sessions unexpectedly loaded Iceberg")
    print(f"Passed on Python {sys.version.split()[0]} with {packages}")


if __name__ == "__main__":
    main()
