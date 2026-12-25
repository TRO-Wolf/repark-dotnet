"""Exercise an installed Linux wheel at the supported Python and PyArrow floor."""

from __future__ import annotations

import argparse
import os
import sys
from decimal import Decimal
from importlib.metadata import distributions
from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import repark_dotnet


def check_native_binary(wheel: Path) -> None:
    # Different development wheels can share the same distribution version.
    # Compare in chunks so checking an upgrade does not buffer both executables.
    from repark_dotnet._transport import _host_command

    installed = Path(repark_dotnet.__file__).parent / "_bin" / "RePark.Cli"
    if (
        os.environ.get("REPARK_CLI")
        or os.environ.get("QENGINE_CLI")
        or not Path(_host_command()[0]).samefile(installed)
    ):
        raise AssertionError("Expected the installed native host")
    with ZipFile(wheel) as archive:
        matches = [name for name in archive.namelist() if name.endswith("repark_dotnet/_bin/RePark.Cli")]
        if len(matches) != 1:
            raise AssertionError("Expected exactly one native host in the wheel")
        with archive.open(matches[0]) as expected, installed.open("rb") as actual:
            while chunk := expected.read(1 << 20):
                if actual.read(len(chunk)) != chunk:
                    raise AssertionError("Installed host differs from the requested wheel")
            if actual.read(1):
                raise AssertionError("Installed host exceeds the requested wheel's host size")


def check_worker_recovery(orders: pa.Table) -> None:
    with repark_dotnet.Session(max_state_rows=1, reuse_worker=True) as session:
        session.createDataFrame(orders).createOrReplaceTempView("orders")
        query = session.sql("SELECT code FROM orders WHERE code LIKE 'a%'")
        before = query.profile()
        try:
            session.sql("SELECT code FROM orders ORDER BY code").collect()
        except repark_dotnet.QueryError as exc:
            if "maxStateRows" not in str(exc):
                raise
        else:
            raise AssertionError("Expected the sort to exceed the state limit")
        after = query.profile()
        if before["workerPid"] != after["workerPid"] or after["currentMemoryBytes"] or after["currentSpillBytes"]:
            raise AssertionError("Failed sort restarted the worker or retained state")
        if query.toArrow()["code"].to_pylist() != ["a"] * 4:
            raise AssertionError("Unexpected query result after the quota failure")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, help="Check the installed host against this exact wheel")
    args = parser.parse_args()
    if args.wheel:
        check_native_binary(args.wheel)

    if "repark_dotnet.spark.sql" in sys.modules or not {"ReparkSession", "sql", "stop"} <= set(dir(repark_dotnet)):
        raise AssertionError("The module SQL API should be discoverable without importing Spark")
    from repark_dotnet import ReparkSession, Session, sql, stop
    from repark_dotnet.spark.sql import SparkSession

    packages = {dist.metadata["Name"].lower(): dist.version for dist in distributions()}
    if (
        sys.version_info[:2] != (3, 10)
        or packages.get("pyarrow") != "18.0.0"
        or set(packages) != {"repark-dotnet", "pyarrow"}
    ):
        raise RuntimeError(
            f"Expected Python 3.10 with only repark-dotnet and PyArrow 18.0.0, found {sys.version} {packages}"
        )

    orders = pa.table(
        {
            "code": ["a", "b", "a", "a", "a"],
            "amount": pa.array([Decimal("1.23"), None, Decimal("-2.00"), None, Decimal("2.01")], pa.decimal128(9, 2)),
        }
    )
    check_worker_recovery(orders)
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
    if "repark_dotnet.iceberg" in sys.modules:
        raise AssertionError("Query-only sessions unexpectedly loaded Iceberg")
    print(f"Passed on Python {sys.version.split()[0]} with {packages}")


if __name__ == "__main__":
    main()
