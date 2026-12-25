"""Check and time a selective semi join over identical Parquet inputs, one engine per process."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import subprocess
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq

Result = tuple[int, int]
Query = Callable[[], Result]
SQL = "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts LEFT SEMI JOIN eligible USING (id)"
ENGINES = ("repark_dotnet", "repark", "duckdb", "polars", "spark")


def inputs(root: Path, rows: int) -> tuple[Path, Path, Result]:
    # Every qualifying key appears twice on the right. Nulls and unused payload
    # columns catch accidental null matching, multiplicative joins and wide scans.
    facts, eligible = root / "facts.parquet", root / "eligible.parquet"
    width = 12_000
    with pq.ParquetWriter(facts, pa.schema([("id", pa.int64()), ("amount", pa.int64())])) as writer:
        for start in range(0, rows, width):
            size = min(rows - start, width)
            keys = pa.array([None if i % 3 == 2 else i for i in range(size)], pa.int64())
            writer.write_table(
                pa.table({"id": keys, "amount": pa.array(range(start + 1, start + size + 1), pa.int64())})
            )
    ids = [*range(0, width, 3)] * 2 + [None]
    pq.write_table(pa.table({"id": ids, "payload": ["unused"] * len(ids)}), eligible)
    matches = (rows + 2) // 3
    return facts, eligible, (matches, matches * (3 * matches - 1) // 2)


@contextmanager
def engine(
    name: str, facts: str, eligible: str, *, one_shot: bool = False, parquet_parallelism: int = 1
) -> Iterator[Query]:
    if name == "duckdb":
        import duckdb

        with duckdb.connect(config={"threads": 1}) as con:

            def duck() -> Result:
                con.read_parquet(facts).create_view("facts", replace=True)
                con.read_parquet(eligible).create_view("eligible", replace=True)
                # Drain the aggregate before the next action replaces the views on this connection.
                ((n, total),) = con.execute(SQL.replace("LEFT SEMI", "SEMI")).fetchall()
                return n, total

            yield duck
    elif name == "polars":
        import polars as pl

        if pl.thread_pool_size() != 1:
            raise RuntimeError("Launch with POLARS_MAX_THREADS=1")

        def polars() -> Result:
            matched = pl.scan_parquet(facts).join(pl.scan_parquet(eligible), on="id", how="semi")
            n, total = matched.select(pl.len(), pl.col("amount").sum()).collect().row(0)
            return n, total

        yield polars
    elif name == "repark_dotnet":
        from repark_dotnet import Session

        with Session(reuse_worker=False if one_shot else None, parquet_parallelism=parquet_parallelism) as session:

            def native() -> Result:
                session.read.parquet(facts).createOrReplaceTempView("facts")
                session.read.parquet(eligible).createOrReplaceTempView("eligible")
                (row,) = session.sql(SQL).collect()
                return row["n"], row["total"]

            yield native
    elif name == "repark":
        from repark.spark import ReparkSession

        repark = (
            ReparkSession.builder.appName("semi").config("datafusion.execution.target_partitions", "1").getOrCreate()
        )
        try:

            def repark_query() -> Result:
                repark.read.parquet(facts).createOrReplaceTempView("facts")
                repark.read.parquet(eligible).createOrReplaceTempView("eligible")
                (row,) = repark.sql(SQL).toArrow().to_pylist()
                return row["n"], row["total"]

            yield repark_query
        finally:
            repark.stop()
    elif name == "spark":
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[1]")
            .appName("semi")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
        try:

            def spark_query() -> Result:
                spark.read.parquet(facts).createOrReplaceTempView("facts")
                spark.read.parquet(eligible).createOrReplaceTempView("eligible")
                (row,) = spark.sql(SQL).collect()
                return row["n"], row["total"]

            yield spark_query
        finally:
            spark.stop()
    else:
        raise ValueError(name)


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def engine_version(name: str) -> str:
    if name == "repark_dotnet":
        from repark_dotnet._transport import _host_command

        # Editable clients can point at a different native build via REPARK_CLI.
        identity = subprocess.check_output([*_host_command(), "--identity"], timeout=10)
        return str(json.loads(identity)["engineVersion"])
    return version("pyspark" if name == "spark" else name)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=ENGINES)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument(
        "--parquet-parallelism", type=int, choices=range(1, 9), default=1, help="RePark .NET Parquet reader limit"
    )
    parser.add_argument("--one-shot", action="store_true", help="Start a fresh RePark .NET process for each query")
    parser.add_argument("--baseline", type=Path, help="Previous JSON report from the same engine and machine")
    parser.add_argument("--max-slowdown", type=float, help="Permitted median ratio, e.g. 1.2 for a 20%% slowdown")
    args = parser.parse_args()
    if args.parquet_parallelism != 1 and args.engine != "repark_dotnet":
        parser.error("--parquet-parallelism is only supported with repark_dotnet")
    if args.one_shot and args.engine != "repark_dotnet":
        parser.error("--one-shot is only supported with repark_dotnet")
    if min(args.rows, args.runs) < 1:
        parser.error("--rows and --runs must be positive")
    if (args.baseline is None) != (args.max_slowdown is None):
        parser.error("supply both --baseline and --max-slowdown")
    if args.max_slowdown is not None and (not math.isfinite(args.max_slowdown) or args.max_slowdown < 1):
        parser.error("--max-slowdown must be a finite ratio >= 1")
    for key in ("POLARS_MAX_THREADS", "RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS"):
        os.environ[key] = "1"
    times = []
    with tempfile.TemporaryDirectory() as tmp:
        facts, eligible, expected = inputs(Path(tmp), args.rows)
        setup = perf_counter()
        with engine(
            args.engine, str(facts), str(eligible), one_shot=args.one_shot, parquet_parallelism=args.parquet_parallelism
        ) as run:
            startup = perf_counter() - setup
            for _ in range(args.runs + 1):
                started = perf_counter()
                actual = run()
                times.append(perf_counter() - started)
                if actual != expected:
                    raise ValueError(f"Expected {expected}, received {actual}")
        identity = {
            "engine": args.engine,
            "host": platform.node(),
            "architecture": platform.machine(),
            "workload": "parquet-semi-v1",
            "rows": args.rows,
            "runs": args.runs,
            "inputs": [digest(facts), digest(eligible)],
        }
        if args.parquet_parallelism != 1:
            identity["parquet_parallelism"] = args.parquet_parallelism
        if args.one_shot:
            identity["transport"] = "one-shot"
    elapsed = median(times[1:])
    report = {
        "identity": identity,
        "version": engine_version(args.engine),
        "result": expected,
        "setup_seconds": startup,
        "first_query_seconds": times[0],
        "run_seconds": times[1:],
        "median_seconds": elapsed,
        "rows_per_second": args.rows / elapsed,
    }
    print(json.dumps(report, indent=2, allow_nan=False))
    if args.baseline:
        baseline = json.loads(args.baseline.read_bytes())
        if baseline["identity"] != identity or baseline["result"] != list(expected):
            raise SystemExit("Baseline does not match the workload, engine, inputs, or host")
        previous = float(baseline["median_seconds"])
        if not math.isfinite(previous) or previous <= 0 or elapsed > previous * args.max_slowdown:
            raise SystemExit(f"Median {elapsed:.3f}s outside permitted ratio to baseline {previous:.3f}s")


if __name__ == "__main__":
    main()
