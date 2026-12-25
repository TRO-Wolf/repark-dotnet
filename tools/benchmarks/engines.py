"""Time one verified Parquet filter and grouped sum on five local engines."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import tempfile
from collections.abc import Callable
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import Session

Row = tuple[int, int, int]
Action = Callable[[], list[Row]]
GROUPS = 128


def expected(rows: int) -> list[Row]:
    result = []
    for key in range(GROUPS):
        first = rows // 2 + (key - rows // 2) % GROUPS
        if first >= rows:
            continue
        count = 1 + (rows - 1 - first) // GROUPS
        result.append((key, count, count * (2 * first + (count - 1) * GROUPS) // 2))
    return result


def compare(path: Path, rows: int, runs: int, workers: int, *, reuse_parquet_pages: bool = True) -> dict[str, object]:
    for variable in ("POLARS_MAX_THREADS", "RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS"):
        os.environ[variable] = str(workers)
    import duckdb
    import polars as pl
    from pyspark.sql import SparkSession
    from repark.spark import ReparkSession

    sql = f"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM numbers WHERE v >= {rows // 2} GROUP BY k"
    target = expected(rows)
    actions: dict[str, Action] = {}
    with ExitStack() as stack:
        engine = stack.enter_context(
            Session(
                reuse_worker=True,
                parquet_parallelism=workers,
                execution_parallelism=workers,
                reuse_parquet_pages=reuse_parquet_pages,
            )
        )
        engine.read.parquet(path).createOrReplaceTempView("numbers")
        actions["repark_dotnet"] = lambda: [(r["k"], r["n"], r["total"]) for r in engine.sql(sql).collect()]
        db = stack.enter_context(duckdb.connect(config={"threads": workers}))
        db.read_parquet(str(path)).create_view("numbers")
        actions["duckdb"] = lambda: db.execute(sql).fetchall()
        lazy = pl.scan_parquet(path)
        actions["polars"] = lambda: (
            lazy.filter(pl.col("v") >= rows // 2)
            .group_by("k")
            .agg(pl.len().alias("n"), pl.col("v").sum().alias("total"))
            .collect()
            .rows()
        )
        repark = (
            ReparkSession.builder.appName("repark-dotnet-comparison")
            .config("datafusion.execution.target_partitions", str(workers))
            .getOrCreate()
        )
        stack.callback(repark.stop)
        repark.read.parquet(str(path)).createOrReplaceTempView("numbers")
        actions["repark"] = lambda: [(r["k"], r["n"], r["total"]) for r in repark.sql(sql).toArrow().to_pylist()]
        spark = (
            SparkSession.builder.master(f"local[{workers}]")
            .appName("repark-dotnet-comparison")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", str(workers))
            .config("spark.sql.warehouse.dir", str(path.parent / "warehouse"))
            .getOrCreate()
        )
        stack.callback(spark.stop)
        spark.read.parquet(str(path)).createOrReplaceTempView("numbers")
        actions["pyspark"] = lambda: [tuple(r) for r in spark.sql(sql).collect()]
        times: dict[str, list[float]] = {name: [] for name in actions}
        names = list(actions)
        for iteration in range(runs + 1):
            start = iteration % len(names)
            for name in names[start:] + names[:start]:
                before = perf_counter()
                actual = actions[name]()
                elapsed = perf_counter() - before
                if sorted(actual) != target:
                    raise ValueError(f"{name} disagrees with the independent grouped totals")
                times[name].append(elapsed)
        # Profile a separate execution after every timed action has completed.
        profile = engine.sql(sql).profile()
        if profile["outputRows"] != len(target) or profile["currentMemoryBytes"] or profile["currentSpillBytes"]:
            raise ValueError("RePark .NET profile reported incorrect output cardinality or unreleased query state")
        if not reuse_parquet_pages and profile["workerParquetReusedRows"]:
            raise ValueError("RePark .NET reused Parquet rows with page reuse disabled")
    return {
        "verified": True,
        "repark_dotnet_reuse_parquet_pages": reuse_parquet_pages,
        "rows": rows,
        "groups": len(target),
        "sql": sql,
        "workers_requested": workers,
        "repark_dotnet_profile": profile,
        "polars_threads": pl.thread_pool_size(),
        "input_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "platform": platform.platform(),
        "versions": {
            name: version("repark-dotnet" if name == "repark_dotnet" else name) for name in [*names, "pyarrow"]
        },
        "first_action_seconds": {name: samples[0] for name, samples in times.items()},
        "warm_seconds": {name: samples[1:] for name, samples in times.items()},
        "warm_median_seconds": {name: median(samples[1:]) for name, samples in times.items()},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=4)
    parser.add_argument(
        "--no-reuse-parquet-pages", action="store_true", help="Disable RePark .NET decoded page reuse across actions"
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.rows <= 100_000_000 or args.runs < 1:
        parser.error("Specify 1 to 100,000,000 rows and at least one run")
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "numbers.parquet"
        schema = pa.schema([("k", pa.int64()), ("v", pa.int64())])
        with pq.ParquetWriter(path, schema) as writer:
            for start in range(0, args.rows, 65536):
                values = range(start, min(start + 65536, args.rows))
                writer.write_table(pa.table({"k": [v % GROUPS for v in values], "v": values}, schema=schema))
        report = compare(path, args.rows, args.runs, args.workers, reuse_parquet_pages=not args.no_reuse_parquet_pages)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(report["warm_median_seconds"])


if __name__ == "__main__":
    main()
