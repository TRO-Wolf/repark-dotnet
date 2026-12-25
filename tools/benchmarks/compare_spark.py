"""Compare the same local Parquet query in RePark .NET and a warm, one-core Spark session."""

from __future__ import annotations

import argparse
import json
import platform
import statistics
import tempfile
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from repark_dotnet import Session


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if min(args.rows, args.runs) < 1:
        parser.error("--rows and --runs must be positive")
    floor = args.rows // 2
    sql = f"SELECT COUNT(*) AS n, SUM(value) AS total FROM numbers WHERE value >= {floor}"
    expected = {"n": args.rows - floor, "total": (args.rows - floor) * (args.rows + floor - 1) // 2}
    times: dict[str, list[float]] = {"repark_dotnet": [], "spark": []}

    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "data.parquet")
        pq.write_table(pa.table({"value": pa.array(range(args.rows), type=pa.int64())}), path)
        start = time.perf_counter()
        spark = (
            SparkSession.builder.master("local[1]")
            .appName("repark-dotnet-comparison")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
        spark_startup = time.perf_counter() - start
        try:
            for iteration in range(args.runs + 1):
                for engine in ("spark", "repark_dotnet") if iteration % 2 else ("repark_dotnet", "spark"):
                    start = time.perf_counter()
                    if engine == "repark_dotnet":
                        with Session() as session:
                            session.read.parquet(path).createOrReplaceTempView("numbers")
                            value = session.sql(sql).collect()[0]
                    else:
                        spark.read.parquet(path).createOrReplaceTempView("numbers")
                        value = spark.sql(sql).collect()[0].asDict()
                    elapsed = time.perf_counter() - start
                    if value != expected:
                        raise ValueError(f"{engine} returned {value}, expected {expected}")
                    if iteration:
                        times[engine].append(elapsed)
        finally:
            spark.stop()

    print(
        json.dumps(
            {
                "input_rows": args.rows,
                "runs": args.runs,
                "spark_version": spark.version,
                "spark_master": "local[1]",
                "spark_session_start_seconds": spark_startup,
                "run_seconds": times,
                "median_seconds": {k: statistics.median(v) for k, v in times.items()},
                "platform": platform.platform(),
                "python": platform.python_version(),
                "pyarrow": pa.__version__,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
