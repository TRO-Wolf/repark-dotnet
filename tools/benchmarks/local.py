"""Measure complete local actions on a deterministic, already-registered Arrow table."""

from __future__ import annotations

import argparse
import json
import platform
import statistics
import time

import pyarrow as pa
from repark_dotnet import Session


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1000000)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if min(args.rows, args.runs) < 1:
        parser.error("--rows and --runs must be positive")
    with Session() as session:
        session.createDataFrame(
            pa.table({"value": pa.array(range(args.rows), type=pa.int64())})
        ).createOrReplaceTempView("numbers")
        threshold = args.rows // 2
        sql = f"SELECT COUNT(*) AS n, SUM(value) AS total FROM numbers WHERE value >= {threshold}"
        expected = [{"n": args.rows - threshold, "total": (args.rows - threshold) * (threshold + args.rows - 1) // 2}]
        times = []
        for _ in range(args.runs):
            start = time.perf_counter()
            actual = session.sql(sql).collect()
            times.append(time.perf_counter() - start)
            if actual != expected:
                raise ValueError(f"Unexpected aggregate {actual}")
    print(
        json.dumps(
            {
                "input_rows": args.rows,
                "run_seconds": times,
                "median_seconds": statistics.median(times),
                "median_input_rows_per_second": round(args.rows / statistics.median(times)),
                "platform": platform.platform(),
                "python": platform.python_version(),
                "pyarrow": pa.__version__,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
