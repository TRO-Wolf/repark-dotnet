"""Run concurrent local analytical queries and verify every result and spill directory."""

from __future__ import annotations

import argparse
import json
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from pathlib import Path
from statistics import median
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import Session


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=32768)
    parser.add_argument("--queries", type=int, default=32)
    parser.add_argument("--concurrency", type=int, default=4)
    args = parser.parse_args()
    if min(args.rows, args.queries, args.concurrency) < 1:
        parser.error("rows, queries and concurrency must be positive")
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        spill = root / "spill"
        spill.mkdir()
        path = root / "events.parquet"
        groups = [None if i % 67 == 0 else (i * 473) % 251 for i in range(args.rows)]
        pq.write_table(
            pa.table({"g": pa.array(groups, type=pa.int64()), "id": range(args.rows)}), path, row_group_size=2048
        )
        thresholds = [args.rows * i // 8 for i in range(8)]
        expected = {start: Counter(groups[start:]) for start in thresholds}

        def run(index: int) -> float:
            start = thresholds[index % 8]
            with Session(
                batch_size=128,
                max_state_rows=256,
                max_memory_bytes=512 << 10,
                spill_directory=spill,
                timeout_seconds=120,
            ) as session:
                session.read.parquet(path).createOrReplaceTempView("events")
                query = session.sql(f"SELECT g, COUNT(*) AS n FROM events WHERE id >= {start} GROUP BY g")
                begin = perf_counter()
                rows = query.collect()
                elapsed = perf_counter() - begin
                if len(rows) != len(expected[start]) or {r["g"]: r["n"] for r in rows} != expected[start]:
                    raise ValueError(f"Incorrect results in query {index}")
                return elapsed

        begin = perf_counter()
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            timings = sorted(pool.map(run, range(args.queries)))
        duration = perf_counter() - begin
        if any(spill.iterdir()):
            raise RuntimeError("Completed queries left spill files")
        print(
            json.dumps(
                {
                    "queries": args.queries,
                    "concurrency": args.concurrency,
                    "input_rows": args.rows,
                    "retained_bytes_per_query": 512 << 10,
                    "elapsed_s": round(duration, 3),
                    "queries_per_s": round(args.queries / duration, 3),
                    "median_query_s": round(median(timings), 3),
                    "p95_query_s": round(timings[ceil(0.95 * len(timings)) - 1], 3),
                    "remaining_spill_files": 0,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
