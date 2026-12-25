"""Verify isolation and bounded state while independent workers repeatedly read one file."""

from __future__ import annotations

import argparse
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import Session


def expected(start: int, stop: int) -> list[tuple[int, int, int]]:
    # The first key encountered rotates with the lower bound. Use a closed
    # form for each progression, independent of both Arrow and the reducer.
    result = []
    for first in range(start, min(stop, start + 127)):
        count = 1 + (stop - 1 - first) // 127
        result.append((first % 127, count, count * (2 * first + (count - 1) * 127) // 2))
    return result


def run(path: Path, rows: int, rounds: int, workers: int, index: int) -> dict[str, int | float | bool]:
    # Every third session exercises low-headroom fallback. The others alternate
    # normal reuse with explicit bypass. Never share a Session between threads.
    reuse = index % 3 != 1
    budget = (4 if index % 3 == 2 else 256) << 20
    times = []
    retained = peak = hits = 0
    with Session(
        reuse_worker=True,
        reuse_parquet_pages=reuse,
        max_memory_bytes=budget,
        parquet_parallelism=workers,
        execution_parallelism=workers,
        timeout_seconds=120,
    ) as session:
        session.read.parquet(path).createOrReplaceTempView("events")
        for iteration in range(rounds):
            start = (index * 997 + iteration * 8191) % rows
            query = session.sql(f"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM events WHERE v >= {start} GROUP BY k")
            then = perf_counter()
            result = query.collect()
            times.append(perf_counter() - then)
            if [(r["k"], r["n"], r["total"]) for r in result] != expected(start, rows):
                raise ValueError(f"Worker {index} returned an incorrect or unordered group at iteration {iteration}")
            # Profiling repeats the query outside the timed collection.
            profile = query.profile()
            if profile["currentMemoryBytes"] or profile["currentSpillBytes"] or profile["spillBytesWritten"]:
                raise ValueError(f"Worker {index} leaked query state or unexpectedly spilled")
            retained = max(retained, int(profile["workerParquetCacheBytes"]))
            peak = max(peak, int(profile["peakMemoryBytes"]))
            hits += int(profile["workerParquetReusedGroups"] > 0)
            if peak > budget or retained > (min(32 << 20, budget // 8) if reuse else 0):
                raise ValueError(f"Worker {index} exceeded a memory quota")
            if (not reuse or budget == 4 << 20) and (hits or retained):
                raise ValueError(f"Worker {index} unexpectedly used retained pages")
    return {
        "index": index,
        "reuse_requested": reuse,
        "memory_budget_bytes": budget,
        "peak_query_state_bytes": peak,
        "max_retained_bytes": retained,
        "profiles_with_hits": hits,
        "median_collection_seconds": median(times),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=500_000)
    parser.add_argument("--sessions", type=int, default=6)
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=4)
    args = parser.parse_args()
    if min(args.rows, args.sessions, args.rounds) < 1:
        parser.error("rows, sessions and rounds must be positive")
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "events.parquet"
        schema = pa.schema([("k", pa.int32()), ("v", pa.int64())])
        with pq.ParquetWriter(path, schema) as writer:
            for start in range(0, args.rows, 65536):
                values = range(start, min(args.rows, start + 65536))
                writer.write_table(pa.table({"k": [v % 127 for v in values], "v": values}, schema=schema))
        begin = perf_counter()
        with ThreadPoolExecutor(max_workers=args.sessions) as pool:
            futures = [pool.submit(run, path, args.rows, args.rounds, args.workers, i) for i in range(args.sessions)]
            sessions = [future.result() for future in futures]
        print(
            json.dumps(
                {
                    "verified": True,
                    "settings": vars(args),
                    "elapsed_seconds": perf_counter() - begin,
                    "sessions": sessions,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
