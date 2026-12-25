"""Isolate spill merging with runs too small for parallel run generation."""

from __future__ import annotations

import argparse
import json
import tempfile
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import Any

import pyarrow as pa
from repark_dotnet import Session

KEYS = 4096
VALUES = 32
REPEATS = 4
ROWS = KEYS * VALUES * REPEATS
SQL = """SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT k, v FROM pairs) AS unique_pairs GROUP BY k"""


def data(clustered: bool) -> pa.Table:
    # The same multiset in both layouts. Every run in the interleaved case
    # covers the whole key range, while clustered runs have disjoint keys.
    if clustered:
        key = pa.array((i // (VALUES * REPEATS) for i in range(ROWS)), type=pa.int32())
        value = pa.array((i % VALUES for i in range(ROWS)), type=pa.int32())
    else:
        key = pa.array((i % KEYS for i in range(ROWS)), type=pa.int32())
        value = pa.array((i // KEYS % VALUES for i in range(ROWS)), type=pa.int32())
    return pa.table({"k": key, "v": value})


def run(clustered: bool, workers: int, runs: int) -> dict[str, Any]:
    source = data(clustered)
    expected = [{"k": i, "n": VALUES} for i in range(KEYS)]
    degrees = (1, workers)
    timings: dict[int, list[float]] = {degree: [] for degree in degrees}
    results: dict[str, Any] = {}
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        frames = {}
        for degree in degrees:
            session = stack.enter_context(
                Session(spill_directory=folder, max_state_rows=32768, execution_parallelism=degree)
            )
            session.createDataFrame(source).createOrReplaceTempView("pairs")
            frames[degree] = session.sql(SQL)
        for iteration in range(runs + 1):
            for degree in degrees if iteration % 2 == 0 else reversed(degrees):
                start = perf_counter()
                rows = frames[degree].collect()
                timings[degree].append(perf_counter() - start)
                if sorted(rows, key=lambda row: row["k"]) != expected:
                    raise AssertionError(f"Incorrect grouped counts at {degree} workers")
        for degree in degrees:
            p = frames[degree].profile()
            if p["parallelSortRows"] or not p["spillRuns"] or p["currentSpillBytes"] or p["currentMemoryBytes"]:
                raise AssertionError("Expected serial run sorting, spill and clean teardown")
            if degree == 1 and p["parallelMergeRows"]:
                raise AssertionError("Serial control scheduled parallel work")
            if not clustered and degree > 1 and not p["parallelMergeRows"]:
                raise AssertionError("Interleaved runs did not exercise parallel merging")
            results[str(degree)] = {
                "cold_seconds": timings[degree][0],
                "warm_seconds": timings[degree][1:],
                "warm_median_seconds": median(timings[degree][1:]),
                "profile": p,
            }
        if any(Path(folder).iterdir()):
            raise AssertionError("Spill files left after execution")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, choices=range(2, 9), default=4)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    report = {
        "version": version("repark-dotnet"),
        "rows": ROWS,
        "keys": KEYS,
        "distinct_values_per_key": VALUES,
        "interleaved": run(False, args.workers, args.runs),
        "clustered": run(True, args.workers, args.runs),
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
