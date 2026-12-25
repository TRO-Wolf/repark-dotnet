"""Measure dense integer join probes with matching and out-of-range keys."""

from __future__ import annotations

import argparse
import json
from contextlib import ExitStack
from importlib.metadata import version
from statistics import median
from time import perf_counter
from typing import Any

import pyarrow as pa
from repark_dotnet import Session
from repark_dotnet import functions as F

KEYS = 4096


def run(rows: int, runs: int, misses: bool) -> dict[str, Any]:
    # Each cycle contains every dimension key exactly once. In the miss-heavy
    # case, subsequent blocks lie entirely outside the dimension's key range.
    probe = pa.table({"id": range(rows) if misses else [i % KEYS for i in range(rows)]})
    build = pa.table({"id": range(KEYS), "weight": range(1, KEYS + 1)})
    matched = KEYS if misses else rows
    expected = [{"n": matched, "total": matched * (KEYS + 1) // 2}]
    modes = ("scalar", "adaptive")
    timings: dict[str, list[float]] = {mode: [] for mode in modes}
    results: dict[str, Any] = {}
    with ExitStack() as stack:
        queries = {}
        for mode in modes:
            s = stack.enter_context(Session(join_strategy="build_right", vectorized_join_probe=mode == "adaptive"))
            joined = s.createDataFrame(probe).join(s.createDataFrame(build), "id")
            queries[mode] = joined.agg(F.count().alias("n"), F.sum("weight").alias("total"))
        for iteration in range(runs + 1):
            for mode in modes if iteration % 2 == 0 else reversed(modes):
                start = perf_counter()
                actual = queries[mode].collect()
                timings[mode].append(perf_counter() - start)
                if actual != expected:
                    raise AssertionError(f"{mode} returned {actual} instead of {expected}")
        for mode, query in queries.items():
            p = query.profile()
            if p["batchJoinProbeRows"] != rows or p["currentMemoryBytes"] or p["currentSpillBytes"]:
                raise AssertionError("Expected a complete batched probe and released query state")
            if (mode == "scalar" or not misses) and p["vectorJoinProbeRows"]:
                raise AssertionError("Unexpected vector dispatch")
            results[mode] = {
                "cold_seconds": timings[mode][0],
                "warm_seconds": timings[mode][1:],
                "warm_median_seconds": median(timings[mode][1:]),
                "profile": p,
            }
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=7)
    parser.add_argument("--cycles", type=int, default=128)
    args = parser.parse_args()
    if args.cycles < 2 or args.runs < 1:
        parser.error("Use at least two cycles and one timed iteration")
    rows = args.cycles * KEYS
    print(
        json.dumps(
            {
                "version": version("repark-dotnet"),
                "rows": rows,
                "keys": KEYS,
                "range_misses": run(rows, args.runs, True),
                "dense_hits": run(rows, args.runs, False),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
