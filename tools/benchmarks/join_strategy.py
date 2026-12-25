"""Compare automatic and fixed-right inner joins on identical local Parquet files."""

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
import pyarrow.parquet as pq
from repark_dotnet import Session

SQL = """SELECT COUNT(*) AS n, SUM(amount) AS total, SUM(weight) AS weights
         FROM dimension JOIN facts USING (id)"""


def run(rows: int, keys: int, runs: int) -> dict[str, Any]:
    # Only even keys match. Both sides contribute payload to the result.
    matched = (rows + 1) // 2
    cycles, tail = divmod(matched, keys)
    expected = [
        {"n": matched, "total": matched**2, "weights": cycles * keys * (keys + 1) // 2 + tail * (tail + 1) // 2}
    ]
    modes = ("auto", "build_right")
    timings: dict[str, list[float]] = {mode: [] for mode in modes}
    with tempfile.TemporaryDirectory() as folder, ExitStack() as sessions:
        dimension, facts = Path(folder) / "dimension.parquet", Path(folder) / "facts.parquet"
        pq.write_table(pa.table({"id": range(0, 2 * keys, 2), "weight": range(1, keys + 1)}), dimension)
        with pq.ParquetWriter(facts, pa.schema([("id", pa.int64()), ("amount", pa.int64())])) as writer:
            for start in range(0, rows, 32768):
                stop = min(start + 32768, rows)
                ids = pa.array([i % (2 * keys) for i in range(start, stop)], type=pa.int64())
                writer.write_table(pa.table({"id": ids, "amount": range(start + 1, stop + 1)}))
        frames = {}
        for mode in modes:
            session = sessions.enter_context(Session(join_strategy=mode))
            session.read.parquet(dimension).createOrReplaceTempView("dimension")
            session.read.parquet(facts).createOrReplaceTempView("facts")
            frames[mode] = session.sql(SQL)
        for i in range(runs + 1):
            for mode in modes if i % 2 == 0 else reversed(modes):
                start_time = perf_counter()
                actual = frames[mode].collect()
                timings[mode].append(perf_counter() - start_time)
                if actual != expected:
                    raise ValueError(f"{mode} returned {actual} instead of {expected}")
        results = {}
        for mode, times in timings.items():
            profile = frames[mode].profile()
            (decision,) = profile["joinDecisions"]
            if decision["buildSide"] != ("left" if mode == "auto" else "right"):
                raise ValueError(f"Unexpected {mode} decision {decision}")
            if profile["currentMemoryBytes"] or profile["currentSpillBytes"]:
                raise ValueError("Query left live state reservations")
            results[mode] = {
                "first_seconds": times[0],
                "warm_seconds": times[1:],
                "median_seconds": median(times[1:]),
                "profile": profile,
            }
    return {"version": version("repark-dotnet"), "rows": rows, "keys": keys, "result": expected, "modes": results}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=500_000)
    parser.add_argument("--keys", type=int, default=5_000)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if not 1 <= 2 * args.keys <= args.rows <= 1_000_000 or args.runs < 1:
        parser.error("supply positive keys, at least twice as many rows (up to one million) and at least one run")
    print(json.dumps(run(args.rows, args.keys, args.runs), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
