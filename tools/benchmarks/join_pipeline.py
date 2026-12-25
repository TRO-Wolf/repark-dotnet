"""Isolate inner join ordering and runtime filtering over the same three Parquet files."""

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
from repark_dotnet import DataFrame, Session

SQL = """SELECT COUNT(*) AS n, SUM(amount) AS total, SUM(weight) AS weights, SUM(rate) AS rates
         FROM facts JOIN prices USING (id) JOIN regions USING (region)"""
MODES = {"both": (True, True), "order_only": (True, False), "filter_only": (False, True), "neither": (False, False)}
STATE_ROWS = 8192
KEYS = 200_000


def generate(root: Path, rows: int) -> list[dict[str, int]]:
    pq.write_table(pa.table({"id": range(0, KEYS, 5), "weight": range(1, KEYS // 5 + 1)}), root / "prices.parquet")
    pq.write_table(pa.table({"region": range(4), "rate": range(1, 5)}), root / "regions.parquet")
    schema = pa.schema([("id", pa.int64()), ("region", pa.int64()), ("amount", pa.int64())])
    n = total = weights = rates = 0
    with pq.ParquetWriter(root / "facts.parquet", schema) as writer:
        for start in range(0, rows, 32768):
            ids = range(start, min(start + 32768, rows))
            writer.write_table(
                pa.table({"id": [i % KEYS for i in ids], "region": [i // 5 % 100 for i in ids], "amount": ids})
            )
            for i in ids:
                if i % 5 == 0 and i // 5 % 100 < 4:
                    n += 1
                    total += i
                    weights += i % KEYS // 5 + 1
                    rates += i // 5 % 100 + 1
    return [{"n": n, "total": total, "weights": weights, "rates": rates}]


def run(rows: int, runs: int) -> dict[str, Any]:
    times: dict[str, list[float]] = {mode: [] for mode in MODES}
    frames: dict[str, DataFrame] = {}
    results = {}
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        root = Path(folder)
        expected = generate(root, rows)
        scratch = root / "spill"
        scratch.mkdir()
        for mode, (reorder, filters) in MODES.items():
            session = stack.enter_context(
                Session(
                    max_state_rows=STATE_ROWS,
                    spill_directory=scratch,
                    reorder_joins=reorder,
                    runtime_join_filters=filters,
                )
            )
            for table in ("facts", "prices", "regions"):
                session.read.parquet(root / f"{table}.parquet").createOrReplaceTempView(table)
            frames[mode] = session.sql(SQL)
        modes = list(MODES)
        for turn in range(runs + 1):
            for mode in modes:
                start = perf_counter()
                actual = frames[mode].collect()
                times[mode].append(perf_counter() - start)
                if actual != expected:
                    raise ValueError(f"{mode} returned {actual} instead of {expected}")
            modes = modes[1:] + modes[:1]
        for mode, (reorder, filters) in MODES.items():
            profile = frames[mode].profile()
            (chain,) = profile["joinOrders"]
            if [step["input"] for step in chain["steps"]] != ([2, 1] if reorder else [1, 2]):
                raise ValueError(f"Unexpected {mode} order {chain}")
            if (profile["joinFilterRejectedRows"] > 0) != filters or not profile["spillBytesWritten"]:
                raise ValueError(f"Expected a spilled join and runtime filters={filters} for {mode}")
            if profile["currentMemoryBytes"] or profile["currentSpillBytes"] or any(scratch.iterdir()):
                raise ValueError(f"{mode} left live state or scratch files")
            results[mode] = {
                "first_seconds": times[mode][0],
                "warm_seconds": times[mode][1:],
                "median_seconds": median(times[mode][1:]),
                "profile": profile,
            }
    return {
        "version": version("repark-dotnet"),
        "rows": rows,
        "max_state_rows": STATE_ROWS,
        "result": expected,
        "modes": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--rows", type=int, default=500_000)
    args = parser.parse_args()
    if not 500 <= args.rows <= 100_000_000 or args.runs < 1:
        parser.error("supply 500 to 100 million rows and a positive run count")
    print(json.dumps(run(args.rows, args.runs), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
