"""Compare repeated Parquet reads, parallel hash probes and shared integer reductions."""

from __future__ import annotations

import argparse
import json
import tempfile
from contextlib import ExitStack
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import DataFrame, Session
from repark_dotnet import functions as F

ROWS = 1 << 20
KEYS = 1 << 17
STEP = 104729
BATCH = 1 << 17


def measure(
    queries: dict[str, DataFrame],
    expected: list[dict[str, int | float | Decimal]],
    runs: int,
    counter: str,
    warmup: int,
) -> dict[str, Any]:
    times: dict[str, list[float]] = {name: [] for name in queries}
    for cycle in range(runs + warmup + 1):
        for name in queries if cycle % 2 == 0 else reversed(queries):
            start = perf_counter()
            actual = queries[name].collect()
            times[name].append(perf_counter() - start)
            if actual != expected:
                raise AssertionError(f"{name} returned {actual}, expected {expected}")
    results: dict[str, Any] = {}
    for name, frame in queries.items():
        profile = frame.profile()
        if bool(profile[counter]) != (name == "enabled"):
            raise AssertionError(f"Unexpected {name} dispatch for {counter} = {profile[counter]}")
        if profile["currentMemoryBytes"] or profile["currentSpillBytes"]:
            raise AssertionError(f"Unreleased state for {name}")
        results[name] = {
            "cold_seconds": times[name][0],
            "warmup_seconds": times[name][1 : warmup + 1],
            "warm_seconds": times[name][warmup + 1 :],
            "warm_median_seconds": median(times[name][warmup + 1 :]),
            "profile": profile,
        }
    return results


def joins(runs: int, warmup: int = 0) -> dict[str, Any]:
    # Multiplication by an odd number permutes the power-of-two domain.
    probe = pa.table({"k": [((i * 8191) % KEYS) * STEP + int(i % 32 != 0) for i in range(ROWS)]})
    build = pa.table({"k": [i * STEP for i in range(KEYS)], "w": range(KEYS)})
    total = sum(i * 8191 % KEYS for i in range(0, ROWS, 32))
    with ExitStack() as stack:
        queries = {}
        for name in ("control", "enabled"):
            s = stack.enter_context(
                Session(
                    batch_size=BATCH,
                    join_strategy="build_right",
                    execution_parallelism=4,
                    parallel_join_probe=name == "enabled",
                )
            )
            joined = s.createDataFrame(probe).join(s.createDataFrame(build), "k")
            queries[name] = joined.agg(F.count().alias("n"), F.sum("w").alias("total"))
        return measure(queries, [{"n": ROWS // 32, "total": total}], runs, "parallelJoinProbeRows", warmup)


def reductions(runs: int, warmup: int = 0) -> dict[str, Any]:
    values = pa.table({"v": range(ROWS)})
    with ExitStack() as stack:
        queries = {}
        for name in ("control", "enabled"):
            s = stack.enter_context(Session(batch_size=BATCH, fuse_multi_aggregate=name == "enabled"))
            queries[name] = s.createDataFrame(values).agg(
                F.sum("v").alias("total"),
                F.count("v").alias("n"),
                F.avg("v").alias("mean"),
                F.min("v").alias("small"),
                F.max("v").alias("large"),
            )
        expected: dict[str, int | float | Decimal] = {
            "total": ROWS * (ROWS - 1) // 2,
            "n": ROWS,
            "mean": (ROWS - 1) / 2,
            "small": 0,
            "large": ROWS - 1,
        }
        return measure(queries, [expected], runs, "multiAggregateRows", warmup)


def decimal_reductions(runs: int, warmup: int = 0) -> dict[str, Any]:
    values = pa.table({"v": pa.array(range(ROWS), type=pa.int64()).cast(pa.decimal128(21, 2))})
    with ExitStack() as stack:
        queries = {}
        for name in ("control", "enabled"):
            s = stack.enter_context(Session(batch_size=BATCH, fuse_multi_aggregate=name == "enabled"))
            queries[name] = s.createDataFrame(values).agg(
                F.sum("v").alias("total"), F.avg("v").alias("mean"), F.count("v").alias("n")
            )
        expected: dict[str, int | float | Decimal] = {
            "total": Decimal(ROWS * (ROWS - 1) // 2),
            "mean": Decimal(ROWS - 1) / 2,
            "n": ROWS,
        }
        return measure(queries, [expected], runs, "multiAggregateRows", warmup)


def repeated(runs: int, warmup: int = 0) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as scratch, ExitStack() as stack:
        path = Path(scratch) / "events.parquet"
        pq.write_table(pa.table({"flag": [i % 4 for i in range(ROWS)], "v": range(ROWS)}), path, row_group_size=32768)
        queries = {}
        for name in ("control", "enabled"):
            s = stack.enter_context(Session(reuse_parquet_pages=name == "enabled", fuse_multi_aggregate=False))
            df = s.read.parquet(path)
            selected = df.filter(df["flag"] == 1).select("v")
            union = selected.unionAll(selected).unionAll(selected)
            queries[name] = union.agg(F.count().alias("n"), F.sum("v").alias("total"))
        expected: list[dict[str, int | float | Decimal]] = [{"n": 3 * (ROWS // 4), "total": 3 * sum(range(1, ROWS, 4))}]
        return measure(queries, expected, runs, "parquetPageReuseRows", warmup)


def admission(runs: int, warmup: int = 0) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as scratch, ExitStack() as stack:
        path = Path(scratch) / "dense.parquet"
        pq.write_table(pa.table({"flag": [i % 4 for i in range(ROWS)], "v": range(ROWS)}), path, row_group_size=32768)
        queries = {}
        for name in ("control", "enabled"):
            s = stack.enter_context(Session(max_state_rows=ROWS // 8, adaptive_parquet_pages=name == "enabled"))
            df = s.read.parquet(path)
            selected = df.filter(df["flag"] > 0).select("v")
            queries[name] = selected.unionAll(selected).agg(F.count().alias("n"), F.sum("v").alias("total"))
        expected: list[dict[str, int | float | Decimal]] = [
            {"n": 2 * (ROWS - ROWS // 4), "total": 2 * (sum(range(ROWS)) - sum(range(0, ROWS, 4)))}
        ]
        results = measure(queries, expected, runs, "parquetPageCacheBypasses", warmup)
        before, after = (results[key]["profile"] for key in ("control", "enabled"))
        if before["parquetPageReuseGroups"] == 0 or after["peakMemoryBytes"] >= before["peakMemoryBytes"]:
            raise AssertionError("Adaptive admission did not reduce the cost of a short prefix")
        return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=9)
    parser.add_argument(
        "--warmup", type=int, default=0, help="Extra pairs excluded from the median after recording cold startup"
    )
    args = parser.parse_args()
    if args.warmup < 0:
        parser.error("Warmup must be nonnegative")
    if args.runs < 1:
        parser.error("At least one measured iteration is required")
    report = {
        "version": version("repark-dotnet"),
        "rows": ROWS,
        "runs": args.runs,
        "warmup": args.warmup,
        "admission": admission(args.runs, args.warmup),
        "join": joins(args.runs, args.warmup),
        "decimal": decimal_reductions(args.runs, args.warmup),
        "aggregate": reductions(args.runs, args.warmup),
        "parquet": repeated(args.runs, args.warmup),
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
