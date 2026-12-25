"""Separate Q15's filtered Parquet input from integer-key decimal grouping."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import tempfile
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter

import pyarrow as pa

FILTER = "l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01'"
COLUMNS = "l_suppkey, l_extendedprice, l_discount"
GROUPS = """SELECT l_suppkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem {predicate} GROUP BY l_suppkey"""
Totals = dict[int, Decimal]


def verify(actual: pa.Table, expected: Totals) -> None:
    """Check every group outside the timer, independently of physical output order."""
    if actual.column_names != ["l_suppkey", "revenue"] or actual.num_rows != len(expected):
        raise ValueError("Unexpected columns or supplier count")
    if not pa.types.is_integer(actual[0].type) or not pa.types.is_decimal128(actual[1].type):
        raise ValueError("Expected integer suppliers with Decimal128 revenue")
    if dict(zip(actual[0].to_pylist(), actual[1].to_pylist(), strict=True)) != expected:
        raise ValueError("Missing, repeated or incorrect supplier revenue")


def measure(root: Path, scale: float, workers: int, runs: int) -> dict[str, object]:
    import duckdb
    from repark_dotnet import Session
    from repark_dotnet._transport import _host_command

    from tools.benchmarks.tpch import MEMORY_BYTES, SPILL_BYTES, STATE_ROWS, generate

    inputs, _, generator = generate(root, scale, ["lineitem"])
    path = root / "lineitem.parquet"
    sql = GROUPS.format(predicate="WHERE " + FILTER)
    with duckdb.connect(config={"threads": "1", "memory_limit": "512MB"}) as db:
        db.from_parquet(str(path)).create_view("lineitem")
        expected: Totals = dict(db.execute(sql).fetchall())
        selected = db.sql(f"SELECT {COLUMNS} FROM lineitem WHERE {FILTER}").to_arrow_table().combine_chunks()
    digest = hashlib.sha256()
    for supplier, total in sorted(expected.items()):
        digest.update(f"{supplier},{total}\n".encode("ascii"))

    cases: dict[str, object] = {}
    for size in (0, 255, 320, 511, 512, 1024):
        name = f"arrow-{size}" if size else "filtered-parquet"
        spill = root / name
        spill.mkdir()
        with Session(
            reuse_worker=True,
            execution_parallelism=workers,
            parquet_parallelism=workers,
            max_memory_bytes=MEMORY_BYTES,
            max_state_rows=STATE_ROWS,
            max_spill_bytes=SPILL_BYTES,
            spill_directory=spill,
        ) as session:
            if size:
                source = session.createDataFrame(selected.to_reader(max_chunksize=size))
            else:
                source = session.read.parquet(path)
            source.createOrReplaceTempView("lineitem")
            frame = session.sql(GROUPS.format(predicate="") if size else sql)
            verify(frame.toArrow(), expected)
            samples = []
            for _ in range(runs):
                start = perf_counter()
                result = frame.toArrow()
                samples.append(perf_counter() - start)
                verify(result, expected)
            profile = frame.profile()
            if size and (
                profile["arrowBatchesRead"] != (len(selected) + size - 1) // size
                or profile["arrowRowsRead"] != len(selected)
            ):
                raise ValueError("Staged input did not preserve the requested Arrow windows")
            if profile["currentMemoryBytes"] or profile["currentSpillBytes"]:
                raise ValueError("Retained query resources")
            cases[name] = {"warm_seconds": samples, "warm_median_seconds": median(samples), "profile": profile}
    return {
        "workload": "q15-supplier-revenue-v1",
        "scale_factor": scale,
        "workers": workers,
        "package": version("repark-dotnet"),
        "native_identity": json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10)),
        "sql": sql,
        "limits": {"max_state_rows": STATE_ROWS, "max_memory_bytes": MEMORY_BYTES, "max_spill_bytes": SPILL_BYTES},
        "inputs": inputs,
        "generator": generator,
        "selected_rows": len(selected),
        "groups": len(expected),
        "answer_sha256": digest.hexdigest(),
        "cases": cases,
        "verified": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-factor", type=float, default=0.1)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=4)
    parser.add_argument("--runs", type=int, default=9)
    args = parser.parse_args()
    if args.runs < 1 or not 0.001 <= args.scale_factor <= 1:
        parser.error("Choose a positive run count and a scale factor from 0.001 to 1")
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-supplier-") as folder:
        print(json.dumps(measure(Path(folder), args.scale_factor, args.workers, args.runs), indent=2))


if __name__ == "__main__":
    main()
