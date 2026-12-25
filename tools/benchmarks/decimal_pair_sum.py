"""Measure Q20's filtered two-key SUM without the downstream joins."""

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

SQL = """
SELECT l_partkey AS part, l_suppkey AS supplier, SUM(l_quantity) AS shipped
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
GROUP BY l_partkey, l_suppkey
"""
Totals = dict[tuple[int, int], Decimal]


def verify(actual: pa.Table, expected: Totals) -> None:
    """Ignore output order while detecting duplicate groups and lost precision."""
    if actual.column_names != ["part", "supplier", "shipped"] or actual.num_rows != len(expected):
        raise ValueError("Unexpected result columns or group count")
    if not pa.types.is_decimal128(actual.schema.field("shipped").type):
        raise ValueError("Expected a Decimal128 total")
    seen: set[tuple[int, int]] = set()
    for row in actual.to_pylist():
        key = (row["part"], row["supplier"])
        if key in seen or key not in expected or expected[key] != row["shipped"]:
            raise ValueError(f"Repeated, unexpected or incorrect group {key}")
        seen.add(key)


def measure(root: Path, scale: float, runs: int) -> dict[str, object]:
    import duckdb
    from repark_dotnet import Session
    from repark_dotnet._transport import _host_command

    from tools.benchmarks.tpch import generate

    inputs, _, generator = generate(root, scale, ["lineitem"])
    path = root / "lineitem.parquet"
    with duckdb.connect(config={"threads": "1", "memory_limit": "512MB"}) as db:
        db.from_parquet(str(path)).create_view("lineitem")
        expected: Totals = {(part, supplier): shipped for part, supplier, shipped in db.execute(SQL).fetchall()}
    digest = hashlib.sha256()
    for (part, supplier), value in sorted(expected.items()):
        digest.update(f"{part},{supplier},{value}\n".encode("ascii"))

    limits = {"max_state_rows": 32768, "max_memory_bytes": 64 << 20, "max_spill_bytes": 1 << 30}
    samples: list[float] = []
    spill = root / "spill"
    spill.mkdir()
    with Session(
        reuse_worker=True,
        execution_parallelism=1,
        parquet_parallelism=1,
        spill_directory=spill,
        max_state_rows=limits["max_state_rows"],
        max_memory_bytes=limits["max_memory_bytes"],
        max_spill_bytes=limits["max_spill_bytes"],
    ) as session:
        session.read.parquet(path).createOrReplaceTempView("lineitem")
        frame = session.sql(SQL)
        verify(frame.toArrow(), expected)
        for _ in range(runs):
            start = perf_counter()
            table = frame.toArrow()
            samples.append(perf_counter() - start)
            verify(table, expected)
            del table
        profile = frame.profile()
    if profile["currentMemoryBytes"] or profile["currentSpillBytes"]:
        raise ValueError("Profile retained state after the action")
    return {
        "workload": "q20-filtered-pair-sum-v1",
        "sql": SQL.strip(),
        "scale_factor": scale,
        "inputs": inputs,
        "generator": generator,
        "package": version("repark-dotnet"),
        "native_identity": json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10)),
        "limits": limits,
        "groups": len(expected),
        "answer_sha256": digest.hexdigest(),
        "warm_seconds": samples,
        "warm_median_seconds": median(samples),
        "profile": profile,
        "verified": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-factor", type=float, default=0.1)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.runs < 1 or not 0.001 <= args.scale_factor <= 1:
        parser.error("Choose a positive run count and a scale factor from 0.001 to 1")
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-pair-sum-") as folder:
        print(json.dumps(measure(Path(folder), args.scale_factor, args.runs), indent=2))


if __name__ == "__main__":
    main()
