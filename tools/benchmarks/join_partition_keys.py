"""Check sparse through dense integer probes against DuckDB with a forced build spill."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import tempfile
from collections.abc import Sequence
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq

# Pair key, build rows, probe rows, distinct probe keys.
CASES = (
    (False, 150_000, 32_000, 29_000),
    (True, 80_000, 32_000, 4_300),
    (True, 80_000, 32_000, 32_000),
    (True, 80_000, 80_000, 80_000),
    (False, 150_000, 6_000, 6_000),
)
EXPECTED_SCHEMA = pa.schema(
    [
        pa.field("n", pa.int64(), nullable=False),
        pa.field("cost_total", pa.int64()),
        pa.field("amount_total", pa.int64()),
    ]
)


def keys(ids: Sequence[int], pair: bool) -> dict[str, pa.Array]:
    if pair:
        return {"k": pa.array([i // 4 for i in ids], pa.int64()), "s": pa.array([i % 4 for i in ids], pa.int32())}
    return {"k": pa.array(ids, pa.int64())}


def verify(table: pa.Table, expected: tuple[int, int, int]) -> None:
    if table.num_rows != 1 or not table.schema.equals(EXPECTED_SCHEMA):
        raise ValueError("Unexpected join aggregate schema or row count")
    if tuple(column[0].as_py() for column in table.columns) != expected:
        raise ValueError("Join count or payload sum differs from DuckDB")


def measure(root: Path, runs: int) -> dict[str, object]:
    import duckdb
    from repark_dotnet import Session
    from repark_dotnet._transport import _host_command

    if runs < 1:
        raise ValueError("Specify at least one warm run")
    cases: dict[str, object] = {}
    spill = root / "spill"
    spill.mkdir()
    with duckdb.connect(config={"threads": "1", "memory_limit": "512MB"}) as db:
        for pair, total, n, distinct in CASES:
            name = f"{'pairs' if pair else 'single'}-{n}-{distinct}"
            # 7919 is coprime to both build sizes. Repeated probes follow the same permutation.
            ids = [((i % distinct) * 7919) % total for i in range(n)]
            build = pa.table(
                {
                    **keys(range(total), pair),
                    "cost": pa.array([i - 1000 if i % 17 else None for i in range(total)], pa.int64()),
                }
            )
            probe = pa.table({**keys(ids, pair), "amount": pa.array(range(n), pa.int64())})
            inputs = {}
            for view, table in (("stock", build), ("orders", probe)):
                path = root / f"{view}.parquet"
                pq.write_table(table, path, row_group_size=16384, compression="snappy")
                inputs[view] = hashlib.sha256(path.read_bytes()).hexdigest()
                db.from_parquet(str(path)).create_view(view, replace=True)
            sql = (
                "SELECT COUNT(*) AS n, SUM(cost) AS cost_total, SUM(amount) AS amount_total "
                f"FROM orders JOIN stock USING ({'k,s' if pair else 'k'})"
            )
            (expected,) = db.execute(sql).fetchall()
            if expected[0] != n or expected[2] != sum(range(n)) or len(set(ids)) != distinct:
                raise ValueError(f"Incorrect probe coverage for {name}")
            with Session(
                execution_parallelism=1,
                parquet_parallelism=1,
                spill_directory=spill,
                max_memory_bytes=64 << 20,
                max_state_rows=32768,
                max_spill_bytes=1 << 30,
                join_strategy="build_right",
                reuse_worker=True,
            ) as session:
                for view in inputs:
                    session.read.parquet(root / f"{view}.parquet").createOrReplaceTempView(view)
                frame = session.sql(sql)
                verify(frame.toArrow(), expected)
                samples = []
                for _ in range(runs):
                    start = perf_counter()
                    result = frame.toArrow()
                    samples.append(1000 * (perf_counter() - start))
                    verify(result, expected)
                profile = frame.profile()
            if profile["currentMemoryBytes"] or profile["currentSpillBytes"] or any(spill.iterdir()):
                raise ValueError(f"Retained state after {name}")
            if (
                profile["indexedJoinBuildRows"] != total
                or not profile["spillRuns"]
                or profile["peakMemoryBytes"] > 64 << 20
            ):
                raise ValueError(f"Expected a bounded indexed replay for {name}")
            cases[name] = {
                "inputs": inputs,
                "sql": sql,
                "answer": expected,
                "warm_ms": samples,
                "median_ms": median(samples),
                "profile": profile,
            }
    return {
        "workload": "join-partition-keys-v1",
        "versions": {package: version(package) for package in ("repark-dotnet", "pyarrow", "duckdb")},
        "native_identity": json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10)),
        "cases": cases,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-join-keys-") as folder:
        print(json.dumps(measure(Path(folder), args.runs), indent=2))


if __name__ == "__main__":
    main()
