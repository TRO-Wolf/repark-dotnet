"""Measure key-only spill replay at fixed multiplicity, varying skew and probe selectivity."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import tempfile
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq

DISTINCT = 16_384
COPIES = 4
PROBES = 8_192
MEMORY = 64 << 20
ROW_LIMIT = 32_768


def measure(root: Path, runs: int, compact: bool) -> dict[str, object]:
    import duckdb
    from repark_dotnet import Session
    from repark_dotnet._transport import _host_command

    if runs < 1:
        raise ValueError("Specify at least one warm run")
    spill = root / "spill"
    spill.mkdir()
    cases: dict[str, object] = {}
    sql = "SELECT COUNT(*) AS n, SUM(seq) AS total FROM probes JOIN stock USING (k)"
    with duckdb.connect(config={"threads": "1", "memory_limit": "512MB"}) as db:
        for layout, stride in (("uniform", 1), ("skew", 8)):
            # Partitioning uses the three low bits of Int32. Keep every
            # key's multiplicity identical even when all keys share a run.
            stock = pa.table({"k": pa.array([i * stride for i in range(DISTINCT)] * COPIES, pa.int32())})
            for hits in (PROBES // 16, PROBES):
                name = f"{layout}-{hits}"
                ids = [((i * 7919) % DISTINCT + (0 if i < hits else DISTINCT)) * stride for i in range(PROBES)]
                probes = pa.table({"k": pa.array(ids, pa.int32()), "seq": range(PROBES)})
                inputs = {}
                for view, table in (("probes", probes), ("stock", stock)):
                    path = root / f"{name}-{view}.parquet"
                    pq.write_table(table, path, row_group_size=8192)
                    inputs[view] = hashlib.sha256(path.read_bytes()).hexdigest()
                    db.from_parquet(str(path)).create_view(view, replace=True)
                (expected,) = db.execute(sql).fetchall()
                if expected != (hits * COPIES, COPIES * hits * (hits - 1) // 2):
                    raise ValueError(f"Incorrect probe coverage for {name}")
                with Session(
                    spill_directory=spill,
                    max_memory_bytes=MEMORY,
                    max_state_rows=ROW_LIMIT,
                    join_strategy="build_right",
                    runtime_join_filters=False,
                    compact_join_replay=compact,
                    execution_parallelism=1,
                    parquet_parallelism=1,
                    reuse_worker=True,
                ) as session:
                    for view in inputs:
                        session.read.parquet(root / f"{name}-{view}.parquet").createOrReplaceTempView(view)
                    frame = session.sql(sql)
                    samples = []
                    for _ in range(runs + 1):
                        start = perf_counter()
                        result = frame.toArrow()
                        samples.append(1000 * (perf_counter() - start))
                        if result.column_names != ["n", "total"] or result.schema.types != [pa.int64(), pa.int64()]:
                            raise ValueError(f"Unexpected result schema for {name}")
                        if result.num_rows != 1 or tuple(c[0].as_py() for c in result.columns) != expected:
                            raise ValueError(f"Incorrect match multiplicity or probe sum for {name}")
                    profile = frame.profile()
                if profile["currentMemoryBytes"] or profile["currentSpillBytes"] or any(spill.iterdir()):
                    raise ValueError(f"Retained state after {name}")
                if profile["peakMemoryBytes"] > MEMORY or not profile["spillRuns"]:
                    raise ValueError(f"Expected bounded spill for {name}")
                if "countedReplayBuildRows" in profile:
                    counted = DISTINCT * COPIES if compact and stride == 1 else 0
                    if profile["countedReplayBuildRows"] != counted:
                        raise ValueError(f"Unexpected replay path for {name}")
                cases[name] = {
                    "inputs": inputs,
                    "answer": expected,
                    "first_ms": samples[0],
                    "warm_ms": samples[1:],
                    "median_ms": median(samples[1:]),
                    "profile": profile,
                }
    return {
        "workload": "join-key-counts-v1",
        "versions": {package: version(package) for package in ("repark-dotnet", "pyarrow", "duckdb")},
        "native_identity": json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10)),
        "compact_join_replay": compact,
        "sql": sql,
        "cases": cases,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--no-compact-replay", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-join-counts-") as folder:
        print(json.dumps(measure(Path(folder), args.runs, not args.no_compact_replay), indent=2))


if __name__ == "__main__":
    main()
