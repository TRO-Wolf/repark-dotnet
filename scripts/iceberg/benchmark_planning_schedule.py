"""Measure small plans and Linux scheduling counters for one local RePark worker."""

from __future__ import annotations

import argparse
import json
import os
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from benchmark_projection_binding import ROWS, chain
from benchmark_repeated_pruning import fixture
from repark_dotnet import Session
from test_nested_projection import TABLE

SAMPLES = 30
Counters = tuple[int, int, int, int]


def snapshot(pid: int) -> dict[int, Counters]:
    """Read per-thread counters outside the timed loop. Threads can exit during enumeration."""
    counters = {}
    for task in Path(f"/proc/{pid}/task").iterdir():
        try:
            cpu, waiting, slices = map(int, (task / "schedstat").read_text().split())
            migrations = next(
                int(line.split(":")[1])
                for line in (task / "sched").read_text().splitlines()
                if line.split(":")[0].strip() == "se.nr_migrations"
            )
        except (FileNotFoundError, ProcessLookupError):
            continue
        counters[int(task.name)] = (cpu, waiting, slices, migrations)
    return counters


def delta(before: dict[int, Counters], after: dict[int, Counters]) -> dict[str, int]:
    shared = before.keys() & after.keys()
    if not shared:
        raise RuntimeError("The worker exited during the sample")
    result = {
        label: sum(after[tid][i] - before[tid][i] for tid in shared)
        for i, label in enumerate(("cpu_ns", "wait_ns", "slices", "migrations"))
    }
    result["unmatched_threads"] = len(before.keys() ^ after.keys())
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--separate", action="store_true", help="Reserve the first allowed CPU for the Python driver")
    args = parser.parse_args()
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 2:
        parser.error("Run under taskset with at least two logical CPUs")
    driver = allowed[:1] if args.separate else allowed
    worker = allowed[1:] if args.separate else allowed
    # Set the mask before launching the worker so all of its threads inherit it.
    os.sched_setaffinity(0, worker)
    with TemporaryDirectory() as root, Session(reuse_worker=True, parquet_parallelism=4) as session:
        store, path, expected = fixture(Path(root), row_count=ROWS)
        digest = sha256(path.read_bytes()).hexdigest()
        session.register_catalog("local", store.catalog)
        parquet = session.read.parquet(path)
        iceberg = session.read.iceberg(TABLE)
        assert chain(parquet, 0).toArrow().equals(expected)
        slot = session._worker
        assert slot is not None and slot._process is not None
        pid = slot._process.pid
        os.sched_setaffinity(0, driver)
        for label, frame in (("parquet", parquet), ("iceberg", iceberg)):
            for depth in (0, 1, 8, 16):
                query = chain(frame, depth)
                assert query.toArrow().equals(expected)
                for _ in range(3):
                    assert query.explain()
                elapsed = []
                before = snapshot(pid)
                for _ in range(SAMPLES):
                    start = perf_counter_ns()
                    plan = query.explain()
                    elapsed.append(perf_counter_ns() - start)
                    assert plan
                after = snapshot(pid)
                assert slot._process.pid == pid
                print(
                    json.dumps(
                        dict(
                            version=version("repark-dotnet"),
                            source=label,
                            depth=depth,
                            sha256=digest,
                            driver_cpus=driver,
                            worker_cpus=worker,
                            explain_ns=elapsed,
                            median_ns=median(elapsed),
                            worker=delta(before, after),
                        )
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
