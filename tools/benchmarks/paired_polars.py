"""Opt-in paired RePark .NET/Polars comparison of the unchanged engines.py grouped query."""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import TextIO, cast

# Support direct invocation as well as importing the benchmark from tests.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tools.benchmarks.paired_groups import GROUPS, ROW_GROUP_SIZE, Object, expected, generate, sha256, verify
from tools.benchmarks.paired_groups import Runner as BaseRunner


def sql_for(rows: int) -> str:
    return f"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM numbers WHERE v >= {rows // 2} GROUP BY k"


def sample_order(iteration: int, names: list[str]) -> list[str]:
    start = iteration % len(names)
    return names[start:] + names[:start]


def emit(data: Object) -> None:
    print(json.dumps(data, allow_nan=False), flush=True)


def worker(name: str, path: Path, rows: int, workers: int) -> None:
    metadata: Object = {
        "python": sys.version,
        "python_executable": sys.executable,
        "pyarrow": version("pyarrow"),
        "input_sha256": sha256(path),
        "workers_requested": workers,
    }
    with ExitStack() as cleanup:
        if name == "polars":
            import polars as pl

            lazy = pl.scan_parquet(path)

            def polars_query() -> pl.LazyFrame:
                return (
                    lazy.filter(pl.col("v") >= rows // 2)
                    .group_by("k")
                    .agg(pl.len().alias("n"), pl.col("v").sum().alias("total"))
                )

            metadata.update({"polars": version("polars"), "polars_threads": pl.thread_pool_size()})
            if pl.thread_pool_size() != workers:
                raise ValueError("Polars thread pool disagrees with requested worker count")

            def query() -> list[tuple[int, int, int]]:
                return cast(list[tuple[int, int, int]], polars_query().collect().rows())

            def profile() -> Object:
                return {"optimized_plan": polars_query().explain(optimized=True)}

        else:
            from repark_dotnet import Session
            from repark_dotnet._transport import _host_command

            command = _host_command()
            native = json.loads(subprocess.check_output([*command, "--identity"], timeout=10))
            reuse_pages = name != "repark_dotnet_no_page_reuse"
            session = cleanup.enter_context(
                Session(
                    reuse_worker=True,
                    parquet_parallelism=workers,
                    execution_parallelism=workers,
                    reuse_parquet_pages=reuse_pages,
                )
            )
            session.read.parquet(path).createOrReplaceTempView("numbers")
            sql = sql_for(rows)
            metadata.update(
                {
                    "repark_dotnet": version("repark-dotnet"),
                    "native_identity": native,
                    "native_command": command,
                    "native_sha256": sha256(Path(command[-1])),
                    "reuse_parquet_pages": reuse_pages,
                    "reuse_worker": True,
                }
            )

            def query() -> list[tuple[int, int, int]]:
                return [(r["k"], r["n"], r["total"]) for r in session.sql(sql).collect()]

            def profile() -> Object:
                result = session.sql(sql).profile()
                if (
                    result["outputRows"] != len(expected(rows))
                    or result["currentMemoryBytes"]
                    or result["currentSpillBytes"]
                ):
                    raise ValueError("Profile reported incorrect cardinality or unreleased query state")
                return cast(Object, result)

        emit(metadata)
        for line in sys.stdin:
            action = json.loads(line)
            if action == "close":
                return
            if action == "query":
                before = perf_counter()
                actual = query()
                elapsed = perf_counter() - before
                verify(actual, rows)
                emit({"seconds": elapsed, "verified": True})
            elif action == "profile":
                emit({"profile": profile()})
            else:
                raise ValueError(f"Unknown worker action: {action}")


class Runner(BaseRunner):
    """Isolate imports/thread pools; reuse only a process, never a query result."""

    def __init__(self, name: str, python: Path, path: Path, rows: int, workers: int) -> None:
        environment = os.environ.copy()
        environment["PYTHONNOUSERSITE"] = "1"
        for variable in ("POLARS_MAX_THREADS", "RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS"):
            environment[variable] = str(workers)
        self.process = subprocess.Popen(
            [str(python), str(Path(__file__).resolve()), "--worker", name, str(path), str(rows), str(workers)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env=environment,
        )
        self.input = cast(TextIO, self.process.stdin)
        self.output = cast(TextIO, self.process.stdout)
        try:
            self.metadata = self.receive()
        except BaseException:
            self.close()
            raise


def checked_query(runner: Runner) -> float:
    result = runner.request("query")
    if result.get("verified") is not True:
        raise ValueError("Comparison worker did not verify its result")
    return float(cast(float, result["seconds"]))


def compare(
    path: Path,
    rows: int,
    samples: int,
    warmups: int,
    workers: int,
    python: Path,
    compare_no_page_reuse: bool = False,
) -> Object:
    if samples < 1 or warmups < 1 or rows < 1 or workers < 1:
        raise ValueError("Rows, workers, samples and warmups must be positive")
    names = ["repark_dotnet", "polars"]
    if compare_no_page_reuse:
        names.append("repark_dotnet_no_page_reuse")
    input_hash = sha256(path)
    cold: dict[str, list[float]] = {name: [] for name in names}
    warm: dict[str, list[float]] = {name: [] for name in names}
    warmup: dict[str, list[float]] = {name: [] for name in names}
    cold_metadata: dict[str, list[Object]] = {name: [] for name in names}
    orders = [sample_order(i, names) for i in range(samples)]

    def check_input(runner: Runner) -> None:
        if runner.metadata.get("input_sha256") != input_hash:
            raise ValueError("Comparison workers observed different input files")

    # Every cold sample has its own process/session and exactly one timed action.
    for order in orders:
        for name in order:
            runner = Runner(name, python, path, rows, workers)
            try:
                check_input(runner)
                cold[name].append(checked_query(runner))
                cold_metadata[name].append(runner.metadata)
            finally:
                runner.close()
    variants: Object = {}
    with ExitStack() as cleanup:
        runners: dict[str, Runner] = {}
        for name in names:
            runner = Runner(name, python, path, rows, workers)
            cleanup.callback(runner.close)
            runners[name] = runner
            check_input(runner)
        for iteration in range(warmups):
            for name in sample_order(iteration, names):
                warmup[name].append(checked_query(runners[name]))
        for order in orders:
            for name in order:
                warm[name].append(checked_query(runners[name]))
        # Profiles run only after every timed action, outside all sample timers.
        for name, runner in runners.items():
            variants[name] = {
                **runner.metadata,
                "cold_process_metadata": cold_metadata[name],
                "cold_sample_seconds": cold[name],
                "cold_median_seconds": median(cold[name]),
                "warmup_seconds": warmup[name],
                "warm_sample_seconds": warm[name],
                "warm_median_seconds": median(warm[name]),
                **runner.request("profile"),
            }
    if sha256(path) != input_hash:
        raise ValueError("Input changed during comparison")
    return {
        "workload": "engines-integer-groups-v1",
        "verified": True,
        "sql": sql_for(rows),
        "polars_action": "scan_parquet.filter(v >= rows//2).group_by(k).agg(len AS n, sum(v) AS total).collect().rows()",
        "rows": rows,
        "groups": GROUPS,
        "output_groups": len(expected(rows)),
        "workers": workers,
        "samples": samples,
        "warmups": warmups,
        "cold_scope": "first query in a fresh process/session; imports and session setup excluded; OS caches not flushed",
        "warm_scope": "independent persistent sessions after per-engine warmups; full query rebuilt and executed each time",
        "cold_sample_order": orders,
        "warmup_order": [sample_order(i, names) for i in range(warmups)],
        "warm_sample_order": orders,
        "variants": variants,
        "repark_dotnet_over_polars": {
            "cold": median(cold["repark_dotnet"]) / median(cold["polars"]),
            "warm": median(warm["repark_dotnet"]) / median(warm["polars"]),
        },
        "input": {
            "sha256": input_hash,
            "bytes": path.stat().st_size,
            "row_group_size": ROW_GROUP_SIZE,
            "generator": "v=range(rows), k=v%128",
            "schema": "k:int64,v:int64",
            "pyarrow": version("pyarrow"),
        },
        "host": {"platform": platform.platform(), "machine": platform.machine(), "node": platform.node()},
    }


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        worker(sys.argv[2], Path(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=4)
    parser.add_argument("--warmups", type=int, default=3)
    parser.add_argument("--samples", "--runs", type=int, default=11)
    parser.add_argument("--compare-no-page-reuse", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.rows <= 100_000_000 or args.warmups < 1 or args.samples < 1:
        parser.error("Specify 1 to 100,000,000 rows, at least one warmup and at least one sample")
    if not args.python.is_absolute() or not args.python.is_file() or not os.access(args.python, os.X_OK):
        parser.error("--python must name an absolute executable file")
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-paired-polars-") as folder:
        path = Path(folder) / "numbers.parquet"
        generate(path, args.rows)
        report = compare(
            path, args.rows, args.samples, args.warmups, args.workers, args.python, args.compare_no_page_reuse
        )
        args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(args.output), "repark_dotnet_over_polars": report["repark_dotnet_over_polars"]}))


if __name__ == "__main__":
    main()
