"""Run one supervised Linux TPC-H comparison in both wheel orders.

Invoke as python3 -m tools.benchmarks.run_tpch_matrix from the checkout root. Each
client owns a fresh interpreter, temporary dataset, spills and report.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from time import perf_counter
from typing import Literal

from tools.benchmarks.compare_tpch import compare_artifacts, load_artifact

DRIVER = Path(__file__).resolve().with_name("tpch.py")
ORDER = ("a1", "b1", "b2", "a2")
ALL_QUERIES = tuple(range(1, 23))


@dataclass(frozen=True)
class Workload:
    scale_factor: float = 0.1
    queries: tuple[int, ...] = ALL_QUERIES
    batch_size: int = 8192

    def __post_init__(self) -> None:
        if not 0.001 <= self.scale_factor <= 1:
            raise ValueError("scale-factor must be between 0.001 and 1")
        if type(self.batch_size) is not int or not 1 <= self.batch_size <= 2**31 - 1:
            raise ValueError("batch-size must be a positive 32-bit integer")
        selected = set(self.queries)
        if not selected or len(selected) != len(self.queries) or selected.difference(ALL_QUERIES):
            raise ValueError("select unique query numbers from 1 through 22")

    def arguments(self) -> list[str]:
        return [
            "--scale-factor",
            str(self.scale_factor),
            "--queries",
            ",".join(map(str, self.queries)),
            "--batch-size",
            str(self.batch_size),
        ]


@dataclass(frozen=True)
class Mode:
    threads: int = 1
    clients: int = 1
    spill: Literal["off", "default", "bounded"] = "off"

    def placements(self, cpus: list[int]) -> list[list[int]]:
        width = self.threads
        if len(set(cpus)) != len(cpus) or len(cpus) < width * self.clients:
            raise ValueError(f"Supply at least {width * self.clients} distinct CPUs")
        return [cpus[i * width : (i + 1) * width] for i in range(self.clients)]

    def arguments(self) -> list[str]:
        size = str(self.threads)
        limits = ["--no-spill"] if self.spill == "off" else []
        if self.spill == "bounded":
            limits = ["--max-memory-bytes", str(64 << 20), "--max-state-rows", "32768"]
        return ["--parquet-parallelism", size, "--execution-parallelism", size, "--duckdb-threads", size, *limits]


MODES = {
    "serial": Mode(),
    "parallel": Mode(threads=4),
    "spill": Mode(spill="default"),
    "parallel-spill": Mode(threads=4, spill="default"),
    "bounded": Mode(spill="bounded"),
    "concurrent": Mode(clients=2),
}


@dataclass(frozen=True)
class Interval:
    start: float
    end: float


def overlap(times: list[Interval]) -> float:
    duration = min(t.end for t in times) - max(t.start for t in times)
    if duration <= 0:
        raise RuntimeError("Clients did not overlap")
    return duration


def check_plan(artifact: object, mode: Mode, runs: int, warm_repeats: int = 1, workload: Workload = Workload()) -> None:
    """Reject a uniformly wrong mode even if every client agrees."""
    if not isinstance(artifact, dict):
        raise ValueError("Expected a TPC-H report")
    batch_size = artifact.get("batch_size", 8192)
    if type(batch_size) is not int or batch_size != workload.batch_size:
        raise ValueError("Unexpected batch_size in benchmark report")
    repeats = artifact.get("warm_repeats", 1)
    if type(repeats) is not int or repeats != warm_repeats:
        raise ValueError("Unexpected warm_repeats in benchmark report")
    queries = artifact.get("queries")
    if not isinstance(queries, dict) or list(queries) != list(map(str, workload.queries)):
        raise ValueError("Expected the requested queries in order")
    expected = {
        "runs": runs,
        "phase_timings": True,
        "scale_factor": workload.scale_factor,
        "execution_parallelism": mode.threads,
        "parquet_parallelism": mode.threads,
        "duckdb_threads": mode.threads,
        "qengine_limits": {
            "spill_enabled": mode.spill != "off",
            "max_memory_bytes": (64 if mode.spill == "bounded" else 256) << 20,
            "max_state_rows": 32768 if mode.spill == "bounded" else 1_000_000,
            "max_spill_bytes": 1 << 30,
        },
    }
    for name, value in expected.items():
        if artifact.get(name) != value:
            raise ValueError(f"Unexpected {name} in benchmark report")


def run(args: argparse.Namespace, workload: Workload) -> None:
    mode = MODES[args.mode]
    placements = mode.placements(args.cpus)
    if not set(args.cpus) <= os.sched_getaffinity(0):
        raise ValueError("Requested CPU outside process affinity")
    if os.environ.get("QENGINE_CLI"):
        raise ValueError("Unset QENGINE_CLI to use the installed workers")
    # Preserve virtualenv symlinks. Resolving an interpreter symlink can
    # silently switch both clients back to the system installation.
    builds = {"a": args.baseline.absolute(), "b": args.candidate.absolute()}
    if builds["a"] == builds["b"]:
        raise ValueError("Use two distinct wheel environments")
    for interpreter in builds.values():
        if not interpreter.is_file() or not os.access(interpreter, os.X_OK):
            raise ValueError(f"Missing executable interpreter {interpreter}")
    root: Path = args.output_dir
    root.mkdir(parents=True, exist_ok=False)
    arguments = workload.arguments() + mode.arguments()
    metadata = {
        "mode": args.mode,
        "placements": placements,
        "order": ORDER,
        "interpreters": {key: str(path) for key, path in builds.items()},
        "arguments": arguments,
        "runs": args.runs,
        "warm_repeats": args.warm_repeats,
    }
    (root / "plan.json").write_text(json.dumps(metadata, indent=2))
    env = dict(os.environ, DOTNET_PROCESSOR_COUNT=str(mode.threads), OMP_NUM_THREADS="1", ARROW_IO_THREADS="1")
    origin = perf_counter()

    def client(label: str, index: int) -> Interval:
        name = f"{label}-{index}"
        command = [
            "taskset",
            "-c",
            ",".join(map(str, placements[index])),
            str(builds[label[0]]),
            "-I",
            str(DRIVER),
            "--runs",
            str(args.runs),
            "--warm-repeats",
            str(args.warm_repeats),
            "--phase-timings",
            *arguments,
            "--output",
            str(root / f"{name}.json"),
        ]
        with (root / f"{name}.log").open("x") as log:
            start = perf_counter() - origin
            subprocess.run(command, stdout=subprocess.DEVNULL, stderr=log, env=env, check=True)
            return Interval(start, perf_counter() - origin)

    reference: object | None = None
    for label in ORDER:
        with ThreadPoolExecutor(max_workers=mode.clients) as pool:
            futures = [pool.submit(client, label, i) for i in range(mode.clients)]
            intervals = [f.result() for f in futures]
        elapsed = max(t.end for t in intervals) - min(t.start for t in intervals)
        timing = {
            "elapsed_seconds": elapsed,
            "overlap_seconds": overlap(intervals) if mode.clients > 1 else None,
            "clients": [asdict(t) for t in intervals],
        }
        (root / f"{label}-timing.json").write_text(json.dumps(timing, indent=2))
        # One common reference checks the two repeats and every concurrent
        # client for input drift. Persist the actual A/B pairs separately.
        for i in range(mode.clients):
            artifact = load_artifact(root / f"{label}-{i}.json")
            if reference is None:
                reference = artifact
            check_plan(artifact, mode, args.runs, args.warm_repeats, workload)
            compare_artifacts(reference, artifact)
        print(f"{args.mode} {label} verified in {elapsed:.2f}s", flush=True)
    for pair in ("1", "2"):
        for i in range(mode.clients):
            name = f"{pair}-{i}"
            report = compare_artifacts(load_artifact(root / f"a{name}.json"), load_artifact(root / f"b{name}.json"))
            (root / f"pair-{name}.json").write_text(json.dumps(report, indent=2, allow_nan=False))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True, help="Baseline wheel's Python executable")
    parser.add_argument("--candidate", type=Path, required=True, help="Candidate wheel's Python executable")
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument(
        "--cpus", type=int, nargs="+", required=True, help="Available logical CPUs, in preference order"
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="New directory for reports")
    parser.add_argument("--runs", type=int, default=2, help="Independent sessions per engine and query")
    parser.add_argument("--warm-repeats", type=int, default=1, help="Timed repeats after each session's cold action")
    parser.add_argument("--scale-factor", type=float, default=0.1, help="TPC-H scale from 0.001 to 1 (default 0.1)")
    parser.add_argument("--batch-size", type=int, default=8192, help="QEngine logical rows per batch")
    parser.add_argument("--queries", help="Ordered comma-separated query numbers (default all 22)")
    args = parser.parse_args()
    if min(args.runs, args.warm_repeats) < 1:
        parser.error("--runs and --warm-repeats must be positive")
    try:
        queries = tuple(map(int, args.queries.split(","))) if args.queries is not None else ALL_QUERIES
        workload = Workload(args.scale_factor, queries, args.batch_size)
    except ValueError as exc:
        parser.error(str(exc))
    run(args, workload)


if __name__ == "__main__":
    main()
