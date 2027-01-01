"""Run one supervised Linux TPC-H comparison in both wheel orders.

Invoke as python3 -m tools.benchmarks.run_tpch_matrix from the checkout root. Each
client owns a fresh interpreter, temporary dataset, spills and report.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from time import perf_counter
from typing import Literal

from tools.benchmarks.compare_tpch import (
    MemoryWindow,
    _int,
    _list,
    _object,
    _text,
    compare_artifacts,
    load_artifact,
    validate_artifact,
)

DRIVER = Path(__file__).resolve().with_name("tpch.py")
ORDER = ("a1", "b1", "b2", "a2")
ALL_QUERIES = tuple(range(1, 23))


def check_input_buffer(artifact: object, side: object, label: str) -> None:
    """Validate every client before allowing this one configuration difference across builds."""
    if side not in (None, "a", "b"):
        raise ValueError("Invalid buffer_parquet_input side")
    if not label or label[0] not in ("a", "b"):
        raise ValueError(f"Invalid matrix leg label {label!r}")
    if _object(artifact, "artifact").get("buffer_parquet_input", False) is not (side == label[0]):
        raise ValueError(f"Unexpected buffer_parquet_input for {label}")


def check_matrix_client(reference: object, artifact: object, label: str, buffered: object, added: object) -> None:
    """Check every run against A1, including when replaying synchronized memory evidence."""
    check_input_buffer(artifact, buffered, label)
    expected = _text(added, "expect_added_capability") if added is not None else None
    compare_artifacts(
        reference,
        artifact,
        allow_controls=("buffer_parquet_input",) if buffered else (),
        expect_added_capability=expected if label.startswith("b") else None,
    )


@dataclass(frozen=True)
class Workload:
    scale_factor: float = 0.1
    queries: tuple[int, ...] = ALL_QUERIES
    batch_size: int = 8192
    schema_timings: bool = False

    def __post_init__(self) -> None:
        if isinstance(self.scale_factor, bool) or not 0.001 <= self.scale_factor <= 1:
            raise ValueError("scale-factor must be between 0.001 and 1")
        if type(self.batch_size) is not int or not 1 <= self.batch_size <= 2**31 - 1:
            raise ValueError("batch-size must be a positive 32-bit integer")
        if type(self.schema_timings) is not bool:
            raise ValueError("schema-timings must be a boolean")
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
            *(["--schema-timings"] if self.schema_timings else []),
        ]


@dataclass(frozen=True)
class Mode:
    threads: int = 1
    clients: int = 1
    spill: Literal["off", "default", "bounded"] = "off"
    readers: int | None = None
    duckdb_threads: int | None = None

    @property
    def reference_threads(self) -> int:
        return self.threads if self.duckdb_threads is None else self.duckdb_threads

    @property
    def parquet_parallelism(self) -> int:
        return self.threads if self.readers is None else self.readers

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
        return [
            "--parquet-parallelism",
            str(self.parquet_parallelism),
            "--execution-parallelism",
            size,
            "--duckdb-threads",
            str(self.reference_threads),
            *limits,
        ]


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


def check_plan(
    artifact: object,
    mode: Mode,
    runs: int,
    warm_repeats: int = 1,
    workload: Workload = Workload(),
    profile_repeats: int = 1,
) -> None:
    """Reject a uniformly wrong mode even if every client agrees."""
    if not isinstance(artifact, dict):
        raise ValueError("Expected a TPC-H report")
    if artifact.get("schema_timings", False) is not workload.schema_timings:
        raise ValueError("Unexpected schema_timings in benchmark report")
    batch_size = artifact.get("batch_size", 8192)
    if type(batch_size) is not int or batch_size != workload.batch_size:
        raise ValueError("Unexpected batch_size in benchmark report")
    repeats = artifact.get("warm_repeats", 1)
    if type(repeats) is not int or repeats != warm_repeats:
        raise ValueError("Unexpected warm_repeats in benchmark report")
    if _int(artifact.get("profile_repeats", 1), "profile_repeats", 1) != profile_repeats:
        raise ValueError("Unexpected profile_repeats in benchmark report")
    queries = artifact.get("queries")
    if not isinstance(queries, dict) or list(queries) != list(map(str, workload.queries)):
        raise ValueError("Expected the requested queries in order")
    expected = {
        "runs": runs,
        "phase_timings": True,
        "scale_factor": workload.scale_factor,
        "execution_parallelism": mode.threads,
        "parquet_parallelism": mode.parquet_parallelism,
        "duckdb_threads": mode.reference_threads,
        "repark_dotnet_limits": {
            "spill_enabled": mode.spill != "off",
            "max_memory_bytes": (64 if mode.spill == "bounded" else 256) << 20,
            "max_state_rows": 32768 if mode.spill == "bounded" else 1_000_000,
            "max_spill_bytes": 1 << 30,
        },
    }
    for name, value in expected.items():
        if artifact.get(name) != value:
            raise ValueError(f"Unexpected {name} in benchmark report")


def synchronized_evidence(artifacts: list[object]) -> dict[str, object]:
    """Verify actual action overlap; process lifetimes alone do not prove concurrent demand."""
    for raw in artifacts[1:]:
        compare_artifacts(artifacts[0], raw)
    validated = [validate_artifact(raw) for raw in artifacts]
    if not validated or any(artifact.memory is None for artifact in validated):
        raise ValueError("Synchronized clients require memory phases")
    groups = {artifact.memory.process_group for artifact in validated if artifact.memory is not None}
    if len(groups) != 1:
        raise ValueError("Synchronized clients belong to different process groups")
    reference = validated[0]
    queries = list(reference.queries)
    actions: list[dict[str, object]] = []
    workers: dict[str, object] = {}
    for number in queries:
        per_action: dict[str, list[MemoryWindow]] = {}
        for client, (raw, artifact) in enumerate(zip(artifacts, validated, strict=True)):
            if list(artifact.queries) != queries or artifact.queries[number].output_schema is None:
                raise ValueError("Synchronized clients require matching queries and typed output schemas")
            config = artifact.config
            names = [
                f"session{run}.{phase}"
                for run in range(_int(config["runs"], "runs", 1))
                for phase in (
                    "cold",
                    *(f"warm{i}" for i in range(1, _int(config["warm_repeats"], "warm_repeats", 1) + 1)),
                )
            ] + [f"profile{i}" for i in range(_int(config["profile_repeats"], "profile_repeats", 1))]
            native = _object(_object(_object(raw, "artifact")["queries"], "queries")[number], number)["repark_dotnet"]
            report = _object(native, "repark_dotnet")
            if type(report.get("remaining_spill_files")) is not int or report["remaining_spill_files"] != 0:
                raise ValueError("Missing synchronized spill cleanup evidence")
            observed = _list(report.get("synchronized_actions"), "synchronized_actions")
            if len(observed) != len(names):
                raise ValueError("Incomplete synchronized actions")
            assert artifact.memory is not None
            window = next(item for item in artifact.memory.windows if item.name == f"{number}.repark_dotnet")
            previous = window.start_utc_ns
            for name, item in zip(names, observed, strict=True):
                row = _object(item, "synchronized action")
                if row.get("name") != name:
                    raise ValueError("Unexpected synchronized action order")
                start = _int(row.get("start_utc_ns"), "action start", previous)
                end = _int(row.get("end_utc_ns"), "action end", start + 1)
                if end > window.end_utc_ns:
                    raise ValueError("Synchronized action outside query window")
                previous = end
                per_action.setdefault(name, []).append(MemoryWindow(name, start, end, 0))
            timing = artifact.queries[number].engines["repark_dotnet"]
            workers.setdefault(str(client), {})
            client_workers = _object(workers[str(client)], "worker profiles")
            client_workers[number] = [timing.resources, *timing.additional_resources]
            workers[str(client)] = client_workers
        for name, windows in per_action.items():
            if len(windows) != len(artifacts):
                raise ValueError("Clients executed different synchronized actions")
            start, end = max(w.start_utc_ns for w in windows), min(w.end_utc_ns for w in windows)
            if start >= end:
                raise ValueError(f"Clients did not overlap during Q{number} {name}")
            actions.append({"name": f"{number}.{name}", "start_utc_ns": start, "end_utc_ns": end})
    return {"process_group": groups.pop(), "actions": actions, "worker_profiles": workers}


def run(args: argparse.Namespace, workload: Workload) -> None:
    mode = MODES[args.mode]
    if args.execution_parallelism is not None:
        mode = replace(mode, threads=args.execution_parallelism)
    if args.parquet_parallelism is not None:
        mode = replace(mode, readers=args.parquet_parallelism)
    if args.duckdb_threads is not None:
        mode = replace(mode, duckdb_threads=args.duckdb_threads)
    if args.clients is not None:
        mode = replace(mode, clients=args.clients)
    if args.spill is not None:
        mode = replace(mode, spill=args.spill)
    placements = mode.placements(args.cpus)
    if not set(args.cpus) <= os.sched_getaffinity(0):
        raise ValueError("Requested CPU outside process affinity")
    if os.environ.get("REPARK_CLI") or os.environ.get("QENGINE_CLI"):
        raise ValueError("Unset REPARK_CLI and QENGINE_CLI to use the installed workers")
    if args.expect_added_capability is not None:
        _text(args.expect_added_capability, "expect_added_capability")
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
    buffered = args.buffer_parquet_input
    allowed = ("buffer_parquet_input",) if buffered else ()
    metadata = {
        "mode": args.mode,
        "expect_added_capability": args.expect_added_capability,
        "buffer_parquet_input": buffered,
        "mode_settings": asdict(mode),
        "placements": placements,
        "order": ORDER,
        "interpreters": {key: str(path) for key, path in builds.items()},
        "arguments": arguments,
        "runs": args.runs,
        "warm_repeats": args.warm_repeats,
        "profile_repeats": args.profile_repeats,
        "synchronize_clients": args.synchronize_clients,
    }
    (root / "plan.json").write_text(json.dumps(metadata, indent=2))
    env = dict(os.environ, DOTNET_PROCESSOR_COUNT=str(mode.threads), OMP_NUM_THREADS="1", ARROW_IO_THREADS="1")
    origin = perf_counter()

    def client(label: str, index: int, synchronize: Path | None) -> Interval:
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
            "--profile-repeats",
            str(args.profile_repeats),
            *(
                [
                    "--memory-phases",
                    "--synchronize-directory",
                    str(synchronize),
                    "--synchronize-client",
                    str(index),
                    "--synchronize-clients",
                    str(mode.clients),
                    "--synchronize-timeout",
                    str(args.synchronize_timeout),
                ]
                if synchronize is not None
                else []
            ),
            *arguments,
            *(["--buffer-parquet-input"] if buffered == label[0] else []),
            "--output",
            str(root / f"{name}.json"),
        ]
        with (root / f"{name}.log").open("x") as log:
            start = perf_counter() - origin
            try:
                subprocess.run(command, stdout=subprocess.DEVNULL, stderr=log, env=env, check=True)
            except BaseException:
                if synchronize is not None:
                    (synchronize / "aborted").touch()
                raise
            return Interval(start, perf_counter() - origin)

    reference: object | None = None
    candidate_reference: object | None = None
    for label in ORDER:
        with tempfile.TemporaryDirectory(prefix=f"sync-{label}-", dir=root) as directory:
            synchronize = Path(directory) if args.synchronize_clients else None
            with ThreadPoolExecutor(max_workers=mode.clients) as pool:
                futures = [pool.submit(client, label, i, synchronize) for i in range(mode.clients)]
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
        artifacts: list[object] = []
        for i in range(mode.clients):
            artifact = load_artifact(root / f"{label}-{i}.json")
            artifacts.append(artifact)
            if reference is None:
                reference = artifact
            check_plan(artifact, mode, args.runs, args.warm_repeats, workload, args.profile_repeats)
            check_matrix_client(reference, artifact, label, buffered, args.expect_added_capability)
            if label.startswith("b"):
                if candidate_reference is None:
                    candidate_reference = artifact
                else:
                    compare_artifacts(candidate_reference, artifact)
        if args.synchronize_clients:
            evidence = synchronized_evidence(artifacts)
            (root / f"{label}-memory.json").write_text(json.dumps(evidence, indent=2, allow_nan=False))
        print(f"{args.mode} {label} verified in {elapsed:.2f}s", flush=True)
    for pair in ("1", "2"):
        for i in range(mode.clients):
            name = f"{pair}-{i}"
            report = compare_artifacts(
                load_artifact(root / f"a{name}.json"),
                load_artifact(root / f"b{name}.json"),
                allow_controls=allowed,
                expect_added_capability=args.expect_added_capability,
            )
            (root / f"pair-{name}.json").write_text(json.dumps(report, indent=2, allow_nan=False))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True, help="Baseline wheel's Python executable")
    parser.add_argument("--candidate", type=Path, required=True, help="Candidate wheel's Python executable")
    parser.add_argument("--expect-added-capability", help="Require exactly this additional candidate worker capability")
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument(
        "--execution-parallelism", type=int, choices=range(1, 9), help="CPUs and execution lanes per client"
    )
    parser.add_argument(
        "--parquet-parallelism", type=int, choices=range(1, 9), help="Readers per client, independently of CPUs"
    )
    parser.add_argument(
        "--duckdb-threads", type=int, choices=range(1, 9), help="DuckDB threads per client, matching lanes by default"
    )
    parser.add_argument("--clients", type=int, choices=range(1, 9), help="Independent local clients")
    parser.add_argument(
        "--buffer-parquet-input",
        choices=("a", "b"),
        help="Enable input buffering on just A (baseline) or B (candidate)",
    )
    parser.add_argument("--spill", choices=("off", "default", "bounded"), help="Override the mode's spill policy")
    parser.add_argument(
        "--synchronize-clients", action="store_true", help="Gate every RePark .NET action and verify actual overlap"
    )
    parser.add_argument(
        "--synchronize-timeout", type=float, default=120, help="Maximum barrier wait in seconds, at most 3600"
    )
    parser.add_argument(
        "--cpus", type=int, nargs="+", required=True, help="Available logical CPUs, in preference order"
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="New directory for reports")
    parser.add_argument("--runs", type=int, default=2, help="Independent sessions per engine and query")
    parser.add_argument("--warm-repeats", type=int, default=1, help="Timed repeats after each session's cold action")
    parser.add_argument("--profile-repeats", type=int, choices=range(1, 129), default=1)
    parser.add_argument("--scale-factor", type=float, default=0.1, help="TPC-H scale from 0.001 to 1 (default 0.1)")
    parser.add_argument("--batch-size", type=int, default=8192, help="RePark .NET logical rows per batch")
    parser.add_argument(
        "--schema-timings", action="store_true", help="Time Arrow schema arrival separately from the first batch"
    )
    parser.add_argument("--queries", help="Ordered comma-separated query numbers (default all 22)")
    args = parser.parse_args()
    if min(args.runs, args.warm_repeats) < 1:
        parser.error("--runs and --warm-repeats must be positive")
    if args.expect_added_capability is not None and not args.expect_added_capability:
        parser.error("--expect-added-capability must be a nonempty string")
    if not math.isfinite(args.synchronize_timeout) or not 0 < args.synchronize_timeout <= 3600:
        parser.error("--synchronize-timeout must be finite and between 0 and 3600 seconds")
    try:
        queries = tuple(map(int, args.queries.split(","))) if args.queries is not None else ALL_QUERIES
        workload = Workload(args.scale_factor, queries, args.batch_size, schema_timings=args.schema_timings)
    except ValueError as exc:
        parser.error(str(exc))
    run(args, workload)


if __name__ == "__main__":
    main()
