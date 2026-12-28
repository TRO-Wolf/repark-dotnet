"""Paired TPC-H worker residency diagnostic. The release arm uses its own disposable process."""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
from time import perf_counter_ns, sleep
from typing import Any, TypedDict
from uuid import uuid4

from repark_dotnet import Session
from repark_dotnet._transport import _host_command, text_result

from tools.benchmarks import proc_memory, tpch
from tools.benchmarks import tpch_cold_actions as cold

_REQUEST_SECONDS = 90
_CURRENT = (
    "currentMemoryBytes",
    "currentSpillBytes",
    "currentParquetQueuedBatches",
    "currentParquetQueuedBytes",
    "currentParquetReaderPoolBytes",
    "currentParquetSlicedParentBytes",
)
_PEAKS = (
    "peakMemoryBytes",
    "peakSpillBytes",
    "parquetQueuedBatches",
    "parquetQueuedBytes",
    "peakParquetQueuedBatches",
    "peakParquetQueuedBytes",
    "peakParquetReaderPoolBytes",
    "peakParquetSlicedParentBytes",
)


class _Settings(TypedDict):
    batch_size: int
    max_state_rows: int
    max_memory_bytes: int
    max_spill_bytes: int
    execution_parallelism: int
    parquet_parallelism: int
    timeout_seconds: float


_SETTINGS = _Settings(
    batch_size=8192,
    max_state_rows=tpch.STATE_ROWS,
    max_memory_bytes=tpch.MEMORY_BYTES,
    max_spill_bytes=tpch.SPILL_BYTES,
    execution_parallelism=4,
    parquet_parallelism=4,
    timeout_seconds=_REQUEST_SECONDS,
)


def counter(obj: dict[str, Any], key: str) -> int:
    value = obj.get(key)
    if type(value) is not int or value < 0:
        raise ValueError(f"Invalid worker counter {key}")
    return value


def observe(
    session: Session,
    pid: int,
    *,
    release: bool = False,
    memory_mappings: bool = False,
    process_start_ticks: int | None = None,
) -> dict[str, Any]:
    if cold.worker_pid(session) != pid:
        raise ValueError("Worker changed before memory observation")
    mapping_ticks: int | None = None
    if memory_mappings:
        try:
            mapping_ticks = proc_memory.process_start_ticks(pid)
        except (OSError, ValueError):
            raise ValueError("Cannot verify worker identity before mapping observation") from None
        if process_start_ticks is not None and mapping_ticks != process_start_ticks:
            raise ValueError("Worker changed before mapping observation")
    request = {
        "version": 3,
        "action": "workerMemory",
        "queryId": str(uuid4()),
        "options": {"timeoutMilliseconds": _REQUEST_SECONDS * 1000},
        "releaseUnused": release,
    }
    start = perf_counter_ns()
    raw = text_result(request, worker=session._worker)
    end = perf_counter_ns()
    data = json.loads(raw)
    if not isinstance(data, dict) or counter(data, "workerPid") != pid or cold.worker_pid(session) != pid:
        raise ValueError("Worker changed during memory observation")
    if data.get("scope") != "process_snapshot" or data.get("releaseUnusedRequested") is not release:
        raise ValueError("Unexpected memory observation scope or release flag")
    cost = data.get("releaseMilliseconds")
    if (
        isinstance(cost, bool)
        or not isinstance(cost, (int, float))
        or not math.isfinite(cost)
        or cost < 0
        or (not release and cost != 0)
    ):
        raise ValueError("Invalid release cost")
    if not counter(data, "residentBytes") or not counter(data, "processPeakResidentBytes"):
        raise ValueError("Missing worker residency")
    for key in ("managedEstimateBytes", "lastGcIndex", "lastGcHeapBytes", "lastGcCommittedBytes"):
        counter(data, key)
    pool = data.get("defaultPool")
    if not isinstance(pool, dict) or not isinstance(pool.get("backendName"), str) or not pool["backendName"]:
        raise ValueError("Missing default memory pool")
    for key in ("bytesAllocated", "maxMemory", "totalBytesAllocated", "numAllocations"):
        counter(pool, key)
    result = {**data, "start_ns": start, "end_ns": end}
    if mapping_ticks is not None:
        result["memory_mappings"] = proc_memory.mapping_snapshot(pid, mapping_ticks)
        if cold.worker_pid(session) != pid:
            raise ValueError("Worker changed during mapping observation")
    return result


def profile_summary(profile: dict[str, Any]) -> dict[str, int]:
    result = {key: counter(profile, key) for key in (*_CURRENT, *_PEAKS)}
    if any(result[key] for key in _CURRENT):
        raise ValueError("Profile retained query resources")
    for unit in ("Batches", "Bytes"):
        if result[f"peakParquetQueued{unit}"] > result[f"parquetQueued{unit}"]:
            raise ValueError("Queue peak exceeded published total")
    return result


@dataclass(frozen=True)
class Trial:
    index: int
    directory: Path | None = None
    client: int | None = None
    query: int = 18

    @property
    def release(self) -> bool:
        # Counterbalance time and placement. Each pair has exactly one release.
        return (self.index in (1, 2)) != (self.client == 1)

    def wait(self, stage: str) -> None:
        if self.directory is not None and self.client is not None:
            tpch.query_barrier(self.directory, f"q{self.query}.{self.index}.{stage}", self.client, 2, 120)


def sample(
    root: Path,
    columns: list[str],
    expected: tpch.Rows,
    schema: list[dict[str, object]] | None,
    *,
    trial: Trial,
    settings: _Settings | None = None,
    warm_repeats: int,
    track_warm_memory: bool,
    memory_mappings: bool = False,
    idle_seconds: float = 0.2,
    pre_release_idle_seconds: float | None = None,
) -> tuple[dict[str, Any], list[dict[str, object]]]:
    workload = tpch.QUERIES[trial.query]
    spill = root / "spill"
    spill.mkdir(exist_ok=True)
    actions: list[dict[str, object]] = []
    ticks = int(os.sysconf("SC_CLK_TCK"))
    pid: int | None = None
    process_start_ticks: int | None = None
    after_pre_release_idle: dict[str, Any] | None = None

    def read_memory(session: Session, pid: int, *, release: bool = False) -> dict[str, Any]:
        nonlocal process_start_ticks
        reading = observe(
            session,
            pid,
            release=release,
            memory_mappings=memory_mappings,
            process_start_ticks=process_start_ticks,
        )
        if memory_mappings:
            process_start_ticks = counter(reading["memory_mappings"], "expected_process_start_ticks")
        return reading

    with Session(**(_SETTINGS if settings is None else settings), spill_directory=spill, reuse_worker=True) as session:
        for name in workload.tables:
            session.read.parquet(root / f"{name}.parquet").createOrReplaceTempView(name)
        if cold.worker_pid(session) is not None:
            raise ValueError("Expected an unstarted worker")
        for index in range(warm_repeats + 2):
            revisit = index == warm_repeats + 1
            trial.wait(f"action{index}")
            table, rows, action = cold.query_action(session, workload.sql, ticks)
            schema = tpch.output_schema(table.schema, schema)
            names = table.column_names
            normalized = tpch.normalize(
                (tuple(row[name] for name in names) for row in rows), names, workload.six_place_results, oracle=False
            )
            tpch.check(names, normalized, columns, expected)
            actions.append({"kind": "revisit" if revisit else "warm" if index else "first", **action})
            current = cold.worker_pid(session)
            if current is None or (pid is not None and pid != current):
                raise ValueError("Expected the same worker throughout a sample")
            pid = current
            if index == 0:
                primed = read_memory(session, pid)
            elif index == warm_repeats:
                before = read_memory(session, pid)
                if pre_release_idle_seconds is not None:
                    sleep(pre_release_idle_seconds)
                    after_pre_release_idle = read_memory(session, pid)
                event = read_memory(session, pid, release=trial.release)
                sleep(idle_seconds)
                settled = read_memory(session, pid)
            elif track_warm_memory and not revisit:
                actions[-1]["memory_after"] = read_memory(session, pid)
        if pid is None or schema is None:
            raise ValueError("Missing worker or output schema")
        after = read_memory(session, pid)
        trial.wait("profile")
        profile = profile_summary(session.sql(workload.sql).profile())
        if cold.worker_pid(session) != pid:
            raise ValueError("Worker changed during profile")
    if any(spill.iterdir()):
        raise ValueError("Spill files survived worker shutdown")
    result = {
        "arm": "release" if trial.release else "control",
        "actions": actions,
        "primed": primed,
        "before": before,
        "event": event,
        "settled": settled,
        "after_revisit": after,
        "separate_profile": profile,
    }
    if after_pre_release_idle is not None:
        result["after_pre_release_idle"] = after_pre_release_idle
    return result, schema


def idle_seconds(value: str) -> float:
    seconds = float(value)
    if not math.isfinite(seconds) or not 0 <= seconds <= 3600:
        raise argparse.ArgumentTypeError("Expected finite idle seconds between 0 and 3600")
    return seconds


def pre_release_idle_seconds(value: str) -> float:
    seconds = idle_seconds(value)
    if seconds == 0:
        raise argparse.ArgumentTypeError("Expected pre-release idle seconds greater than zero")
    return seconds


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", type=int, choices=sorted(tpch.QUERIES), default=18)
    parser.add_argument("--max-memory-bytes", type=int, default=tpch.MEMORY_BYTES)
    parser.add_argument("--max-state-rows", type=int, default=tpch.STATE_ROWS)
    parser.add_argument("--scale-factor", type=float, default=0.01)
    parser.add_argument("--warm-repeats", type=int, default=3)
    parser.add_argument("--track-warm-memory", action="store_true", help="Also sample between intermediate warm calls")
    parser.add_argument("--memory-mappings", action="store_true", help="Add sanitized per-worker Linux smaps summaries")
    parser.add_argument(
        "--idle-seconds",
        type=idle_seconds,
        default=0.2,
        help="Pause after the event before settled (0..3600; default 0.2)",
    )
    parser.add_argument(
        "--pre-release-idle-seconds",
        type=pre_release_idle_seconds,
        help="Also pause and take a read-only snapshot before the release/control event (greater than 0, at most 3600)",
    )
    parser.add_argument("--synchronize-directory", type=Path, help="Fresh shared directory for two local clients")
    parser.add_argument("--client", choices=(0, 1), type=int)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if sys.platform != "linux" or os.getenv("REPARK_CLI") or os.getenv("QENGINE_CLI"):
        parser.error("Use the installed wheel on Linux with REPARK_CLI and QENGINE_CLI unset")
    if not 0.001 <= args.scale_factor <= 1 or args.warm_repeats < 1:
        parser.error("Expected SF0.001 through SF1 and at least one warm action")
    if not 1 <= args.max_state_rows <= 2**31 - 1:
        parser.error("--max-state-rows must be a positive 32-bit integer")
    if not 1 <= args.max_memory_bytes <= 2**63 - 1:
        parser.error("--max-memory-bytes must be a positive 64-bit integer")
    settings = _SETTINGS.copy()
    settings["max_memory_bytes"] = args.max_memory_bytes
    settings["max_state_rows"] = args.max_state_rows
    if args.output.exists():
        parser.error("Choose a new output file")
    directory: Path | None = args.synchronize_directory
    if (args.client is None) != (directory is None) or (directory is not None and not directory.is_dir()):
        parser.error("For paired workers supply both --client and an existing --synchronize-directory")
    identity = json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10))
    workload = tpch.QUERIES[args.query]
    samples = []
    schema = None
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-tpch-memory-") as scratch:
        root = Path(scratch)
        inputs, canonical, generator = tpch.generate(root, args.scale_factor, workload.tables)
        reference = tpch.oracle_sql(canonical[args.query], workload)
        columns, expected = cold.oracle(root, workload, reference)
        try:
            for index in range(4):
                trial = Trial(index, directory, args.client, args.query)
                result, schema = sample(
                    root,
                    columns,
                    expected,
                    schema,
                    trial=trial,
                    settings=settings,
                    warm_repeats=args.warm_repeats,
                    track_warm_memory=args.track_warm_memory,
                    memory_mappings=args.memory_mappings,
                    idle_seconds=args.idle_seconds,
                    pre_release_idle_seconds=args.pre_release_idle_seconds,
                )
                samples.append(result)
        except BaseException:
            if directory is not None:
                (directory / "aborted").touch()
            raise
    evidence = {
        "workload": "tpch-worker-memory-v1",
        "verified": True,
        "query": args.query,
        "synchronized_client": args.client,
        "repark_dotnet": {"package": version("repark-dotnet"), "native_identity": identity},
        "generator": generator,
        "inputs": inputs,
        "columns": columns,
        "rows": expected,
        "output_schema": schema,
        "repark_dotnet_sql": workload.sql.strip(),
        "reference_sql": reference,
        "configuration": {
            **settings,
            "scale_factor": args.scale_factor,
            "warm_repeats": args.warm_repeats,
            "track_warm_memory": args.track_warm_memory,
            "memory_mappings": args.memory_mappings,
            "idle_seconds": args.idle_seconds,
            "pre_release_idle_seconds": args.pre_release_idle_seconds,
        },
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "dotnet_tiering": tpch.dotnet_tiering(),
        "scope": "Independent workers. First, warm and revisit calls include first-pull observation and Python "
        "conversion. Memory RPCs and the final profile are separate. The event requests a best-effort default "
        f"pool release only on release workers. Both arms wait {args.idle_seconds:g} seconds after the event. "
        "An optional extra idle and read-only snapshot precedes the event on both arms. RSS includes all mappings. "
        "Managed and last-GC counters, default pool and queue estimates overlap and do not partition RSS. "
        "Opt-in smaps reads follow each RPC with separate monotonic bounds, and can perturb subsequent behavior. "
        "Mapping categories partition VMAs; their RSS totals count each VMA once. Anonymous and private-dirty "
        "counts overlap RSS and each other; their intersection is bounded per VMA, not measured exactly. "
        "Anonymous pages in file VMAs include COW pages. File VMAs may include shmem/memfd; the non-anonymous "
        "RSS remainder does not establish disk backing, reclaimability or allocator ownership. Sequential smaps "
        "and RPC readings are not atomic and need not match. Unavailable smaps summaries use null, never zero.",
        "samples": samples,
    }
    with args.output.open("x") as out:
        out.write(json.dumps(evidence, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
