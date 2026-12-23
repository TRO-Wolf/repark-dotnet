"""Paired Q18 worker residency diagnostic. The release arm uses its own disposable process."""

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

from qengine import Session
from qengine._transport import _host_command, text_result

from tools.benchmarks import tpch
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


def observe(session: Session, pid: int, *, release: bool = False) -> dict[str, Any]:
    if cold.worker_pid(session) != pid:
        raise ValueError("Worker changed before memory observation")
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
    return {**data, "start_ns": start, "end_ns": end}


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

    @property
    def release(self) -> bool:
        # Counterbalance time and placement. Each pair has exactly one release.
        return (self.index in (1, 2)) != (self.client == 1)

    def wait(self, stage: str) -> None:
        if self.directory is not None and self.client is not None:
            tpch.query_barrier(self.directory, f"q18.{self.index}.{stage}", self.client, 2, 120)


def sample(
    root: Path,
    columns: list[str],
    expected: tpch.Rows,
    schema: list[dict[str, object]] | None,
    *,
    trial: Trial,
    warm_repeats: int,
    track_warm_memory: bool,
) -> tuple[dict[str, Any], list[dict[str, object]]]:
    workload = tpch.QUERIES[18]
    spill = root / "spill"
    spill.mkdir(exist_ok=True)
    actions: list[dict[str, object]] = []
    ticks = int(os.sysconf("SC_CLK_TCK"))
    pid: int | None = None
    with Session(**_SETTINGS, spill_directory=spill, reuse_worker=True) as session:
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
            normalized = tpch.normalize((tuple(row[name] for name in names) for row in rows), names, (), oracle=False)
            tpch.check(names, normalized, columns, expected)
            actions.append({"kind": "revisit" if revisit else "warm" if index else "first", **action})
            current = cold.worker_pid(session)
            if current is None or (pid is not None and pid != current):
                raise ValueError("Expected the same worker throughout a sample")
            pid = current
            if index == 0:
                primed = observe(session, pid)
            elif index == warm_repeats:
                before = observe(session, pid)
                event = observe(session, pid, release=trial.release)
                sleep(0.2)
                settled = observe(session, pid)
            elif track_warm_memory and not revisit:
                actions[-1]["memory_after"] = observe(session, pid)
        if pid is None or schema is None:
            raise ValueError("Missing worker or output schema")
        after = observe(session, pid)
        trial.wait("profile")
        profile = profile_summary(session.sql(workload.sql).profile())
        if cold.worker_pid(session) != pid:
            raise ValueError("Worker changed during profile")
    if any(spill.iterdir()):
        raise ValueError("Spill files survived worker shutdown")
    return {
        "arm": "release" if trial.release else "control",
        "actions": actions,
        "primed": primed,
        "before": before,
        "event": event,
        "settled": settled,
        "after_revisit": after,
        "separate_profile": profile,
    }, schema


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-factor", type=float, default=0.01)
    parser.add_argument("--warm-repeats", type=int, default=3)
    parser.add_argument("--track-warm-memory", action="store_true", help="Also sample between intermediate warm calls")
    parser.add_argument("--synchronize-directory", type=Path, help="Fresh shared directory for two local clients")
    parser.add_argument("--client", choices=(0, 1), type=int)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if sys.platform != "linux" or os.getenv("QENGINE_CLI"):
        parser.error("Use the installed wheel on Linux with QENGINE_CLI unset")
    if not 0.001 <= args.scale_factor <= 1 or args.warm_repeats < 1:
        parser.error("Expected SF0.001 through SF1 and at least one warm action")
    if args.output.exists():
        parser.error("Choose a new output file")
    directory: Path | None = args.synchronize_directory
    if (args.client is None) != (directory is None) or (directory is not None and not directory.is_dir()):
        parser.error("For paired workers supply both --client and an existing --synchronize-directory")
    identity = json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10))
    workload = tpch.QUERIES[18]
    samples = []
    schema = None
    with tempfile.TemporaryDirectory(prefix="qengine-tpch-memory-") as scratch:
        root = Path(scratch)
        inputs, canonical, generator = tpch.generate(root, args.scale_factor, workload.tables)
        reference = tpch.oracle_sql(canonical[18], workload)
        columns, expected = cold.oracle(root, workload, reference)
        try:
            for index in range(4):
                trial = Trial(index, directory, args.client)
                result, schema = sample(
                    root,
                    columns,
                    expected,
                    schema,
                    trial=trial,
                    warm_repeats=args.warm_repeats,
                    track_warm_memory=args.track_warm_memory,
                )
                samples.append(result)
        except BaseException:
            if directory is not None:
                (directory / "aborted").touch()
            raise
    evidence = {
        "workload": "tpch-worker-memory-v1",
        "verified": True,
        "query": 18,
        "synchronized_client": args.client,
        "qengine": {"package": version("qengine"), "native_identity": identity},
        "generator": generator,
        "inputs": inputs,
        "columns": columns,
        "rows": expected,
        "output_schema": schema,
        "qengine_sql": workload.sql.strip(),
        "reference_sql": reference,
        "configuration": {
            **_SETTINGS,
            "scale_factor": args.scale_factor,
            "warm_repeats": args.warm_repeats,
            "track_warm_memory": args.track_warm_memory,
        },
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "dotnet_tiering": tpch.dotnet_tiering(),
        "scope": "Independent workers. First, warm and revisit calls include first-pull observation and Python "
        "conversion. Memory RPCs and the final profile are separate. The event requests a best-effort default "
        "pool release only on release workers. Both arms wait 200 ms. RSS includes all mappings. Managed and "
        "last-GC counters, default pool and queue estimates overlap and do not partition RSS.",
        "samples": samples,
    }
    with args.output.open("x") as out:
        out.write(json.dumps(evidence, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
