"""Diagnose first TPC-H actions and parse-prestarted controls with Linux action counters."""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from importlib.metadata import version
from itertools import chain
from pathlib import Path
from time import perf_counter_ns
from typing import NotRequired, TypedDict, cast
from uuid import uuid4

import pyarrow as pa
from repark_dotnet import Session
from repark_dotnet._transport import _host_command, text_result

from tools.benchmarks import tpch


@dataclass(frozen=True)
class ThreadWait:
    start_ticks: int
    wait_ns: int


@dataclass(frozen=True)
class ThreadSwitches:
    start_ticks: int
    voluntary: int | None = None
    involuntary: int | None = None
    cpu_ticks: int | None = None


@dataclass
class Snapshot:
    read_start_ns: int
    read_end_ns: int
    pid: int | None
    start_ticks: int | None = None
    cpu_ticks: int | None = None
    waits: dict[int, ThreadWait] = field(default_factory=dict)
    wait_available: bool = False
    unread_threads: int = 0
    errors: list[str] = field(default_factory=list)
    scheduler_threads: dict[int, ThreadSwitches] | None = None
    scheduler_task_ids: list[int] | None = None
    boot_start_ns: int | None = None
    boot_end_ns: int | None = None

    def boundary(self) -> dict[str, object]:
        result: dict[str, object] = {
            "read_start_ns": self.read_start_ns,
            "read_end_ns": self.read_end_ns,
            "pid": self.pid,
            "process_start_ticks": self.start_ticks,
            "errors": self.errors,
        }
        if self.scheduler_threads is not None:
            result.update(boot_start_ns=self.boot_start_ns, boot_end_ns=self.boot_end_ns)
        return result


def stat_counters(text: str) -> tuple[int, int]:
    """Linux comm can contain spaces and closing parentheses; fields start after the last one."""
    _, separator, suffix = text.rpartition(")")
    values = suffix.split()
    if not separator or len(values) < 20:
        raise ValueError("Malformed proc stat")
    user, system, started = (int(values[i]) for i in (11, 12, 19))
    if min(user, system, started) < 0:
        raise ValueError("Negative proc stat counter")
    return user + system, started


def status_switches(text: str) -> tuple[int, int]:
    names = ("voluntary_ctxt_switches", "nonvoluntary_ctxt_switches")
    counters: dict[str, int] = {}
    for line in text.splitlines():
        name, separator, value = line.partition(":")
        if separator and name in names:
            if name in counters:
                raise ValueError("Duplicate context-switch counter")
            counters[name] = int(value.strip())
    if any(name not in counters for name in names):
        raise ValueError("Missing context-switch counter")
    voluntary, involuntary = (counters[name] for name in names)
    if min(voluntary, involuntary) < 0:
        raise ValueError("Negative context-switch counter")
    return voluntary, involuntary


def boot_clock_ns(errors: list[str]) -> int | None:
    try:
        return time.clock_gettime_ns(time.CLOCK_BOOTTIME)
    except (AttributeError, OSError, ValueError) as error:
        errors.append(f"boot clock unavailable: {type(error).__name__}")
        return None


def snapshot(pid: int | None, proc: Path = Path("/proc"), *, thread_scheduler: bool = False) -> Snapshot:
    result = Snapshot(perf_counter_ns(), 0, pid, scheduler_threads={} if thread_scheduler else None)
    if thread_scheduler:
        result.boot_start_ns = boot_clock_ns(result.errors)
    if pid is not None:
        process = proc / str(pid)
        try:
            result.cpu_ticks, result.start_ticks = stat_counters((process / "stat").read_text())
        except (OSError, ValueError) as error:
            result.errors.append(f"process stat unavailable: {type(error).__name__}")
        schedstats_enabled = False
        try:
            if (proc / "sys/kernel/sched_schedstats").read_text().strip() != "1":
                raise ValueError("sched_schedstats is disabled")
            schedstats_enabled = True
        except (OSError, ValueError) as error:
            result.errors.append(f"runnable wait unavailable: {error}")
        if schedstats_enabled or thread_scheduler:
            try:
                tasks = sorted((process / "task").iterdir(), key=lambda task: int(task.name))
            except (OSError, ValueError) as error:
                result.errors.append(f"thread directory unavailable: {type(error).__name__}")
                tasks = []
            else:
                result.wait_available = schedstats_enabled
                if thread_scheduler:
                    result.scheduler_task_ids = [int(task.name) for task in tasks]
            for task in tasks:
                tid = int(task.name)
                try:
                    _, started = stat_counters((task / "stat").read_text())
                except (OSError, ValueError) as error:
                    result.unread_threads += int(schedstats_enabled)
                    if thread_scheduler:
                        result.errors.append(f"thread {tid} stat unavailable: {type(error).__name__}")
                    continue
                if schedstats_enabled:
                    try:
                        cpu, wait, slices = map(int, (task / "schedstat").read_text().split())
                        if min(cpu, wait, slices) < 0:
                            raise ValueError("Negative schedstat counter")
                        result.waits[tid] = ThreadWait(started, wait)
                    except (OSError, ValueError):
                        result.unread_threads += 1
                if result.scheduler_threads is not None:
                    switches = ThreadSwitches(started)
                    try:
                        voluntary, involuntary = status_switches((task / "status").read_text())
                        switches = ThreadSwitches(started, voluntary, involuntary)
                    except (OSError, ValueError) as error:
                        result.errors.append(f"thread {tid} status unavailable: {type(error).__name__}")
                    # Do not attach sequential file reads to an identity that exited or changed during sampling.
                    try:
                        cpu, verified_start = stat_counters((task / "stat").read_text())
                        if verified_start != started:
                            raise ValueError("Thread identity changed")
                        switches = ThreadSwitches(started, switches.voluntary, switches.involuntary, cpu)
                    except (OSError, ValueError) as error:
                        result.errors.append(f"thread {tid} identity recheck unavailable: {type(error).__name__}")
                        result.unread_threads += int(tid in result.waits)
                        result.waits.pop(tid, None)
                        continue
                    result.scheduler_threads[tid] = switches
    if thread_scheduler:
        result.boot_end_ns = boot_clock_ns(result.errors)
    result.read_end_ns = perf_counter_ns()
    return result


def born_thread_delta(before: Snapshot, after: Snapshot, ticks_per_second: int) -> dict[str, object]:
    """Separate surviving lifetimes proven to start between inner procfs snapshot fences."""
    prior, current = before.scheduler_threads or {}, after.scheduler_threads or {}
    reasons = []
    if before.pid is None:
        reasons.append("fresh_process_already_uses_lifetime_baseline")
    if before.scheduler_task_ids is None or after.scheduler_task_ids is None:
        reasons.append("missing_task_listing")
    lower, upper = before.boot_end_ns, after.boot_start_ns
    if lower is None or upper is None:
        reasons.append("missing_boot_clock_fence")
    elif lower < 0 or upper < lower or before.read_end_ns > after.read_start_ns:
        reasons.append("invalid_fence_order")
    lower_tick = None if lower is None else lower * ticks_per_second // 1_000_000_000
    upper_tick = None if upper is None else upper * ticks_per_second // 1_000_000_000
    excluded: dict[str, list[int]] = {
        name: [] for name in ("seen_before", "preexisting", "tick_ambiguous", "after_interval", "unknown_boundaries")
    }
    born: list[int] = []
    seen = set(before.scheduler_task_ids or ()) | prior.keys()
    unmatched = {tid for tid in current if tid not in prior or prior[tid].start_ticks != current[tid].start_ticks}
    for tid in sorted(unmatched):
        started = current[tid].start_ticks
        if tid in seen:
            excluded["seen_before"].append(tid)
        elif reasons or lower_tick is None or upper_tick is None:
            excluded["unknown_boundaries"].append(tid)
        elif started < lower_tick:
            excluded["preexisting"].append(tid)
        elif started in (lower_tick, upper_tick):
            excluded["tick_ambiguous"].append(tid)
        elif started > upper_tick:
            excluded["after_interval"].append(tid)
        else:
            born.append(tid)
    threads: list[dict[str, object]] = []
    voluntary: list[int] = []
    involuntary: list[int] = []
    cpu_ticks: list[int] = []
    waits: list[int] = []
    wait_available = before.wait_available and after.wait_available
    for tid in born:
        counters = current[tid]
        for value, totals in (
            (counters.voluntary, voluntary),
            (counters.involuntary, involuntary),
            (counters.cpu_ticks, cpu_ticks),
        ):
            if value is not None:
                if value < 0:
                    raise ValueError("Negative thread lifetime counter")
                totals.append(value)
        wait = after.waits.get(tid)
        wait_ns = (
            wait.wait_ns if wait_available and wait is not None and wait.start_ticks == counters.start_ticks else None
        )
        if wait_ns is not None:
            if wait_ns < 0:
                raise ValueError("Negative thread runnable wait counter")
            waits.append(wait_ns)
        threads.append(
            {
                "tid": tid,
                "thread_start_ticks": counters.start_ticks,
                "voluntary_context_switches": counters.voluntary,
                "involuntary_context_switches": counters.involuntary,
                "cpu_seconds_lower_bound": None
                if counters.cpu_ticks is None
                else counters.cpu_ticks / ticks_per_second,
                "runnable_wait_seconds_lower_bound": None if wait_ns is None else wait_ns / 1_000_000_000,
            }
        )
    return {
        "available": not reasons,
        "unavailable_reasons": reasons,
        "before_boot_end_ns": lower,
        "after_boot_start_ns": upper,
        "lower_exclusive_start_tick": lower_tick,
        "upper_exclusive_start_tick": upper_tick,
        "observed_threads": len(born),
        "context_switch_threads": sum(
            current[tid].voluntary is not None and current[tid].involuntary is not None for tid in born
        ),
        "voluntary_context_switches_lower_bound": sum(voluntary) if voluntary else None,
        "involuntary_context_switches_lower_bound": sum(involuntary) if involuntary else None,
        "cpu_threads": len(cpu_ticks),
        "cpu_seconds_lower_bound": sum(cpu_ticks) / ticks_per_second if cpu_ticks else None,
        "cpu_resolution_seconds": 1 / ticks_per_second,
        "wait_accounting_available": wait_available,
        "wait_threads": len(waits),
        "runnable_wait_seconds_lower_bound": sum(waits) / 1_000_000_000 if waits else None,
        "excluded_thread_ids": excluded,
        "threads": threads,
    }


def scheduler_delta(before: Snapshot, after: Snapshot, ticks_per_second: int, *, fresh: bool) -> dict[str, object]:
    """Context switches describe observed tasks, not elapsed runnable wait or all worker activity."""
    prior = before.scheduler_threads
    current = after.scheduler_threads
    if prior is None or current is None:
        raise ValueError("Thread scheduler snapshots must both be enabled")
    shared = {tid for tid in prior.keys() & current.keys() if prior[tid].start_ticks == current[tid].start_ticks}
    observed = current.keys() if fresh else shared
    threads: list[dict[str, object]] = []
    voluntary_changes: list[int] = []
    involuntary_changes: list[int] = []
    cpu_ticks: list[int] = []
    for tid in sorted(observed):
        counters = current[tid]
        changes: list[int | None] = []
        for end, start, totals in (
            (counters.voluntary, 0 if fresh else prior[tid].voluntary, voluntary_changes),
            (counters.involuntary, 0 if fresh else prior[tid].involuntary, involuntary_changes),
        ):
            change = None if end is None or start is None else end - start
            if change is not None:
                if change < 0:
                    raise ValueError("Thread context-switch counter decreased")
                totals.append(change)
            changes.append(change)
        # Use the identity-checked second stat read. A missing endpoint is
        # unknown even if the context-switch counters were readable.
        end_ticks = counters.cpu_ticks
        start_ticks = 0 if fresh else prior[tid].cpu_ticks
        elapsed_ticks = None
        if end_ticks is not None and start_ticks is not None:
            elapsed_ticks = end_ticks - start_ticks
            if elapsed_ticks < 0:
                raise ValueError("Thread CPU counter decreased")
            cpu_ticks.append(elapsed_ticks)
        wait = None
        final_wait = after.waits.get(tid)
        initial_wait = before.waits.get(tid)
        initial_wait_ns = initial_wait.wait_ns if initial_wait is not None else None
        if fresh:
            initial_wait_ns = 0
        if (
            final_wait is not None
            and final_wait.start_ticks == counters.start_ticks
            and after.wait_available
            and (fresh or before.wait_available)
            and initial_wait_ns is not None
            and (fresh or (initial_wait is not None and initial_wait.start_ticks == counters.start_ticks))
        ):
            wait = (final_wait.wait_ns - initial_wait_ns) / 1_000_000_000
            if wait < 0:
                raise ValueError("Thread runnable wait counter decreased")
        threads.append(
            {
                "tid": tid,
                "thread_start_ticks": counters.start_ticks,
                "voluntary_context_switches": changes[0],
                "involuntary_context_switches": changes[1],
                "cpu_seconds": None if elapsed_ticks is None else elapsed_ticks / ticks_per_second,
                "runnable_wait_seconds_lower_bound": wait,
            }
        )

    def coverage(captured: Snapshot) -> dict[str, object]:
        known = captured.scheduler_threads or {}
        listed = captured.scheduler_task_ids
        return {
            "listed_thread_count": None if listed is None else len(listed),
            "unread_identity_thread_ids": None if listed is None else sorted(set(listed) - known.keys()),
            "unread_context_switch_thread_ids": sorted(
                tid for tid, counters in known.items() if counters.voluntary is None or counters.involuntary is None
            ),
        }

    return {
        "voluntary_context_switches_lower_bound": sum(voluntary_changes) if voluntary_changes else None,
        "involuntary_context_switches_lower_bound": sum(involuntary_changes) if involuntary_changes else None,
        "context_switch_threads": sum(
            row["voluntary_context_switches"] is not None and row["involuntary_context_switches"] is not None
            for row in threads
        ),
        "observed_threads": len(threads),
        "cpu_threads": len(cpu_ticks),
        "observed_cpu_seconds": sum(cpu_ticks) / ticks_per_second if cpu_ticks else None,
        "cpu_resolution_seconds": 1 / ticks_per_second,
        "unmatched_before_thread_ids": sorted(prior.keys() - shared),
        "unmatched_after_thread_ids": [] if fresh else sorted(current.keys() - shared),
        "missing_after_thread_ids": (
            sorted(set(before.scheduler_task_ids) - set(after.scheduler_task_ids))
            if before.scheduler_task_ids is not None and after.scheduler_task_ids is not None
            else None
        ),
        "reused_thread_ids": sorted((prior.keys() & current.keys()) - shared),
        "before": coverage(before),
        "after": coverage(after),
        "threads": threads,
        "born_during_interval": born_thread_delta(before, after, ticks_per_second),
    }


def counter_delta(before: Snapshot, after: Snapshot, ticks_per_second: int) -> dict[str, object]:
    """CPU covers the process. Wait covers only observable thread lifetimes, never all scheduling."""
    if ticks_per_second < 1:
        raise ValueError("Expected positive clock ticks per second")
    fresh = before.pid is None
    if after.pid is None or after.start_ticks is None:
        raise ValueError("Worker is missing after the action")
    if not fresh and (before.pid, before.start_ticks) != (after.pid, after.start_ticks):
        raise ValueError("Worker changed during the action")
    cpu = None
    if after.cpu_ticks is not None and (fresh or before.cpu_ticks is not None):
        change = after.cpu_ticks - (0 if fresh else int(before.cpu_ticks or 0))
        if change < 0:
            raise ValueError("Worker CPU counter decreased")
        cpu = change / ticks_per_second
    shared = {
        tid
        for tid in before.waits.keys() & after.waits.keys()
        if before.waits[tid].start_ticks == after.waits[tid].start_ticks
    }
    wait = None
    available = after.wait_available and (fresh or before.wait_available)
    if available:
        observed = after.waits.keys() if fresh else shared
        changes = [after.waits[tid].wait_ns - (0 if fresh else before.waits[tid].wait_ns) for tid in observed]
        if any(value < 0 for value in changes):
            raise ValueError("Thread runnable wait counter decreased")
        # An empty intersection provides no evidence that waiting was zero.
        if changes:
            wait = sum(changes) / 1_000_000_000
    result: dict[str, object] = {
        "worker_cpu_seconds": cpu,
        "worker_cpu_resolution_seconds": 1 / ticks_per_second,
        "runnable_wait_seconds_lower_bound": wait,
        "wait_threads": len(after.waits) if fresh and available else len(shared) if available else 0,
        "unmatched_before_threads": len(before.waits) - len(shared),
        "unmatched_after_threads": 0 if fresh else len(after.waits) - len(shared),
        "unread_threads": before.unread_threads + after.unread_threads,
        "fresh_process_zero_baseline": fresh,
        "before": before.boundary(),
        "after": after.boundary(),
    }
    if after.scheduler_threads is not None:
        result["thread_scheduler"] = scheduler_delta(before, after, ticks_per_second, fresh=fresh)
    return result


def worker_pid(session: Session) -> int | None:
    worker = session._worker
    return None if worker is None or worker._process is None else worker._process.pid


class WorkerJit(TypedDict):
    compiledMethods: int
    compiledILBytes: int
    compilationMilliseconds: float


class WorkerGc(TypedDict):
    allocatedBytes: int
    gen0Collections: int
    gen1Collections: int
    gen2Collections: int
    pauseMilliseconds: float


class RuntimeTotals(TypedDict):
    workerPid: int
    scope: str
    workerJit: WorkerJit
    workerGc: WorkerGc


def validate_runtime_totals(payload: object, pid: int) -> RuntimeTotals:
    if (
        type(pid) is not int
        or pid <= 0
        or not isinstance(payload, dict)
        or payload.get("scope") != "process_lifetime"
        or type(payload.get("workerPid")) is not int
        or payload["workerPid"] != pid
    ):
        raise ValueError("Expected process totals for the original worker")
    for category, fields in (
        ("workerJit", ("compiledMethods", "compiledILBytes", "compilationMilliseconds")),
        ("workerGc", ("allocatedBytes", "gen0Collections", "gen1Collections", "gen2Collections", "pauseMilliseconds")),
    ):
        metrics = payload.get(category)
        if not isinstance(metrics, dict):
            raise ValueError(f"Missing {category} totals")
        for name in fields:
            value = metrics.get(name)
            if type(value) is int and value >= 0:
                continue
            if name.endswith("Milliseconds") and type(value) is float and math.isfinite(value) and value >= 0:
                continue
            raise ValueError(f"Invalid {category}.{name} total")
    return cast(RuntimeTotals, payload)


def runtime_totals(session: Session, pid: int | None, timeout_seconds: float) -> RuntimeTotals:
    """Observe the same worker without running a profiling query."""
    if pid is None or worker_pid(session) != pid:
        raise ValueError("Missing original worker for runtime totals")
    request = {
        "action": "workerRuntime",
        "version": 3,
        "queryId": str(uuid4()),
        "options": {"timeoutMilliseconds": round(timeout_seconds * 1000)},
    }
    payload = json.loads(text_result(request, worker=session._worker))
    result = validate_runtime_totals(payload, pid)
    if worker_pid(session) != pid:
        raise ValueError("Expected process totals for the original worker")
    return result


class RuntimeObservationReport(TypedDict):
    start_ns: int
    end_ns: int
    seconds: float
    before: dict[str, object]
    after: dict[str, object]
    totals: RuntimeTotals


@dataclass(frozen=True)
class RuntimeObservation:
    before: Snapshot
    start_ns: int
    end_ns: int
    after: Snapshot
    totals: RuntimeTotals

    def report(self) -> RuntimeObservationReport:
        return {
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "seconds": (self.end_ns - self.start_ns) / 1_000_000_000,
            "before": self.before.boundary(),
            "after": self.after.boundary(),
            "totals": self.totals,
        }


def validate_runtime_observation(observation: RuntimeObservation) -> tuple[int, int]:
    before, after = observation.before, observation.after
    if type(before.pid) is not int or before.pid <= 0 or type(before.start_ticks) is not int or before.start_ticks < 0:
        raise ValueError("Missing original worker identity for runtime observation")
    if (before.pid, before.start_ticks) != (after.pid, after.start_ticks):
        raise ValueError("Worker changed during the runtime observation")
    boundaries = (
        before.read_start_ns,
        before.read_end_ns,
        observation.start_ns,
        observation.end_ns,
        after.read_start_ns,
        after.read_end_ns,
    )
    if any(type(value) is not int or value < 0 for value in boundaries) or list(boundaries) != sorted(boundaries):
        raise ValueError("Invalid monotonic runtime observation boundaries")
    validate_runtime_totals(observation.totals, before.pid)
    return before.pid, before.start_ticks


def runtime_observation(session: Session, pid: int | None, timeout_seconds: float) -> RuntimeObservation:
    """Enclose an observer RPC with process identities; call only outside query timers."""
    before = snapshot(pid)
    started = perf_counter_ns()
    totals = runtime_totals(session, pid, timeout_seconds)
    finished = perf_counter_ns()
    after = snapshot(worker_pid(session))
    observation = RuntimeObservation(before, started, finished, after, totals)
    validate_runtime_observation(observation)
    return observation


class RuntimeDelta(TypedDict):
    workerPid: int
    process_start_ticks: int
    scope: str
    before: RuntimeObservationReport
    after: RuntimeObservationReport
    workerJit: WorkerJit
    workerGc: WorkerGc


def runtime_delta(
    before: RuntimeObservation,
    after: RuntimeObservation,
    *,
    action_start_ns: int | None = None,
    action_end_ns: int | None = None,
) -> RuntimeDelta:
    identity = validate_runtime_observation(before)
    if identity != validate_runtime_observation(after):
        raise ValueError("Worker changed between runtime observations")
    if before.after.read_end_ns > after.before.read_start_ns:
        raise ValueError("Invalid monotonic order between runtime observations")
    if action_start_ns is not None or action_end_ns is not None:
        if (
            type(action_start_ns) is not int
            or type(action_end_ns) is not int
            or not before.after.read_end_ns <= action_start_ns <= action_end_ns <= after.before.read_start_ns
        ):
            raise ValueError("Runtime observations must enclose the action's monotonic timer")
    start_jit, end_jit = before.totals["workerJit"], after.totals["workerJit"]
    start_gc, end_gc = before.totals["workerGc"], after.totals["workerGc"]
    jit: WorkerJit = {
        "compiledMethods": end_jit["compiledMethods"] - start_jit["compiledMethods"],
        "compiledILBytes": end_jit["compiledILBytes"] - start_jit["compiledILBytes"],
        "compilationMilliseconds": end_jit["compilationMilliseconds"] - start_jit["compilationMilliseconds"],
    }
    gc: WorkerGc = {
        "allocatedBytes": end_gc["allocatedBytes"] - start_gc["allocatedBytes"],
        "gen0Collections": end_gc["gen0Collections"] - start_gc["gen0Collections"],
        "gen1Collections": end_gc["gen1Collections"] - start_gc["gen1Collections"],
        "gen2Collections": end_gc["gen2Collections"] - start_gc["gen2Collections"],
        "pauseMilliseconds": end_gc["pauseMilliseconds"] - start_gc["pauseMilliseconds"],
    }
    if (
        min(
            jit["compiledMethods"],
            jit["compiledILBytes"],
            jit["compilationMilliseconds"],
            gc["allocatedBytes"],
            gc["gen0Collections"],
            gc["gen1Collections"],
            gc["gen2Collections"],
            gc["pauseMilliseconds"],
        )
        < 0
    ):
        raise ValueError("Worker runtime counter decreased")
    return {
        "workerPid": identity[0],
        "process_start_ticks": identity[1],
        "scope": "between_worker_runtime_samples",
        "before": before.report(),
        "after": after.report(),
        "workerJit": jit,
        "workerGc": gc,
    }


def worker_residency(counters: dict[str, object], proc: Path = Path("/proc")) -> dict[str, int]:
    """Read process RSS after the timer and tie it to the final action counter snapshot."""
    after = counters.get("after")
    if not isinstance(after, dict):
        raise ValueError("Missing worker counter boundary")
    pid, start = after.get("pid"), after.get("process_start_ticks")
    if type(pid) is not int or pid <= 0 or type(start) is not int or start < 0:
        raise ValueError("Invalid worker identity")
    root = proc / str(pid)
    began = perf_counter_ns()
    status = (root / "status").read_text()
    _, verified = stat_counters((root / "stat").read_text())
    ended = perf_counter_ns()
    if verified != start:
        raise ValueError("Worker identity changed during residency observation")
    values: dict[str, int] = {}
    for line in status.splitlines():
        key, separator, text = line.partition(":")
        if not separator or key not in ("VmRSS", "VmHWM"):
            continue
        parts = text.split()
        if key in values or len(parts) != 2 or parts[1] != "kB" or not parts[0].isascii() or not parts[0].isdecimal():
            raise ValueError(f"Malformed {key} in process status")
        values[key] = int(parts[0]) * 1024
    if len(values) != 2 or values["VmRSS"] <= 0 or values["VmHWM"] < values["VmRSS"]:
        raise ValueError("Missing or inconsistent worker residency")
    return {
        "pid": pid,
        "process_start_ticks": start,
        "read_start_ns": began,
        "read_end_ns": ended,
        "resident_bytes": values["VmRSS"],
        "process_peak_resident_bytes": values["VmHWM"],
    }


class QueryAction(TypedDict):
    start_ns: int
    first_pull_ns: int
    end_ns: int
    seconds: float
    sql_seconds: NotRequired[float]
    schema_seconds: NotRequired[float]
    schema_to_first_pull_seconds: NotRequired[float]
    first_pull_seconds: float
    arrow_seconds: float
    python_seconds: float
    included_observation_seconds: float
    first_pull_counters: dict[str, object]
    action_counters: dict[str, object]
    worker_runtime_delta: NotRequired[RuntimeDelta]
    residency: NotRequired[dict[str, int]]


class RuntimeDiagnostic(TypedDict):
    observer_startup: RuntimeObservationReport
    settled_baseline: RuntimeObservationReport
    observer_startup_delta: RuntimeDelta


def parse_action(
    session: Session, timeout_seconds: float, ticks_per_second: int, *, thread_scheduler: bool = False
) -> dict[str, object]:
    """Start this session's worker without binding a table, reading data or executing Q21."""
    request = {
        "action": "parseSql",
        "version": 3,
        "queryId": str(uuid4()),
        "sql": "SELECT id FROM probe",
        "options": {"timeoutMilliseconds": round(timeout_seconds * 1000)},
    }
    before = snapshot(worker_pid(session), thread_scheduler=thread_scheduler)
    started = perf_counter_ns()
    response = text_result(request, worker=session._worker)
    finished = perf_counter_ns()
    after = snapshot(worker_pid(session), thread_scheduler=thread_scheduler)
    if not isinstance(json.loads(response), dict):
        raise ValueError("Expected a parsed plan from the diagnostic worker")
    return {
        "start_ns": started,
        "end_ns": finished,
        "seconds": (finished - started) / 1_000_000_000,
        "counters": counter_delta(before, after, ticks_per_second),
    }


def query_action(
    session: Session, sql: str, ticks_per_second: int, *, thread_scheduler: bool = False, schema_timings: bool = False
) -> tuple[pa.Table, list[dict[str, object]], QueryAction]:
    before = snapshot(worker_pid(session), thread_scheduler=thread_scheduler)
    started = perf_counter_ns()
    frame = session.sql(sql)
    sql_at = perf_counter_ns() if schema_timings else None
    with frame.iter_batches() as stream:
        # No observer requests or procfs reads between schema and first pull.
        schema_at = perf_counter_ns() if schema_timings else None
        first = next(stream, None)
        first_at = perf_counter_ns()
        pulled = snapshot(worker_pid(session), thread_scheduler=thread_scheduler)
        table = pa.Table.from_batches(chain(() if first is None else (first,), stream), schema=stream.schema)
    arrow_at = perf_counter_ns()
    rows = table.to_pylist()
    finished = perf_counter_ns()
    after = snapshot(worker_pid(session), thread_scheduler=thread_scheduler)
    action: QueryAction = {
        "start_ns": started,
        "first_pull_ns": first_at,
        "end_ns": finished,
        "seconds": (finished - started) / 1_000_000_000,
        "first_pull_seconds": (first_at - started) / 1_000_000_000,
        "arrow_seconds": (arrow_at - started) / 1_000_000_000,
        "python_seconds": (finished - arrow_at) / 1_000_000_000,
        "included_observation_seconds": (pulled.read_end_ns - pulled.read_start_ns) / 1_000_000_000,
        "first_pull_counters": counter_delta(before, pulled, ticks_per_second),
        "action_counters": counter_delta(before, after, ticks_per_second),
    }
    if sql_at is not None and schema_at is not None:
        action["sql_seconds"] = (sql_at - started) / 1_000_000_000
        action["schema_seconds"] = (schema_at - started) / 1_000_000_000
        action["schema_to_first_pull_seconds"] = (first_at - schema_at) / 1_000_000_000
    return table, rows, action


class Controls(TypedDict, total=False):
    filter_distinct_count: bool
    typed_distinct_count: bool
    fuse_distinct_count: bool


def controls(args: argparse.Namespace) -> Controls:
    # Omit defaults so a baseline wheel need not know about a newer option.
    result: Controls = {}
    if args.no_filter_distinct_count:
        result["filter_distinct_count"] = False
    if args.no_typed_distinct_count:
        result["typed_distinct_count"] = False
    if args.no_fuse_distinct_count:
        result["fuse_distinct_count"] = False
    return result


def session_sample(
    root: Path,
    workload: tpch.Workload,
    columns: list[str],
    expected: tpch.Rows,
    args: argparse.Namespace,
    prestarted: bool,
    schema: list[dict[str, object]] | None,
    *,
    runtime_deltas: bool = False,
) -> tuple[dict[str, object], list[dict[str, object]]]:
    if runtime_deltas and not prestarted:
        raise ValueError("Runtime delta observations require a separate prestarted session")
    spill = root / "repark-spill"
    if not args.no_spill:
        spill.mkdir(exist_ok=True)
    started = perf_counter_ns()
    with Session(
        batch_size=args.batch_size,
        execution_parallelism=args.execution_parallelism,
        parquet_parallelism=args.parquet_parallelism,
        max_memory_bytes=args.max_memory_bytes,
        max_state_rows=args.max_state_rows,
        max_spill_bytes=args.max_spill_bytes,
        spill_directory=None if args.no_spill else spill,
        timeout_seconds=args.timeout_seconds,
        reuse_worker=True,
        **controls(args),
    ) as session:
        for table_name in workload.tables:
            session.read.parquet(root / f"{table_name}.parquet").createOrReplaceTempView(table_name)
        setup_seconds = (perf_counter_ns() - started) / 1_000_000_000
        if worker_pid(session) is not None:
            raise ValueError("Session setup unexpectedly started the worker")
        ticks = int(os.sysconf("SC_CLK_TCK"))
        probes = (
            [
                parse_action(session, args.timeout_seconds, ticks, thread_scheduler=args.thread_scheduler)
                for _ in range(2)
            ]
            if prestarted
            else []
        )
        actions: list[dict[str, object]] = []
        pid = worker_pid(session)
        diagnostic: RuntimeDiagnostic | None = None
        baseline: RuntimeObservation | None = None
        if runtime_deltas:
            observer_startup = runtime_observation(session, pid, args.timeout_seconds)
            baseline = runtime_observation(session, pid, args.timeout_seconds)
            diagnostic = {
                "observer_startup": observer_startup.report(),
                "settled_baseline": baseline.report(),
                "observer_startup_delta": runtime_delta(observer_startup, baseline),
            }
        for index in range(1 + args.warm_repeats):
            if runtime_deltas and index:
                next_baseline = runtime_observation(session, pid, args.timeout_seconds)
                if baseline is None:
                    raise ValueError("Missing runtime baseline")
                runtime_delta(baseline, next_baseline)
                baseline = next_baseline
            table, rows, action = query_action(
                session, workload.sql, ticks, thread_scheduler=args.thread_scheduler, schema_timings=args.schema_timings
            )
            if args.worker_residency:
                action["residency"] = worker_residency(action["action_counters"])
            if runtime_deltas:
                if baseline is None:
                    raise ValueError("Missing runtime baseline")
                observed = runtime_observation(session, pid, args.timeout_seconds)
                action["worker_runtime_delta"] = runtime_delta(
                    baseline, observed, action_start_ns=action["start_ns"], action_end_ns=action["end_ns"]
                )
                baseline = observed
            schema = tpch.output_schema(table.schema, schema)
            names = table.column_names
            normalized = tpch.normalize((tuple(row[name] for name in names) for row in rows), names, (), oracle=False)
            tpch.check(names, normalized, columns, expected)
            if pid is not None and worker_pid(session) != pid:
                raise ValueError("Expected the same worker for every session action")
            pid = worker_pid(session)
            actions.append({"kind": "first_query" if index == 0 else "warm_query", **action})
        totals = runtime_totals(session, pid, args.timeout_seconds) if args.worker_totals else None
        # Probe the same process only after all timing and counter observations.
        expected_pool = getattr(args, "expect_arrow_pool", None)
        observed_pool = tpch.worker_arrow_pool(session, expected_pool) if expected_pool else None
    if not args.no_spill and any(spill.iterdir()):
        raise ValueError("Spill directory is not empty after closing the diagnostic worker")
    if schema is None:
        raise ValueError("Missing query output schema")
    result: dict[str, object] = {
        "mode": "prestarted_runtime" if runtime_deltas else "prestarted" if prestarted else "fresh",
        "setup_seconds": setup_seconds,
        "startup_first_parse_and_repeat": probes,
        "actions": actions,
        "worker_pid": pid,
        "worker_runtime_totals": totals,
        "remaining_spill_files": 0 if not args.no_spill else None,
        "verified": True,
    }
    if observed_pool is not None:
        result["observed_arrow_pool"] = observed_pool
    if diagnostic is not None:
        result["worker_runtime_diagnostic"] = diagnostic
    return result, schema


def session_modes(run: int, *, runtime_deltas: bool) -> list[tuple[bool, bool]]:
    modes = [(False, False), (True, False)]
    if runtime_deltas:
        modes.append((True, True))
    return modes if run % 2 == 0 else modes[::-1]


def filter_variants(args: argparse.Namespace, run: int) -> tuple[argparse.Namespace, ...]:
    """Use adjacent independent sessions. Balance filter order independently of mode reversal."""
    if not args.pair_filter_distinct_count:
        return (args,)
    off = argparse.Namespace(**{**vars(args), "no_filter_distinct_count": True})
    return (args, off) if run % 4 in (0, 3) else (off, args)


def oracle(root: Path, workload: tpch.Workload, sql: str) -> tuple[list[str], tpch.Rows]:
    import duckdb

    with duckdb.connect(config={"threads": "1", "memory_limit": "512MB"}) as connection:
        for table in workload.tables:
            connection.read_parquet(str(root / f"{table}.parquet")).create_view(table)
        cursor = connection.execute(sql)
        result = cursor.fetchall()
        columns = [column[0] for column in cursor.description]
        return columns, tpch.normalize(result, columns, workload.six_place_results, oracle=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", type=int, choices=sorted(tpch.QUERIES), default=21)
    parser.add_argument("--scale-factor", type=float, default=0.01)
    parser.add_argument("--runs", type=int, default=3, help="Fresh/prestarted session pairs, alternating order")
    parser.add_argument("--warm-repeats", type=int, default=1)
    parser.add_argument("--timeout-seconds", type=float, default=60)
    parser.add_argument("--batch-size", type=int, default=8192)
    parser.add_argument("--execution-parallelism", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--parquet-parallelism", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--max-memory-bytes", type=int, default=tpch.MEMORY_BYTES)
    parser.add_argument("--max-state-rows", type=int, default=tpch.STATE_ROWS)
    parser.add_argument("--max-spill-bytes", type=int, default=tpch.SPILL_BYTES)
    parser.add_argument("--no-spill", action="store_true")
    parser.add_argument(
        "--schema-timings",
        action="store_true",
        help="Time session.sql, Arrow schema arrival and the interval from schema to first batch or EOF.",
    )
    parser.add_argument("--no-filter-distinct-count", action="store_true")
    parser.add_argument(
        "--pair-filter-distinct-count",
        action="store_true",
        help="Run each mode with and without count filtering in adjacent sessions. "
        "Use a multiple of four runs to balance filter order against mode order.",
    )
    parser.add_argument("--no-typed-distinct-count", action="store_true")
    parser.add_argument("--no-fuse-distinct-count", action="store_true")
    parser.add_argument(
        "--worker-residency",
        action="store_true",
        help="Record current and lifetime peak worker RSS after each timed action using Linux procfs.",
    )
    parser.add_argument(
        "--worker-totals",
        action="store_true",
        help="Read cumulative JIT and GC totals after the last action. Requires a worker supporting workerRuntime.",
    )
    parser.add_argument(
        "--worker-runtime-deltas",
        action="store_true",
        help="Add a separate prestarted session with a primed runtime observer and per-query JIT/GC deltas. "
        "Retains fresh/prestarted controls. Requires workerRuntime.",
    )
    parser.add_argument(
        "--thread-scheduler",
        action="store_true",
        help="Add per-thread CPU, context switches and separate born-between-snapshots coverage; "
        "runnable waits still require enabled schedstats.",
    )
    parser.add_argument(
        "--expect-arrow-pool",
        choices=("system", "mimalloc", "jemalloc"),
        help="Verify the Arrow memory pool in each .NET worker after timing. Does not select the allocator.",
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.pair_filter_distinct_count and (
        args.no_filter_distinct_count or args.no_typed_distinct_count or args.no_fuse_distinct_count
    ):
        parser.error("paired filtering requires default distinct-count controls")
    if sys.platform != "linux":
        parser.error("This diagnostic requires Linux procfs")
    if os.getenv("REPARK_CLI") or os.getenv("QENGINE_CLI"):
        parser.error("Unset REPARK_CLI and QENGINE_CLI to use the installed wheel's worker")
    if not 0.001 <= args.scale_factor <= 1:
        parser.error("scale-factor must be between 0.001 and 1")
    if not 0.001 <= args.timeout_seconds <= 2147483.647:
        parser.error("timeout-seconds must be between 0.001 and 2147483.647")
    if args.runs < 1 or args.warm_repeats < 0:
        parser.error("runs must be positive and warm-repeats nonnegative")
    if not 1 <= args.batch_size <= 2**31 - 1 or not 1 <= args.max_state_rows <= 2**31 - 1:
        parser.error("batch-size and max-state-rows must be positive 32-bit integers")
    if any(not 1 <= limit <= 2**63 - 1 for limit in (args.max_memory_bytes, args.max_spill_bytes)):
        parser.error("memory and spill limits must be positive 64-bit integers")
    try:
        tiering = tpch.dotnet_tiering()
    except ValueError as error:
        parser.error(str(error))
    identity = json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10))
    workload = tpch.QUERIES[args.query]
    samples = []
    schema = None
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-tpch-cold-") as scratch:
        root = Path(scratch)
        inputs, canonical, generator = tpch.generate(root, args.scale_factor, workload.tables)
        reference_sql = tpch.oracle_sql(canonical[args.query], workload)
        columns, expected = oracle(root, workload, reference_sql)
        for run in range(args.runs):
            for prestarted, runtime_deltas in session_modes(run, runtime_deltas=args.worker_runtime_deltas):
                for variant in filter_variants(args, run):
                    sample, schema = session_sample(
                        root, workload, columns, expected, variant, prestarted, schema, runtime_deltas=runtime_deltas
                    )
                    if args.pair_filter_distinct_count:
                        sample["filter_distinct_count"] = not variant.no_filter_distinct_count
                    samples.append({"pair": run, **sample})
    evidence = {
        "workload": "tpch-cold-actions-v1",
        "verified": True,
        "query": args.query,
        "repark_dotnet": {"package": version("repark-dotnet"), "native_identity": identity},
        "generator": generator,
        "inputs": inputs,
        "columns": columns,
        "rows": expected,
        "output_schema": schema,
        "repark_dotnet_sql": workload.sql.strip(),
        "reference_sql": reference_sql,
        "dotnet_tiering": tiering,
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "configuration": {
            key: value
            for key, value in vars(args).items()
            if key != "output" and (key not in {"pair_filter_distinct_count", "expect_arrow_pool"} or value)
        },
        "counter_scope": "Enclosing procfs snapshots, with their monotonic read boundaries; process CPU is tick-granular.",
        "residency_scope": "Optional post-action status read outside the timer. VmRSS is current, VmHWM is the "
        "process lifetime peak through sampling. Both are approximate and can include background activity.",
        "runtime_scope": "Optional process totals through dispatch of the final diagnostic request, including "
        "startup, any parse probes and all actions. No warmup or additional query.",
        "runtime_delta_scope": "Optional separate prestarted_runtime sessions retain the fresh and prestarted controls. "
        "One complete workerRuntime response primes the observer before the settled baseline; this does not establish "
        "idle background compilation or GC. Each query has new before/after cumulative readings and their deltas. "
        "Observer RPCs and identity reads are outside query timers. Counter intervals also include observer response "
        "completion/dispatch and concurrent runtime activity; they are not exact query-only attribution. "
        "No extra query or profile runs. Compilation can overlap execution; do not subtract JIT or GC from wall time.",
        "wait_scope": "Lower bound: fresh live-thread lifetimes, otherwise only threads present at both boundaries. "
        "Exited and unobserved threads are missed; thread waits overlap. Disabled or unreadable schedstats are null.",
        "thread_scheduler_scope": "Optional lower bounds from the same enclosing snapshots. Fresh actions use "
        "surviving thread lifetimes; later actions include only matching thread identities at both boundaries. "
        "Observed thread CPU uses verified stat ticks. Independent rounding and sequential reads can make the "
        "sum differ from process CPU. Both describe overlapping work and must never be added together. "
        "Separate born_during_interval lifetimes require an unlisted, previously unidentified thread whose entire "
        "start-tick bin is strictly between before.boot_end_ns and after.boot_start_ns (CLOCK_BOOTTIME, SC_CLK_TCK). "
        "This assumes native Linux procfs and an unchanged observer time namespace: stat start ticks and the boot "
        "clock use the reader's namespace. Tick bins touching a fence, previously listed/reused IDs and unknown "
        "boundaries are excluded. These fences enclose the action and surrounding gaps, not the exact query timer. "
        "Lifetime counters extend to their sequential after-snapshot reads. Born CPU is already part of process CPU; "
        "fresh baselines already include surviving lifetimes, so the separate born cohort is unavailable there. "
        "Missing, reused and unreadable threads are disclosed; threads born and exited between reads are invisible. "
        "Context-switch counts do not measure runnable wait or explain elapsed latency. Reads are sequential, "
        "not atomic. Extra first-pull reads are included in included_observation_seconds and total/Arrow time.",
        "timing_scope": "Instrumented same-interpreter sessions; imports and input generation excluded; OS caches shared. "
        "Optional SQL and schema times are cumulative from the action start. "
        "Schema to first pull measures only the interval after opening the Arrow stream. "
        "First pull includes startup in fresh mode and observes EOF for empty results. "
        "The first-pull snapshot is included in total/Arrow seconds. Startup parse includes initialization and parsing, "
        "not a separate worker-ready measurement. No later profiles are attributed to these actions.",
        "samples": samples,
    }
    encoded = json.dumps(evidence, indent=2, allow_nan=False)
    if args.output is not None:
        args.output.write_text(encoded + "\n")
    print(encoded)


if __name__ == "__main__":
    main()
