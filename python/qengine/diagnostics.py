"""Bounded, opt-in local SQL MERGE phase diagnostics.

Use ``with capture_merge_phases() as capture: ...`` and inspect
``capture.to_dict()``. Include source creation in the context to measure Arrow
conversion and IPC staging; those normally precede the eager SQL call. Timings
are inclusive, may overlap, and must not be added together. No SQL, source
values, paths, catalog identifiers or credentials are retained.
"""

from __future__ import annotations

import json
import math
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from functools import wraps
from time import perf_counter
from typing import Any, Callable, Iterator, ParamSpec, TypeVar

_CURRENT: ContextVar[MergePhaseCapture | None] = ContextVar("qengine_merge_phases", default=None)
_PARENTS: ContextVar[tuple[int, ...]] = ContextVar("qengine_merge_phase_parents", default=())
_P = ParamSpec("_P")
_R = TypeVar("_R")
_MARKER = "qengineMergePhases"
_HOST_PHASES = frozenset(
    (
        "request-read-parse",
        "mutation-parse-catalog",
        "plan-prepare",
        "source-bind",
        "mutation-execute-receipt",
        "response-write",
    )
)
_METER_PARENTS = {
    "merge/source-index": "write/stage",
    "merge/target-output": "write/stage",
    "merge/probe-window": "merge/target-output",
    "merge/matched-commit": "write/stage",
    "write/stage": "host/mutation-execute-receipt",
    "write/data-sync": "host/mutation-execute-receipt",
    "write/retry-digest": "host/mutation-execute-receipt",
    "write/commit": "host/mutation-execute-receipt",
    "write/promotion": "write/commit",
    "write/manifest": "write/commit",
    "write/directory-sync": "write/commit",
    "write/publish": "write/commit",
}


def _milliseconds(value: object) -> bool:
    return type(value) in (int, float) and 0 <= value <= 86_400_000 and math.isfinite(value)  # type: ignore[operator,arg-type]


def _host_report(value: object, query_id: str) -> dict[str, Any] | None:
    if (
        not isinstance(value, dict)
        or type(value.get("schemaVersion")) is not int
        or value.get("schemaVersion") != 1
        or value.get("queryId") != query_id
    ):
        return None
    elapsed, succeeded = value.get("managedHostMs"), value.get("succeeded")
    host, meter, operations = value.get("hostPhasesMs"), value.get("meterPhases"), value.get("spillOperations")
    if (
        not _milliseconds(elapsed)
        or type(succeeded) is not bool
        or not isinstance(host, dict)
        or not isinstance(meter, dict)
        or not isinstance(operations, dict)
    ):
        return None
    phases: dict[str, Any] = {}
    for name, parent in _METER_PARENTS.items():
        phase = meter.get(name)
        if not isinstance(phase, dict):
            continue
        total, count = phase.get("totalMs"), phase.get("count")
        if _milliseconds(total) and type(count) is int and 0 <= count <= 2**63 - 1:
            phases[name] = {"totalMs": total, "count": count, "parent": parent}
    return {
        "schemaVersion": 1,
        "queryId": query_id,
        "succeeded": succeeded,
        "managedHostMs": elapsed,
        "timingSemantics": "inclusive_aggregate_intervals_do_not_sum",
        "hostPhasesMs": {name: host[name] for name in _HOST_PHASES if name in host and _milliseconds(host[name])},
        "meterPhases": phases,
        "spillOperations": {
            name: operations[name]
            for name in ("lookup", "mark", "commit", "insert", "page-count")
            if type(operations.get(name)) is int and 0 <= operations[name] <= 2**63 - 1
        },
        "startupScope": "managed_entry_to_response_written_excludes_runtime_bootstrap",
    }


class MergePhaseCapture:
    """One capture. Exported dictionaries are independent snapshots."""

    def __init__(self, max_events: int, max_requests: int) -> None:
        for name, value, maximum in (("max_events", max_events, 4096), ("max_requests", max_requests, 128)):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be an integer from 1 to {maximum}")
        self._max_events, self._max_requests = max_events, max_requests
        self._started = perf_counter()
        self._events: list[dict[str, Any]] = []
        self._requests: list[dict[str, Any]] = []
        self._dropped_events = self._dropped_requests = 0

    def to_dict(self) -> dict[str, Any]:
        """Return schema-v1 diagnostics; durations are milliseconds and inclusive."""
        return deepcopy(
            {
                "schema_version": 1,
                "timing_semantics": "inclusive_intervals_do_not_sum",
                "python_events": self._events,
                "requests": self._requests,
                "dropped_events": self._dropped_events,
                "dropped_requests": self._dropped_requests,
            }
        )

    @contextmanager
    def _measure(self, name: str) -> Iterator[None]:
        # Reserve before entering so parents precede children and the retained
        # event list never grows beyond the configured bound.
        if len(self._events) >= self._max_events:
            self._dropped_events += 1
            yield
            return
        started = perf_counter()
        parents = _PARENTS.get()
        index = len(self._events)
        event = {
            "phase": name,
            "start_ms": (started - self._started) * 1000,
            "duration_ms": 0.0,
            "parent": parents[-1] if parents else None,
        }
        self._events.append(event)
        token = _PARENTS.set((*parents, index))
        try:
            yield
        finally:
            event["duration_ms"] = (perf_counter() - started) * 1000
            _PARENTS.reset(token)

    def _host(self, stderr: bytes, query_id: str, transport_ms: float) -> None:
        if len(self._requests) >= self._max_requests:
            self._dropped_requests += 1
            return
        report: dict[str, Any] = {"query_id": query_id, "host_profile_available": False, "transport_ms": transport_ms}
        # Diagnostics can never change a successful receipt or an engine error.
        # Read only a bounded tail, and retain only our versioned, bounded shape.
        for line in stderr[-65536:].splitlines():
            if len(line) > 32768:
                continue
            try:
                value = json.loads(line)
                host = _host_report(value.get(_MARKER), query_id) if isinstance(value, dict) else None
                if host is not None:
                    report["host"] = host
                    report["host_profile_available"] = True
                    elapsed = host.get("managedHostMs")
                    if isinstance(elapsed, (int, float)):
                        report["bootstrap_exit_transport_residual_ms"] = max(0.0, transport_ms - elapsed)
                    break
            except (ValueError, TypeError, AttributeError):
                continue
        self._requests.append(report)


@contextmanager
def capture_merge_phases(*, max_events: int = 256, max_requests: int = 16) -> Iterator[MergePhaseCapture]:
    """Capture this context's Python work and one-shot native SQL MERGE requests.

    Bounds are 1..4096 events and 1..128 requests. Nested captures are isolated.
    The context does not change receipts, errors, query options or worker reuse.
    Native measurements use the bundled/current checkout host. Custom hosts
    retain their command line and can report ``host_profile_available=False``.
    """
    capture = MergePhaseCapture(max_events, max_requests)
    token = _CURRENT.set(capture)
    parents = _PARENTS.set(())
    try:
        yield capture
    finally:
        _PARENTS.reset(parents)
        _CURRENT.reset(token)


def _phase(name: str) -> Callable[[Callable[_P, _R]], Callable[_P, _R]]:
    """One context lookup, and no additional clock reads on the default path."""

    def decorate(function: Callable[_P, _R]) -> Callable[_P, _R]:
        @wraps(function)
        def measured(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            capture = _CURRENT.get()
            if capture is None:
                return function(*args, **kwargs)
            with capture._measure(name):
                return function(*args, **kwargs)

        return measured

    return decorate
