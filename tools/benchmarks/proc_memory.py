"""Sanitized Linux smaps summaries; categories describe mappings, not allocator ownership."""

from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path
from time import perf_counter_ns
from typing import TypedDict

_HEADER = re.compile(
    r"([0-9a-fA-F]+)-([0-9a-fA-F]+)\s+[r-][w-][x-][ps]\s+[0-9a-fA-F]+\s+"
    r"[0-9a-fA-F]+:[0-9a-fA-F]+\s+([0-9]+)(?:\s+(.*))?"
)
_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_KIB = re.compile(r"([0-9]+)\s+kB")
_FIELDS = ("Rss", "Private_Dirty", "Anonymous")
_CATEGORIES = (
    "anonymous",
    "heap",
    "stack",
    "named_anonymous",
    "named_shared_anonymous",
    "file",
    "special",
    "other_named",
)


class MemoryMetrics(TypedDict):
    mapping_count: int
    rss_bytes: int
    private_dirty_bytes: int
    anonymous_bytes: int
    non_anonymous_rss_bytes: int
    private_anonymous_dirty_min_bytes: int
    private_anonymous_dirty_max_bytes: int


class MappingSummary(TypedDict):
    totals: MemoryMetrics
    categories: dict[str, MemoryMetrics]


class MappingSnapshot(TypedDict):
    source: str
    status: str
    pid: int
    expected_process_start_ticks: int
    process_start_ticks_before: int | None
    process_start_ticks_after: int | None
    read_attempts: int
    read_start_ns: int
    read_end_ns: int
    totals: MemoryMetrics | None
    categories: dict[str, MemoryMetrics] | None
    errors: list[str]


class ProcessChangedError(ValueError):
    """An observation cannot be attributed to the original worker."""


def _empty_metrics() -> MemoryMetrics:
    return MemoryMetrics(
        mapping_count=0,
        rss_bytes=0,
        private_dirty_bytes=0,
        anonymous_bytes=0,
        non_anonymous_rss_bytes=0,
        private_anonymous_dirty_min_bytes=0,
        private_anonymous_dirty_max_bytes=0,
    )


def _category(name: str, inode: int) -> str:
    if name == "[heap]":
        return "heap"
    if name == "[stack]" or name.startswith("[stack:"):
        return "stack"
    if name.startswith("[anon:"):
        return "named_anonymous"
    if name.startswith("[anon_shmem:"):
        return "named_shared_anonymous"
    if name.startswith("["):
        return "special"
    if inode:
        return "file"
    return "other_named" if name else "anonymous"


def parse_smaps(lines: Iterable[str]) -> MappingSummary:
    """Partition VMAs once; Anonymous in a file VMA includes anonymous COW pages.

    Private_Dirty and Anonymous overlap, but smaps does not expose their exact
    intersection. Sum per-VMA lower/upper bounds rather than inventing a count.
    Require complete known counters and VmFlags; never publish partial totals.
    """
    categories = {name: _empty_metrics() for name in _CATEGORIES}
    current: str | None = None
    fields: dict[str, int] = {}
    flags = False
    previous_end = 0
    mapping_size = 0

    def finish() -> None:
        if current is None:
            return
        if any(name not in fields for name in _FIELDS) or not flags:
            raise ValueError("Incomplete smaps mapping")
        rss, dirty, anonymous = (fields[name] for name in _FIELDS)
        if rss > mapping_size or dirty > rss or anonymous > rss:
            raise ValueError("Inconsistent smaps counters")
        metrics = categories[current]
        metrics["mapping_count"] += 1
        metrics["rss_bytes"] += rss
        metrics["private_dirty_bytes"] += dirty
        metrics["anonymous_bytes"] += anonymous
        metrics["non_anonymous_rss_bytes"] += rss - anonymous
        metrics["private_anonymous_dirty_min_bytes"] += max(0, dirty - (rss - anonymous))
        metrics["private_anonymous_dirty_max_bytes"] += min(dirty, anonymous)

    for raw in lines:
        line = raw.strip()
        if not line:
            continue
        header = _HEADER.fullmatch(line)
        if header is not None:
            finish()
            start, end = (int(header[i], 16) for i in (1, 2))
            if start < previous_end or end <= start:
                raise ValueError("Overlapping or unordered smaps mappings")
            previous_end = end
            mapping_size = end - start
            current = _category((header[4] or "").strip(), int(header[3]))
            fields = {}
            flags = False
            continue
        key, separator, value = line.partition(":")
        if current is None or not separator or _KEY.fullmatch(key) is None:
            raise ValueError("Malformed smaps mapping or field")
        if key in _FIELDS:
            number = _KIB.fullmatch(value.strip())
            if key in fields or number is None:
                raise ValueError("Invalid or duplicate smaps counter")
            fields[key] = int(number[1]) * 1024
        elif key == "VmFlags":
            if flags or any(re.fullmatch(r"[a-z]{2}", flag) is None for flag in value.split()):
                raise ValueError("Invalid or duplicate smaps flags")
            flags = True
    finish()
    totals = _empty_metrics()
    for metrics in categories.values():
        # TypedDict keys are explicit so type checking also guards schema changes.
        totals["mapping_count"] += metrics["mapping_count"]
        totals["rss_bytes"] += metrics["rss_bytes"]
        totals["private_dirty_bytes"] += metrics["private_dirty_bytes"]
        totals["anonymous_bytes"] += metrics["anonymous_bytes"]
        totals["non_anonymous_rss_bytes"] += metrics["non_anonymous_rss_bytes"]
        totals["private_anonymous_dirty_min_bytes"] += metrics["private_anonymous_dirty_min_bytes"]
        totals["private_anonymous_dirty_max_bytes"] += metrics["private_anonymous_dirty_max_bytes"]
    if not totals["mapping_count"]:
        raise ValueError("Empty smaps input")
    return {"totals": totals, "categories": categories}


def parse_process_start_ticks(text: str, pid: int) -> int:
    """Read stat field 22 despite spaces or closing parentheses in comm."""
    prefix, separator, suffix = text.rpartition(")")
    fields = suffix.split()
    process, opening, _ = prefix.partition("(")
    if not separator or not opening or process.strip() != str(pid) or len(fields) < 20:
        raise ValueError("Malformed process identity")
    if not fields[19].isascii() or not fields[19].isdecimal():
        raise ValueError("Invalid process start ticks")
    return int(fields[19])


def process_start_ticks(pid: int, proc: Path = Path("/proc")) -> int:
    if type(pid) is not int or pid <= 0:
        raise ValueError("Invalid worker PID")
    return parse_process_start_ticks((proc / str(pid) / "stat").read_text(), pid)


def mapping_snapshot(pid: int, expected_start_ticks: int, proc: Path = Path("/proc")) -> MappingSnapshot:
    """Read after a worker RPC, retaining only verified complete summaries.

    This is a sequential, potentially intrusive kernel walk, not an atomic RSS
    reading. File VMAs can include shmem/memfd and anonymous COW pages. The
    non-anonymous remainder is not proof of disk backing or reclaimability.
    """
    if type(pid) is not int or pid <= 0 or type(expected_start_ticks) is not int or expected_start_ticks < 0:
        raise ValueError("Invalid expected worker identity")
    result = MappingSnapshot(
        source="linux_proc_smaps",
        status="unavailable",
        pid=pid,
        expected_process_start_ticks=expected_start_ticks,
        process_start_ticks_before=None,
        process_start_ticks_after=None,
        read_attempts=0,
        read_start_ns=perf_counter_ns(),
        read_end_ns=0,
        totals=None,
        categories=None,
        errors=[],
    )
    summary: MappingSummary | None = None
    for phase in ("before", "after"):
        try:
            ticks = process_start_ticks(pid, proc)
        except (OSError, ValueError) as error:
            result["errors"].append(f"process_stat_{phase}_unavailable: {type(error).__name__}")
        else:
            if ticks != expected_start_ticks:
                raise ProcessChangedError("Worker changed during mapping observation")
            if phase == "before":
                result["process_start_ticks_before"] = ticks
            else:
                result["process_start_ticks_after"] = ticks
        if phase == "before" and result["process_start_ticks_before"] is not None:
            # Linux can change a mapping while smaps is being read. Discard
            # the entire inconsistent snapshot and retry once within the same
            # identity fences. Keep persistent failures visible as missing data.
            for attempt in (1, 2):
                result["read_attempts"] = attempt
                try:
                    with (proc / str(pid) / "smaps").open() as stream:
                        summary = parse_smaps(stream)
                except (OSError, ValueError) as error:
                    if isinstance(error, ValueError) and attempt == 1:
                        continue
                    result["errors"].append(f"smaps_unavailable: {type(error).__name__}")
                break
    result["read_end_ns"] = perf_counter_ns()
    if not result["errors"] and summary is not None:
        result["status"] = "ok"
        result["totals"] = summary["totals"]
        result["categories"] = summary["categories"]
    return result
