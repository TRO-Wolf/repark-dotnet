"""Attribute one supervised TPC-H process tree to input generation and complete query calls."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from tools.benchmarks.compare_tpch import (
    MemoryWindow,
    _int,
    _list,
    _object,
    _unique_object,
    compare_artifacts,
    load_artifact,
    validate_artifact,
)
from tools.benchmarks.run_tpch_matrix import ORDER, check_matrix_client, synchronized_evidence


@dataclass
class Samples:
    count: int = 0
    peak: int | None = None

    def add(self, rss: int) -> None:
        self.count += 1
        self.peak = max(rss, self.peak or 0)

    def summary(self) -> dict[str, int | None]:
        return {"samples": self.count, "sampled_tree_peak_bytes": self.peak}


def _timestamp(value: object) -> int:
    if not isinstance(value, str):
        raise ValueError("Missing sample timestamp")
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() != timedelta(0):
        raise ValueError("Expected a UTC timestamp")
    delta = instant - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1000


def summarize(benchmark: Path, resources: Path) -> dict[str, object]:
    """Join by process group and UTC interval. Keep unsampled phases and gaps visible."""
    artifact = validate_artifact(load_artifact(benchmark))
    memory = artifact.memory
    if memory is None:
        raise ValueError("Run tools/benchmarks/tpch.py with --memory-phases")
    result = sample_windows(list(memory.windows), resources, memory.process_group)
    phases = _object(result["phases"], "phases")
    for window in memory.windows:
        row = _object(phases[window.name], "phase")
        row["driver_peak_to_date_bytes"] = window.driver_peak_bytes
        if window.name.endswith(".repark_dotnet"):
            timing = artifact.queries[window.name.split(".")[0]].engines["repark_dotnet"]
            row["profile_worker_peak_bytes"] = max(
                _int(profile["host_peak_working_set_bytes"], "worker peak")
                for profile in (timing.resources, *timing.additional_resources)
            )
        phases[window.name] = row
    result["phases"] = phases
    return result


def sample_windows(windows: list[MemoryWindow], resources: Path, process_group: int) -> dict[str, object]:
    """Use the existing supervisor's global tree; never sum independent worker maxima."""
    if not windows:
        raise ValueError("Missing memory windows")
    for left, right in zip(windows, windows[1:]):
        if left.end_utc_ns > right.start_utc_ns:
            raise ValueError("Overlapping memory attribution windows")
    report = _object(load_artifact(resources), "resources")
    if report.get("status") != "passed" or _int(report.get("childExitCode"), "childExitCode") != 0:
        raise ValueError("Expected successful resource supervision")
    if _int(report.get("childProcessGroup"), "childProcessGroup", 1) != process_group:
        raise ValueError("Resource report belongs to a different process group")
    timeline = resources.with_suffix(".samples.jsonl")
    if report.get("timeline") != timeline.name:
        raise ValueError("Resource timeline name mismatch")

    observed = {window.name: Samples() for window in windows}
    outside = Samples()
    total = Samples()
    previous: int | None = None
    max_gap = index = 0
    start = _timestamp(report.get("startedAt"))
    with timeline.open(encoding="utf-8") as stream:
        for line in stream:
            sample = _object(json.loads(line, object_pairs_hook=_unique_object), "sample")
            stamp = _timestamp(sample.get("utc"))
            rss = _int(sample.get("childTreeRssBytes"), "childTreeRssBytes")
            if stamp < start or (previous is not None and stamp <= previous):
                raise ValueError("Invalid sample order")
            if previous is not None:
                max_gap = max(max_gap, stamp - previous)
            elif stamp > windows[0].start_utc_ns:
                raise ValueError("Timeline starts after the first measured phase began")
            # Half-open intervals avoid charging a boundary sample to two phases.
            while index < len(windows) and stamp >= windows[index].end_utc_ns:
                index += 1
            if index < len(windows) and stamp >= windows[index].start_utc_ns:
                observed[windows[index].name].add(rss)
            else:
                outside.add(rss)
            total.add(rss)
            previous = stamp

    if previous is None or previous < windows[-1].end_utc_ns:
        raise ValueError("Timeline ends before the final query finished")
    if total.count != _int(report.get("sampleCount"), "sampleCount", 2) or total.peak != _int(
        report.get("peakSampledChildTreeRssBytes"), "peakSampledChildTreeRssBytes"
    ):
        raise ValueError("Timeline sample count or peak disagrees with resource report")

    phases = {window.name: observed[window.name].summary() for window in windows}
    return {**total.summary(), "max_sample_gap_ns": max_gap, "phases": phases, "outside": outside.summary()}


def summarize_matrix(benchmark: Path, resources: Path) -> dict[str, object]:
    plan = _object(load_artifact(benchmark / "plan.json"), "plan")
    if plan.get("synchronize_clients") is not True or plan.get("order") != list(ORDER):
        raise ValueError("Expected a synchronized ABBA matrix")
    clients = len(_list(plan.get("placements"), "placements"))
    buffered = plan.get("buffer_parquet_input")
    if not 1 <= clients <= 8:
        raise ValueError("Invalid matrix client count")
    windows: list[MemoryWindow] = []
    workers: dict[str, object] = {}
    groups: set[int] = set()
    reference: object | None = None
    candidate_reference: object | None = None
    for label in ORDER:
        artifacts = [load_artifact(benchmark / f"{label}-{client}.json") for client in range(clients)]
        for artifact in artifacts:
            if reference is None:
                reference = artifact
            check_matrix_client(reference, artifact, label, buffered, plan.get("expect_added_capability"))
            if label.startswith("b"):
                if candidate_reference is None:
                    candidate_reference = artifact
                else:
                    compare_artifacts(candidate_reference, artifact)
        evidence = synchronized_evidence(artifacts)
        groups.add(_int(evidence["process_group"], "process_group", 1))
        workers[label] = evidence["worker_profiles"]
        for raw in _list(evidence["actions"], "actions"):
            action = _object(raw, "action")
            windows.append(
                MemoryWindow(
                    f"{label}.{action['name']}",
                    _int(action["start_utc_ns"], "action start", 1),
                    _int(action["end_utc_ns"], "action end", 1),
                    0,
                )
            )
    if len(groups) != 1:
        raise ValueError("Matrix clients belong to different process groups")
    return {
        **sample_windows(windows, resources, groups.pop()),
        "window_scope": "intersection of all clients' matching RePark .NET actions",
        "worker_peak_scope": "per-profile worker lifetime observations; maxima are not simultaneous or additive",
        "worker_profiles": workers,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("benchmark", type=Path)
    parser.add_argument("resources", type=Path)
    parser.add_argument("--matrix", action="store_true", help="Attribute a synchronized run_tpch_matrix directory")
    args = parser.parse_args()
    try:
        result = (summarize_matrix if args.matrix else summarize)(args.benchmark, args.resources)
    except (OSError, ValueError, OverflowError, RecursionError) as error:
        print(str(error), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
