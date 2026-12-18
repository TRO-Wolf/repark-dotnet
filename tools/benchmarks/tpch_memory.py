"""Attribute one supervised TPC-H process tree to input generation and complete query calls."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from tools.benchmarks.compare_tpch import _int, _object, _unique_object, load_artifact, validate_artifact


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
    report = _object(load_artifact(resources), "resources")
    if report.get("status") != "passed" or _int(report.get("childExitCode"), "childExitCode") != 0:
        raise ValueError("Expected successful resource supervision")
    if _int(report.get("childProcessGroup"), "childProcessGroup", 1) != memory.process_group:
        raise ValueError("Resource report belongs to a different process group")
    timeline = resources.with_suffix(".samples.jsonl")
    if report.get("timeline") != timeline.name:
        raise ValueError("Resource timeline name mismatch")

    windows = memory.windows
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
                raise ValueError("Timeline starts after generation began")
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

    phases = {}
    for window in windows:
        row = {**observed[window.name].summary(), "driver_peak_to_date_bytes": window.driver_peak_bytes}
        if window.name.endswith(".qengine"):
            timing = artifact.queries[window.name.split(".")[0]].engines["qengine"]
            row["profile_worker_peak_bytes"] = max(
                _int(profile["host_peak_working_set_bytes"], "worker peak")
                for profile in (timing.resources, *timing.additional_resources)
            )
        phases[window.name] = row
    return {**total.summary(), "max_sample_gap_ns": max_gap, "phases": phases, "outside": outside.summary()}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("benchmark", type=Path)
    parser.add_argument("resources", type=Path)
    args = parser.parse_args()
    try:
        result = summarize(args.benchmark, args.resources)
    except (OSError, ValueError, OverflowError, RecursionError) as error:
        print(str(error), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
