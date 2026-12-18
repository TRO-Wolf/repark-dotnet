"""Summarize two orders of matched TPC-H runs, with optional unchanged controls."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from statistics import median

from tools.benchmarks.compare_tpch import (
    Artifact,
    ComparisonError,
    Object,
    Timing,
    _number,
    compare_artifacts,
    load_artifact,
    validate_artifact,
)


def _timings(samples: list[tuple[float, ...]]) -> Object:
    """Input order after pairing is A1, A2, B1, B2."""
    a1, a2, b1, b2 = samples
    before, after = median(a1 + a2), median(b1 + b2)
    return {
        "samples_per_side": len(a1) + len(a2),
        "baseline_seconds": before,
        "candidate_seconds": after,
        "delta_seconds": after - before,
        "ratio": _number(after / before, "pooled timing ratio"),
        "pair_ratios": [_number(median(b) / median(a), "paired timing ratio") for a, b in ((a1, b1), (a2, b2))],
    }


def _engine(values: list[Timing]) -> Object:
    return {
        "cold": _timings([item.cold for item in values]),
        "warm": _timings([item.warm for item in values]),
        "session_actions": _timings([item.session_actions for item in values]),
        "phase_median_seconds": {
            key: {
                "baseline": median(values[0].phases[key] + values[1].phases[key]),
                "candidate": median(values[2].phases[key] + values[3].phases[key]),
            }
            for key in values[0].phases
        },
    }


def _group(artifacts: list[Artifact], order: str) -> Object:
    # Adjacent processes form a pair. Keep the sign B/A when B precedes A.
    indexes = (0, 3, 1, 2) if order == "ABBA" else (1, 2, 0, 3)
    paired = [artifacts[i] for i in indexes]
    result: Object = {}
    for key, query in paired[0].queries.items():
        result[key] = {
            "rows": query.row_count,
            "output_sha256": query.identity,
            "engines": {
                engine: _engine([item.queries[key].engines[engine] for item in paired]) for engine in query.engines
            },
        }
    return result


def summarize_orders(
    abba: list[Path],
    baab: list[Path],
    *,
    control_abba: list[Path] | None = None,
    control_baab: list[Path] | None = None,
) -> Object:
    """Compare strict matches. Check execution order against the recorded UTC windows."""
    groups = {"ABBA": abba, "BAAB": baab}
    if control_abba is not None or control_baab is not None:
        if control_abba is None or control_baab is None:
            raise ComparisonError("Supply both control orders")
        groups.update(control_ABBA=control_abba, control_BAAB=control_baab)
    anchor: object = None
    intervals: list[tuple[int, int, str]] = []
    comparisons: Object = {}
    for label, paths in groups.items():
        if len(paths) != 4:
            raise ComparisonError(f"{label}: expected four reports in execution order")
        runs: list[Artifact] = []
        first = previous_end = 0
        for path in paths:
            raw = load_artifact(path)
            run = validate_artifact(raw)
            if run.memory is None:
                raise ComparisonError(f"{label}: run tools/benchmarks/tpch.py with --memory-phases")
            start = run.memory.windows[0].start_utc_ns
            if start < previous_end:
                raise ComparisonError(f"{label}: overlapping or out-of-order reports")
            if not runs:
                first = start
            previous_end = run.memory.windows[-1].end_utc_ns
            # Apply all pairwise comparator safeguards, including typed results,
            # across the entire experiment, even between the two control groups.
            if anchor is None:
                anchor = raw
            else:
                compare_artifacts(anchor, raw)
            runs.append(run)
        if any(first < end and previous_end > begin for begin, end, _ in intervals):
            raise ComparisonError(f"{label}: overlapping or interleaved groups")
        intervals.append((first, previous_end, label))
        comparisons[label] = _group(runs, label.removeprefix("control_"))
    return {
        "groups": comparisons,
        "execution_order": [label for _, _, label in sorted(intervals)],
        "ratio": "candidate / baseline",
        "scope": "Session totals include only timed actions. Build assignment and host isolation require separate evidence.",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for group in ("abba", "baab", "control-abba", "control-baab"):
        parser.add_argument(
            f"--{group}", nargs=4, type=Path, required=not group.startswith("control-"), metavar="REPORT"
        )
    args = parser.parse_args(argv)
    try:
        result = summarize_orders(args.abba, args.baab, control_abba=args.control_abba, control_baab=args.control_baab)
        print(json.dumps(result, allow_nan=False))
    except (ValueError, OverflowError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
