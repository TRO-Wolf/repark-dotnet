"""Cross-check a completed local Iceberg recovery run against its log and resource samples."""

from __future__ import annotations

import argparse
import json
import math
import re
import signal
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

from qualify_mixed_soak import FAULTS, QUALIFICATION_SECONDS


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _check_pins(record: dict[str, Any], readers: int, registered: bool, interrupted: bool) -> None:
    if interrupted:
        exit_code = record.get("reader_coordinator_exit")
        _require(type(exit_code) is int and exit_code == -signal.SIGKILL, "Missing reader coordinator interruption")
    else:
        _require("reader_coordinator_exit" not in record, "Undeclared reader coordinator interruption")
    if not registered:
        _require("reader_pins" not in record, "Undeclared reader registrations")
        return
    expected = {
        "registered": readers,
        "after_crash": readers,
        "after_recovery": readers,
        "after_compaction": readers,
        "remaining_after_release": list(range(readers - 1, -1, -1)),
        "history_before_release": 2,
        "history_after_release": 3,
    }
    # Python considers booleans and exact floats equal to integer counts.
    _require(
        json.dumps(record.get("reader_pins"), sort_keys=True) == json.dumps(expected, sort_keys=True),
        "Reader pin lifecycle evidence mismatch",
    )


def _check_epochs(
    report: dict[str, Any], log: Path, require_registered_readers: bool, require_coordinator_loss: bool
) -> None:
    elapsed = report["elapsed_seconds"]
    _require(
        report["status"] == "passed"
        and report["classification"] == "two_hour_qualification"
        and math.isfinite(elapsed)
        and elapsed >= QUALIFICATION_SECONDS,
        "Missing completed two-hour recovery run",
    )
    _require(report["cleanup_complete"] is True and report["rest_staging_attempts"] == 0, "Unsafe final state")
    epochs = report["epochs"]
    registered = "registered_reader_epochs" in report
    _require(registered or not require_registered_readers, "Missing registered reader coverage")
    interrupted = "reader_coordinator_interruptions" in report
    _require(interrupted or not require_coordinator_loss, "Missing reader coordinator interruption")
    if interrupted:
        _require(
            registered
            and type(report["reader_coordinator_interruptions"]) is int
            and report["reader_coordinator_interruptions"] == epochs,
            "Incomplete reader coordinator interruption coverage",
        )
    if registered:
        _require(
            type(report["registered_reader_epochs"]) is int
            and report["registered_reader_epochs"] == epochs
            and type(report["readers"]) is int
            and 1 <= report["readers"] <= 4,
            "Incomplete registered reader coverage",
        )
    _require(
        epochs >= len(FAULTS)
        and report["readers"] > 0
        and report["reader_scans"] >= report["active_reader_scans"] >= epochs * report["readers"],
        "Insufficient recovery or reader progress",
    )
    counts: Counter[str] = Counter()
    seconds = 0.0
    with log.open(encoding="utf-8") as stream:
        banner = stream.readline().strip()
        _require(re.fullmatch(r"Offline data test:\s+lo, net:\[\d+\]", banner) is not None, "Missing loopback evidence")
        for i in range(epochs):
            record = json.loads(stream.readline())
            fault, _ = FAULTS[i % len(FAULTS)]
            _require(record["epoch"] == i + 1 and record["fault"] == fault, "Unexpected recovery sequence")
            _require(seconds < record["seconds"] <= elapsed, "Inconsistent epoch time")
            _check_pins(record, report["readers"], registered, interrupted)
            counts[fault] += 1
            seconds = record["seconds"]
        terminal = json.loads(stream.readline())
        _require(
            json.dumps(terminal, sort_keys=True) == json.dumps(report, sort_keys=True) and not stream.read().strip(),
            "Terminal report mismatch",
        )
    _require(seconds >= QUALIFICATION_SECONDS, "Epoch log ends before the qualification deadline")
    _require(counts == report["crashes"], "Fault totals differ from the log")
    last = report["last_epoch"]
    _check_pins(last, report["readers"], registered, interrupted)
    fault, exit_code = FAULTS[(epochs - 1) % len(FAULTS)]
    recovered = last["recovery_receipt"]
    progress = last["checkpoint_progress"]
    compacted = last["maintenance_receipt"]
    _require(
        last["epoch"] == epochs - 1
        and last["fault"] == fault
        and last["expected_crash_exit"] == exit_code
        and recovered["status"] == "replayed"
        and recovered["commit_id"] == progress["commit"]
        and recovered["snapshot_id"] == progress["target"]
        and recovered["table_uuid"] == compacted["table_uuid"]
        and recovered["snapshot_id"] != compacted["snapshot_id"]
        and recovered["commit_id"] != compacted["commit_id"]
        and compacted["status"] == "committed"
        and compacted["rows"] == last["rows"] == 3 * recovered["rows"]
        and recovered["rows"] == 2 * report["rows_per_write"] > 0
        and compacted["input_files"] == 3
        and compacted["output_files"] == 1,
        "Final checkpoint or compaction evidence mismatch",
    )


def _check_resources(path: Path, elapsed: float) -> dict[str, int]:
    summary = json.loads(path.read_text(encoding="utf-8"))
    _require(
        summary["status"] == "passed"
        and summary["childExitCode"] == 0
        and math.isfinite(summary["elapsedSeconds"])
        and summary["elapsedSeconds"] >= elapsed,
        "Missing successful resource supervision for the full run",
    )
    timeline = path.with_suffix(".samples.jsonl")
    _require(summary["timeline"] == timeline.name, "Unexpected resource timeline")
    host = summary["hosts"]["coordinator"]
    ram = host["minEffectiveAvailableRamBytes"]
    disk = host["minDiskFreeBytes"]
    reserves = summary["reserveBytes"]
    _require(
        ram >= reserves["coordinatorRam"] and min(disk.values()) >= reserves["coordinatorDisk"],
        "Resource reserve breached",
    )
    first_sample = timestamp = datetime.fromisoformat(summary["startedAt"])
    count = peak = 0
    min_ram: int | None = None
    min_disk: dict[str, int] = {}
    with timeline.open(encoding="utf-8") as stream:
        for line in stream:
            sample = json.loads(line)
            previous = timestamp
            timestamp = datetime.fromisoformat(sample["utc"])
            _require(timestamp >= previous, "Resource sample predates supervision or the previous sample")
            if count == 0:
                first_sample = timestamp
            current = sample["hosts"]["coordinator"]
            available = current["effectiveAvailableRamBytes"]
            min_ram = available if min_ram is None else min(min_ram, available)
            _require(current["diskFreeBytes"].keys() == disk.keys(), "Inconsistent disk coverage")
            for name, free in current["diskFreeBytes"].items():
                min_disk[name] = min(min_disk.get(name, free), free)
            peak = max(peak, sample["childTreeRssBytes"])
            count += 1
    _require(
        count == summary["sampleCount"] >= 2
        and (timestamp - first_sample).total_seconds() >= QUALIFICATION_SECONDS
        and min_ram == ram
        and min_disk == disk
        and peak == summary["peakSampledChildTreeRssBytes"],
        "Resource report differs from the timeline",
    )
    return {"samples": count, "min_ram_bytes": ram, "min_disk_bytes": min(disk.values()), "peak_rss_bytes": peak}


def verify(
    report: Path,
    log: Path,
    resources: Path,
    *,
    require_registered_readers: bool = False,
    require_coordinator_loss: bool = False,
) -> dict[str, object]:
    """Check consistency of the original artifacts from a single supervised run."""
    data = json.loads(report.read_text(encoding="utf-8"))
    _check_epochs(data, log, require_registered_readers, require_coordinator_loss)
    return {
        "version": data["qengine_version"],
        "registered_reader_epochs": data.get("registered_reader_epochs", 0),
        "reader_coordinator_interruptions": data.get("reader_coordinator_interruptions", 0),
        "elapsed_seconds": data["elapsed_seconds"],
        "epochs": data["epochs"],
        "faults": data["crashes"],
        "reader_scan_pairs": data["reader_scans"],
        "active_reader_scan_pairs": data["active_reader_scans"],
        **_check_resources(resources, data["elapsed_seconds"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("report", "log", "resources"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument(
        "--require-registered-readers", action="store_true", help="Require pin and release evidence in every epoch"
    )
    parser.add_argument(
        "--require-coordinator-loss",
        action="store_true",
        help="Require an interrupted reader coordinator in every epoch",
    )
    args = parser.parse_args()
    try:
        result = verify(
            args.report,
            args.log,
            args.resources,
            require_registered_readers=args.require_registered_readers,
            require_coordinator_loss=args.require_coordinator_loss,
        )
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
        parser.error(f"Invalid endurance evidence ({exc})")
    print(json.dumps(result, allow_nan=False))


if __name__ == "__main__":
    main()
