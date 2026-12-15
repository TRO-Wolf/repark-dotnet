"""Synthetic artifact checks exercise the verifier without running an endurance job in CI."""

from __future__ import annotations

import json
import signal
from pathlib import Path
from typing import Any

import pytest
from verify_mixed_soak import verify


@pytest.fixture
def evidence(tmp_path: Path) -> tuple[Path, Path, Path]:
    report = tmp_path / "endurance.json"
    log = tmp_path / "endurance.log"
    resources = tmp_path / "resources.json"
    faults = ["lost_ack", "before_cursor", "after_cursor"]
    data = {
        "qengine_version": "fixture",
        "status": "passed",
        "classification": "two_hour_qualification",
        "elapsed_seconds": 7202,
        "epochs": 30,
        "crashes": dict.fromkeys(faults, 10),
        "readers": 2,
        "reader_scans": 300,
        "active_reader_scans": 150,
        "rows_per_write": 4,
        "cleanup_complete": True,
        "rest_staging_attempts": 0,
        "last_epoch": {
            "epoch": 29,
            "fault": "after_cursor",
            "expected_crash_exit": 73,
            "rows": 24,
            "recovery_receipt": {
                "status": "replayed",
                "table_uuid": "sink",
                "commit_id": "append",
                "snapshot_id": 3,
                "rows": 8,
            },
            "checkpoint_progress": {"commit": "append", "target": 3},
            "maintenance_receipt": {
                "status": "committed",
                "table_uuid": "sink",
                "snapshot_id": 4,
                "commit_id": "compact",
                "input_files": 3,
                "output_files": 1,
                "rows": 24,
            },
        },
    }
    report.write_text(json.dumps(data))
    with log.open("w") as stream:
        print("Offline data test:  lo, net:[321]", file=stream)
        for i in range(30):
            print(json.dumps({"epoch": i + 1, "seconds": 240 * (i + 1), "fault": faults[i % 3]}), file=stream)
        print(json.dumps(data), file=stream)
    summary = {
        "status": "passed",
        "childExitCode": 0,
        "elapsedSeconds": 7203,
        "startedAt": "2026-01-01T00:00:00+00:00",
        "timeline": "resources.samples.jsonl",
        "sampleCount": 3,
        "peakSampledChildTreeRssBytes": 100,
        "reserveBytes": {"coordinatorRam": 200, "coordinatorDisk": 400},
        "hosts": {"coordinator": {"minEffectiveAvailableRamBytes": 300, "minDiskFreeBytes": {"work": 500}}},
    }
    resources.write_text(json.dumps(summary))
    with resources.with_suffix(".samples.jsonl").open("w") as stream:
        for i in range(3):
            host = {"effectiveAvailableRamBytes": 300 + i, "diskFreeBytes": {"work": 502 - i}}
            sample = {
                "utc": f"2026-01-01T0{i}:00:03+00:00",
                "hosts": {"coordinator": host},
                "childTreeRssBytes": 50 * i,
            }
            print(json.dumps(sample), file=stream)
    return report, log, resources


def test_consistent_run_counts_pairs_and_reports_coordinator_minima(evidence: tuple[Path, Path, Path]) -> None:
    result = verify(*evidence)
    assert result["reader_scan_pairs"] == 300 and result["active_reader_scan_pairs"] == 150
    assert result["min_ram_bytes"] == 300 and result["min_disk_bytes"] == 500


@pytest.mark.parametrize(
    "field,value",
    [
        ("elapsed_seconds", 7199.99),
        ("elapsed_seconds", float("nan")),
        ("status", "interrupted"),
        ("classification", "smoke_not_qualification"),
        ("cleanup_complete", False),
        ("rest_staging_attempts", 1),
        ("active_reader_scans", 59),
        ("crashes.lost_ack", 0),
        ("last_epoch.checkpoint_progress.target", 4),
        ("last_epoch.maintenance_receipt.input_files", 2),
        ("last_epoch.maintenance_receipt.commit_id", "append"),
    ],
)
def test_invalid_recovery_even_if_log_agrees(evidence: tuple[Path, Path, Path], field: str, value: object) -> None:
    report, log, _ = evidence
    data = json.loads(report.read_text())
    current: dict[str, Any] = data
    *parents, key = field.split(".")
    for parent in parents:
        current = current[parent]
    current[key] = value
    report.write_text(json.dumps(data))
    log.write_text(log.read_text().rsplit("\n", 2)[0] + "\n" + report.read_text() + "\n")
    with pytest.raises(ValueError):
        verify(*evidence)


@pytest.mark.parametrize(
    "index,before,after",
    [
        (1, "lo,", "lo, eth0,"),
        (1, "before_cursor", "lost_ack"),
        (1, '"epoch": 2,', '"epoch": 1,'),
        (1, '"seconds": 480', '"seconds": 240'),
        (1, '"seconds": 7200', '"seconds": 7199'),
        (1, "fixture", "different"),
        (2, '"status": "passed"', '"status": "failed"'),
        (2, '"childExitCode": 0', '"childExitCode": 1'),
        (2, '"elapsedSeconds": 7203', '"elapsedSeconds": 7199'),
        (2, '"sampleCount": 3', '"sampleCount": 4'),
        (2, '"coordinatorDisk": 400', '"coordinatorDisk": 501'),
        (3, "02:00:03", "01:59:59"),
        (3, "00:00:03", "00:05:03"),
        (3, "01:00:03", "00:00:01"),
        (3, '"work": 500', '"work": 450'),
        (3, '"effectiveAvailableRamBytes": 300', '"effectiveAvailableRamBytes": 280'),
        (3, '"childTreeRssBytes": 100', '"childTreeRssBytes": 90'),
    ],
)
def test_reject_inconsistent_artifacts(evidence: tuple[Path, Path, Path], index: int, before: str, after: str) -> None:
    path = (*evidence, evidence[2].with_suffix(".samples.jsonl"))[index]
    text = path.read_text()
    assert before in text
    path.write_text(text.replace(before, after, 1))
    with pytest.raises(ValueError):
        verify(*evidence)


def _registered_evidence(evidence: tuple[Path, Path, Path]) -> None:
    report, log, _ = evidence
    data = json.loads(report.read_text())
    pins = {
        "registered": 2,
        "after_crash": 2,
        "after_recovery": 2,
        "after_compaction": 2,
        "remaining_after_release": [1, 0],
        "history_before_release": 2,
        "history_after_release": 3,
    }
    data["last_epoch"]["reader_pins"] = pins
    data["registered_reader_epochs"] = 30
    report.write_text(json.dumps(data))
    lines = log.read_text().splitlines()
    for index in range(1, 31):
        lines[index] = json.dumps({**json.loads(lines[index]), "reader_pins": pins})
    lines[-1] = json.dumps(data)
    log.write_text("\n".join(lines) + "\n")


def test_registered_qualification_requires_explicit_per_epoch_evidence(evidence: tuple[Path, Path, Path]) -> None:
    with pytest.raises(ValueError, match="Missing registered reader"):
        verify(*evidence, require_registered_readers=True)
    _registered_evidence(evidence)
    assert verify(*evidence, require_registered_readers=True)["registered_reader_epochs"] == 30


@pytest.mark.parametrize(
    "key,value",
    [
        ("registered", 1),
        ("after_crash", 0),
        ("after_recovery", 2.0),
        ("after_compaction", None),
        ("remaining_after_release", [True, False]),
        ("remaining_after_release", [0, 0]),
        ("history_before_release", 3),
        ("history_after_release", 2),
    ],
)
def test_bad_intermediate_pin_evidence_fails_even_if_final_report_matches(
    evidence: tuple[Path, Path, Path], key: str, value: object
) -> None:
    _registered_evidence(evidence)
    _, log, _ = evidence
    lines = log.read_text().splitlines()
    record = json.loads(lines[7])
    record["reader_pins"][key] = value
    lines[7] = json.dumps(record)
    log.write_text("\n".join(lines) + "\n")
    with pytest.raises(ValueError, match="Reader pin lifecycle"):
        verify(*evidence)


@pytest.mark.parametrize("field", ["coverage", "undeclared", "final", "missing"])
def test_incomplete_registration_evidence_fails(evidence: tuple[Path, Path, Path], field: str) -> None:
    _registered_evidence(evidence)
    report, log, _ = evidence
    data = json.loads(report.read_text())
    lines = log.read_text().splitlines()
    if field == "coverage":
        data["registered_reader_epochs"] -= 1
    elif field == "undeclared":
        del data["registered_reader_epochs"]
    elif field == "final":
        del data["last_epoch"]["reader_pins"]
    else:
        record = json.loads(lines[1])
        del record["reader_pins"]
        lines[1] = json.dumps(record)
    report.write_text(json.dumps(data))
    lines[-1] = json.dumps(data)
    log.write_text("\n".join(lines) + "\n")
    with pytest.raises(ValueError, match="[Rr]eader"):
        verify(*evidence)


def _interrupted_evidence(evidence: tuple[Path, Path, Path]) -> None:
    _registered_evidence(evidence)
    report, log, _ = evidence
    data = json.loads(report.read_text())
    data["reader_coordinator_interruptions"] = data["epochs"]
    data["last_epoch"]["reader_coordinator_exit"] = -signal.SIGKILL
    lines = log.read_text().splitlines()
    for index in range(1, data["epochs"] + 1):
        lines[index] = json.dumps({**json.loads(lines[index]), "reader_coordinator_exit": -signal.SIGKILL})
    lines[-1] = json.dumps(data)
    report.write_text(lines[-1])
    log.write_text("\n".join(lines) + "\n")


def test_coordinator_loss_requires_separate_evidence(evidence: tuple[Path, Path, Path]) -> None:
    _registered_evidence(evidence)
    with pytest.raises(ValueError, match="Missing reader coordinator"):
        verify(*evidence, require_coordinator_loss=True)
    _interrupted_evidence(evidence)
    assert verify(*evidence, require_coordinator_loss=True)["reader_coordinator_interruptions"] == 30


@pytest.mark.parametrize("fault", ["count", "undeclared", "no_pins", "final", "early", "wrong_exit"])
def test_incomplete_coordinator_loss_cannot_qualify(evidence: tuple[Path, Path, Path], fault: str) -> None:
    _interrupted_evidence(evidence)
    report, log, _ = evidence
    data = json.loads(report.read_text())
    lines = log.read_text().splitlines()
    if fault == "count":
        data["reader_coordinator_interruptions"] -= 1
    elif fault == "undeclared":
        del data["reader_coordinator_interruptions"]
    elif fault == "no_pins":
        del data["registered_reader_epochs"]
    elif fault == "final":
        data["last_epoch"]["reader_coordinator_exit"] = -9.0
    else:
        record = json.loads(lines[5])
        if fault == "early":
            del record["reader_coordinator_exit"]
        else:
            record["reader_coordinator_exit"] = -signal.SIGTERM
        lines[5] = json.dumps(record)
    lines[-1] = json.dumps(data)
    report.write_text(lines[-1])
    log.write_text("\n".join(lines) + "\n")
    with pytest.raises(ValueError, match="reader coordinator"):
        verify(*evidence)


def _bound_evidence(evidence: tuple[Path, Path, Path]) -> None:
    report, log, resources = evidence
    data = json.loads(report.read_text())
    data.update(process_group=123, started_utc="2026-01-01T00:00:03+00:00", finished_utc="2026-01-01T02:00:03+00:00")
    lines = log.read_text().splitlines()
    progress = [{"scans": 6, "active_scans": 3}, {"scans": 4, "active_scans": 2}]
    for i in range(30):
        lines[i + 1] = json.dumps({**json.loads(lines[i + 1]), "reader_progress": progress, "writer_exit": 71 + i % 3})
    data["last_epoch"].update(reader_progress=progress, writer_exit=73, reader_scans=10, active_reader_scans=5)
    lines[-1] = json.dumps(data)
    report.write_text(lines[-1])
    log.write_text("\n".join(lines) + "\n")
    summary = json.loads(resources.read_text())
    summary["childProcessGroup"] = 123
    resources.write_text(json.dumps(summary))


def test_bound_run_requires_independent_reader_records_and_supervision(evidence: tuple[Path, Path, Path]) -> None:
    _interrupted_evidence(evidence)
    assert verify(*evidence)["run_binding_verified"] is False
    with pytest.raises(ValueError, match="Missing run binding"):
        verify(*evidence, require_run_binding=True)
    _bound_evidence(evidence)
    result = verify(*evidence, require_run_binding=True, require_coordinator_loss=True)
    assert result["run_binding_verified"] is True and result["reader_scan_pairs"] == 300


@pytest.mark.parametrize(
    "fault",
    [
        "wrong_group",
        "missing_group",
        "early",
        "late",
        "short",
        "naive",
        "partial",
        "stripped",
        "writer",
        "reader",
        "aggregate",
        "stalled",
        "swapped",
        "last",
        "coerced",
        "duplicate",
    ],
)
def test_corrupt_or_mixed_run_evidence_is_rejected(evidence: tuple[Path, Path, Path], fault: str) -> None:
    _bound_evidence(evidence)
    report, log, resources = evidence
    lines = log.read_text().splitlines()
    first = json.loads(lines[1])
    data = json.loads(lines[-1])
    summary = json.loads(resources.read_text())
    if fault == "wrong_group":
        summary["childProcessGroup"] += 1
    elif fault == "missing_group":
        del summary["childProcessGroup"]
    elif fault == "early":
        data["started_utc"] = "2026-01-01T00:00:02+00:00"
    elif fault == "late":
        data["finished_utc"] = "2026-01-01T02:00:04+00:00"
    elif fault == "short":
        data["finished_utc"] = "2026-01-01T01:59:59+00:00"
    elif fault == "naive":
        data["started_utc"] = "2026-01-01T00:00:03"
    elif fault == "partial":
        del data["finished_utc"]
    elif fault == "stripped":
        for key in ("started_utc", "finished_utc", "process_group"):
            del data[key]
    elif fault == "writer":
        first["writer_exit"] = 72
    elif fault == "reader":
        first["reader_progress"].pop()
    elif fault == "aggregate":
        data["reader_scans"] += 1
    elif fault == "stalled":
        first["reader_progress"] = [{"scans": 6, "active_scans": 5}, {"scans": 4, "active_scans": 0}]
    elif fault == "swapped":
        data["last_epoch"]["reader_progress"].reverse()
    elif fault == "last":
        data["last_epoch"]["active_reader_scans"] += 1
    elif fault == "coerced":
        first["reader_progress"][1]["active_scans"] = 2.0
    lines[1] = json.dumps(first)
    if fault == "duplicate":
        lines[1] = '{"writer_exit":72,' + lines[1][1:]
    lines[-1] = json.dumps(data)
    report.write_text(lines[-1])
    log.write_text("\n".join(lines) + "\n")
    resources.write_text(json.dumps(summary))
    with pytest.raises(ValueError):
        verify(*evidence)
