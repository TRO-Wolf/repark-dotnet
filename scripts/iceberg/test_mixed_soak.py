"""Focused guards and tiny local smoke checks; these are not endurance qualification."""

from __future__ import annotations

import hashlib
import io
import json
import signal
import subprocess
import sys
import time
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from mixed_readers import ReaderPins
from qualify_mixed_soak import (
    FAULTS,
    EpochTimeout,
    check_rows,
    classify,
    epoch_deadline,
    fault_child,
    main,
    save,
    stop_readers,
)


@pytest.mark.parametrize("seconds", ["0", "-1", "nan", "inf", "86401"])
def test_invalid_duration_does_not_start(tmp_path: Path, seconds: str) -> None:
    with redirect_stderr(io.StringIO()), pytest.raises(SystemExit) as error:
        main(["--duration-seconds", seconds, "--report", str(tmp_path / "report.json")])
    assert error.value.code == 2
    assert not list(tmp_path.iterdir())


def test_duration_requires_explicit_opt_in_and_report_is_not_clobbered(tmp_path: Path) -> None:
    report = tmp_path / "report.json"
    report.write_text("keep", encoding="utf-8")
    for arguments in (["--report", str(report)], ["--report", str(report), "--duration-seconds", "1"]):
        with redirect_stderr(io.StringIO()), pytest.raises(SystemExit) as error:
            main(arguments)
        assert error.value.code == 2
    assert report.read_text(encoding="utf-8") == "keep"


def test_report_replacement_after_reservation_is_not_clobbered(tmp_path: Path) -> None:
    output = tmp_path / "report.json"
    with output.open("x+", encoding="utf-8") as stream:
        save(output, {"status": "running"}, stream)
        output.unlink()
        output.write_text("later preexisting file", encoding="utf-8")
        with pytest.raises(FileExistsError, match="refusing to overwrite"):
            save(output, {"status": "passed"}, stream)
    assert output.read_text(encoding="utf-8") == "later preexisting file"


def test_integrity_checks_multiplicity_and_complete_states() -> None:
    allowed = (Counter([1, 1]), Counter([1, 1, 2, 2]))
    check_rows([2, 1, 2, 1], allowed)
    for bad in ([1], [1, 1, 2], [1, 1, 2, 2, 2], [0, 0]):
        with pytest.raises(RuntimeError, match="torn row effects"):
            check_rows(bad, allowed)


def test_qualification_requires_real_duration_progress_and_all_faults() -> None:
    faults = {fault: 1 for fault, _ in FAULTS}
    assert classify("passed", 7200, 3, faults) == "two_hour_qualification"
    for status, elapsed, epochs, crashes in (
        ("passed", 7199.99, 3, faults),
        ("failed", 7300, 3, faults),
        ("interrupted", 7300, 3, faults),
        ("passed", 7300, 2, faults),
        ("passed", 7300, 3, {}),
    ):
        assert classify(status, elapsed, epochs, crashes) == "smoke_not_qualification"


def test_two_hour_option_selects_duration_without_running_soak(tmp_path: Path) -> None:
    with patch("qualify_mixed_soak.run", return_value=0) as execute:
        assert main(["--qualify-two-hours", "--report", str(tmp_path / "report.json")]) == 0
    assert execute.call_args.args[0].duration_seconds == 7200


def test_whole_epoch_deadline_interrupts_blocked_work() -> None:
    with pytest.raises(EpochTimeout, match="epoch exceeded"), epoch_deadline(0.01):
        time.sleep(1)


def test_unresponsive_reader_is_killed_and_reaped(tmp_path: Path) -> None:
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    with pytest.raises(RuntimeError, match="Reader did not stop"):
        stop_readers(tmp_path, [child], 0.01)
    assert child.poll() is not None


@pytest.mark.parametrize(
    "failure,code,status", [(RuntimeError("injected"), 1, "failed"), (InterruptedError("stop"), 130, "interrupted")]
)
def test_failure_and_interruption_leave_evidence_and_cleanup(
    tmp_path: Path, failure: Exception, code: int, status: str
) -> None:
    output = tmp_path / "evidence.json"
    with patch("qualify_mixed_soak.epoch", side_effect=failure), redirect_stdout(io.StringIO()):
        assert main(["--duration-seconds", "0.01", "--report", str(output), "--work-root", str(tmp_path)]) == code
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["status"] == status
    assert report["cleanup_complete"] is True
    assert report["epochs"] == 0
    assert report["classification"] == "smoke_not_qualification"
    assert list(tmp_path.iterdir()) == [output]


def test_changed_reader_checkpoint_cannot_authorize_replay_or_release(tmp_path: Path) -> None:
    pins = ReaderPins(tmp_path, "sink", 42, "a" * 64, (uuid4(), uuid4()))
    pins.path.write_text(pins._checkpoint(), encoding="utf-8")
    assert tuple(reader.reader_id for reader in pins.identities()) == pins.readers
    changed = json.loads(pins.path.read_text(encoding="utf-8"))
    changed["readers"][1] = str(uuid4())
    pins.path.write_text(json.dumps(changed), encoding="utf-8")
    with pytest.raises(RuntimeError, match="checkpoint changed"):
        pins.identities()


def test_reader_restart_requires_exact_persisted_identities_and_epoch(tmp_path: Path) -> None:
    pins = ReaderPins(tmp_path, "sink", 42, "c" * 64, (uuid4(), uuid4()))
    pins.path.write_text(pins._checkpoint(), encoding="utf-8")
    digest = hashlib.sha256(pins.path.read_bytes()).hexdigest()
    assert ReaderPins.recover(tmp_path, "sink", 42, 2, digest) == pins
    for owner, snapshot, count in (("other", 42, 2), ("sink", 43, 2), ("sink", 42, 1)):
        with pytest.raises(RuntimeError, match="another epoch"):
            ReaderPins.recover(tmp_path, owner, snapshot, count, digest)
    replacement = ReaderPins(tmp_path, "sink", 42, "c" * 64, (uuid4(), uuid4()))
    pins.path.write_text(replacement._checkpoint(), encoding="utf-8")
    with pytest.raises(RuntimeError, match="changed after coordinator loss"):
        ReaderPins.recover(tmp_path, "sink", 42, 2, digest)


@pytest.mark.parametrize("interrupt", [False, True])
def test_tiny_real_mixed_epoch_is_only_smoke(tmp_path: Path, interrupt: bool) -> None:
    output = tmp_path / "smoke.json"
    with redirect_stdout(io.StringIO()):
        assert (
            main(
                [
                    "--duration-seconds",
                    "0.01",
                    "--report",
                    str(output),
                    "--work-root",
                    str(tmp_path),
                    "--interrupt-reader-coordinator" if interrupt else "--register-readers",
                    "--rows-per-write",
                    "2",
                    "--readers",
                    "2",
                ]
            )
            == 0
        )
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["classification"] == "smoke_not_qualification"
    assert report["epochs"] == 1
    assert report["last_epoch"]["rows"] == 12
    assert report["process_group"] > 0 and report["started_utc"] < report["finished_utc"]
    assert report["last_epoch"]["writer_exit"] == 71
    progress = report["last_epoch"]["reader_progress"]
    assert len(progress) == 2 and all(item["scans"] >= item["active_scans"] > 0 for item in progress)
    assert sum(item["scans"] for item in progress) == report["reader_scans"]
    assert sum(item["active_scans"] for item in progress) == report["active_reader_scans"]
    assert report["registered_reader_epochs"] == 1
    if interrupt:
        assert report["reader_coordinator_interruptions"] == 1
        assert report["last_epoch"]["reader_coordinator_exit"] == -signal.SIGKILL
    else:
        assert "reader_coordinator_interruptions" not in report
        assert "reader_coordinator_exit" not in report["last_epoch"]
    assert report["last_epoch"]["reader_pins"] == {
        "registered": 2,
        "after_crash": 2,
        "after_recovery": 2,
        "after_compaction": 2,
        "remaining_after_release": [1, 0],
        "history_before_release": 2,
        "history_after_release": 3,
    }
    assert report["reader_scans"] >= 2
    assert report["active_reader_scans"] >= 2
    assert report["last_epoch"]["maintenance_receipt"]["input_files"] == 3
    assert report["cleanup_complete"] is True
    assert list(tmp_path.iterdir()) == [output]


def test_sigterm_during_real_work_cleans_up_and_returns_interrupted(tmp_path: Path) -> None:
    output = tmp_path / "interrupted.json"
    script = Path(__file__).with_name("qualify_mixed_soak.py")
    child = subprocess.Popen(
        [
            sys.executable,
            str(script),
            "--duration-seconds",
            "60",
            "--report",
            str(output),
            "--work-root",
            str(tmp_path),
            "--rows-per-write",
            "2",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 30
        while not list(tmp_path.glob("iceberg-mixed-*/active")):
            assert child.poll() is None
            assert time.monotonic() < deadline
            time.sleep(0.01)
        child.send_signal(signal.SIGTERM)
        stdout, stderr = child.communicate(timeout=10)
        assert child.returncode == 130, (stdout, stderr)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["status"] == "interrupted"
    assert report["cleanup_complete"] is True
    assert report["classification"] == "smoke_not_qualification"
    assert list(tmp_path.iterdir()) == [output]


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGALRM])
def test_signal_before_popen_returns_cannot_orphan_a_writer(tmp_path: Path, signum: int) -> None:
    output = tmp_path / "interrupted.json"
    popen = subprocess.Popen
    children: list[subprocess.Popen[str]] = []

    def spawn(*_: object, **options: object) -> subprocess.Popen[str]:
        assert options["start_new_session"] is True
        child = popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        children.append(child)
        # The kernel has started a process, but its owner has no handle yet.
        signal.raise_signal(signum)
        return child

    def interrupt_writer(root: Path, *_: object) -> None:
        fault_child(
            root,
            "lost_ack",
            {
                "checkpoint": str(root / "checkpoint"),
                "stream_id": "synthetic",
                "source_uuid": "source",
                "target_uuid": "target",
                "after_snapshot_id": 1,
                "through_snapshot_id": 2,
                "expected_snapshot_id": 1,
                "transform_revision": "test",
            },
            2.0,
        )

    try:
        with (
            patch("qualify_mixed_soak.epoch", side_effect=interrupt_writer),
            patch("qualify_mixed_soak.subprocess.Popen", side_effect=spawn),
            redirect_stdout(io.StringIO()),
        ):
            code = main(["--duration-seconds", "1", "--work-root", str(tmp_path), "--report", str(output)])
        assert len(children) == 1 and children[0].poll() is not None
        assert code == (130 if signum == signal.SIGTERM else 1)
        result = json.loads(output.read_text(encoding="utf-8"))
        assert result["error"]["type"] == ("SoakInterrupted" if signum == signal.SIGTERM else "EpochTimeout")
        assert result["cleanup_complete"] is True
        assert list(tmp_path.iterdir()) == [output]
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
            child.communicate()
