"""Checks for pilot admission, child failure propagation, and retained headroom measurements."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

SCRIPT = Path(__file__).with_name("watch_resources.py")


def invoke(tmp_path: Path, *args: str, task: str) -> tuple[int, dict[str, Any]]:
    report = tmp_path / "report.json"
    result = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--interval",
            "0.05",
            "--report",
            str(report),
            "--min-free-ram-bytes",
            "0",
            "--min-free-disk-bytes",
            "0",
            *args,
            "--",
            sys.executable,
            "-c",
            task,
        ],
        capture_output=True,
    )
    return result.returncode, json.loads(report.read_text())


def test_samples_process_and_host(tmp_path: Path) -> None:
    code, report = invoke(tmp_path, task="import time; b=bytearray(4<<20); time.sleep(.4)")
    assert code == 0 and report["childExitCode"] == 0 and report["status"] == "passed"
    assert report["sampleCount"] >= 2 and report["peakSampledChildTreeRssBytes"] >= 4 << 20
    assert report["hosts"]["coordinator"]["minEffectiveAvailableRamBytes"] > 0
    assert report["hosts"]["coordinator"]["minDiskFreeBytes"][str(tmp_path)] > 0
    samples = (tmp_path / report["timeline"]).read_text().splitlines()
    assert len(samples) == report["sampleCount"]


@pytest.mark.parametrize("reserve", ["--min-free-ram-bytes", "--min-free-disk-bytes"])
def test_resource_floor_fails_before_starting_work(tmp_path: Path, reserve: str) -> None:
    code, report = invoke(tmp_path, reserve, str(1 << 60), task="raise AssertionError('Task started')")
    assert code and report["childExitCode"] is None and report["status"] == "failed"
    assert "below" in report["error"]


def test_nonzero_exit_and_attempt_evidence_survive_retry_collision(tmp_path: Path) -> None:
    code, report = invoke(tmp_path, task="raise SystemExit(3)")
    assert code and report["childExitCode"] == 3 and report["status"] == "failed"
    retry, retained = invoke(tmp_path, task="raise SystemExit(0)")
    assert retry and retained == report


def test_mid_run_floor_terminates_only_the_supervised_task(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import argparse
    import os

    import watch_resources

    marker = tmp_path / "child.pid"
    samples = iter([10000, 100])

    def simulated_memory() -> tuple[int, int]:
        if not marker.exists():
            return 10000, 10000
        amount = next(samples, 100)
        return amount, amount

    monkeypatch.setattr(watch_resources, "memory_headroom", simulated_memory)
    args = argparse.Namespace(
        report=tmp_path / "report.json",
        disk_path=[tmp_path],
        worker_state=None,
        min_free_ram_bytes=1000,
        min_free_disk_bytes=0,
        worker_min_free_ram_bytes=0,
        worker_min_free_disk_bytes=0,
        interval=0.05,
        command=[
            sys.executable,
            "-c",
            "import os,pathlib,sys,time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(15)",
            str(marker),
        ],
    )
    assert watch_resources.observe(args) == 1
    evidence = json.loads(args.report.read_text())
    assert evidence["childProcessGroup"] == int(marker.read_text())
    assert evidence["childExitCode"] < 0 and evidence["hosts"]["coordinator"]["minEffectiveAvailableRamBytes"] == 100
    with pytest.raises(ProcessLookupError):
        os.kill(int(marker.read_text()), 0)
