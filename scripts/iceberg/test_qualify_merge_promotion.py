"""Check process isolation and the fixture-only publication obstruction."""

from __future__ import annotations

import json
import os
import signal
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest
import qualify_merge_promotion as drill
import repark_dotnet
from repark_dotnet import _transport


@pytest.mark.skipif(sys.platform != "linux", reason="Linux pidfds and procfs")
def test_pidfd_refuses_wrong_parent_and_only_kills_captured_child() -> None:
    command = [sys.executable, "-c", "import sys; sys.stdin.buffer.read()"]
    with subprocess.Popen(command, stdin=subprocess.PIPE, start_new_session=True) as owned:
        with subprocess.Popen(command, stdin=subprocess.PIPE, start_new_session=True) as neighbor:
            try:
                with pytest.raises(RuntimeError, match="same-user child"):
                    drill._OwnedProcess.capture(owned.pid, parent=neighbor.pid, session=owned.pid)
                assert owned.poll() is None and neighbor.poll() is None
                captured = drill._OwnedProcess.capture(owned.pid, parent=os.getpid(), session=owned.pid)
                try:
                    captured.kill()
                    assert owned.wait(timeout=10) == -signal.SIGKILL
                    assert captured.stopped() and neighbor.poll() is None
                finally:
                    captured.close()
            finally:
                for process in (owned, neighbor):
                    if process.poll() is None:
                        process.kill()
                    process.wait(timeout=10)


def test_registration_obstruction_allows_reads_but_blocks_publication(tmp_path: Path) -> None:
    path = tmp_path / "catalog.db"
    with closing(sqlite3.connect(path, isolation_level=None)) as owner:
        owner.execute("CREATE TABLE repark_iceberg_merge_staging(catalog_name,operation_id,attempt_id)")
        owner.execute("CREATE TABLE iceberg_tables(metadata_location)")
        owner.execute("INSERT INTO iceberg_tables VALUES ('original')")
        with closing(sqlite3.connect(path, timeout=0, isolation_level=None)) as gate:
            assert drill._registered(gate, "original-operation") is None
            owner.execute("INSERT INTO repark_iceberg_merge_staging VALUES ('repark','original-operation','attempt')")
            assert drill._registered(gate, "original-operation") == "attempt"
            assert owner.execute("SELECT metadata_location FROM iceberg_tables").fetchone() == ("original",)
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                owner.execute("BEGIN IMMEDIATE")
            gate.rollback()
            owner.execute("BEGIN IMMEDIATE")
            owner.rollback()


def test_registration_poll_retries_a_catalog_writer(tmp_path: Path) -> None:
    path = tmp_path / "catalog.db"
    with closing(sqlite3.connect(path, isolation_level=None)) as owner:
        owner.execute("CREATE TABLE repark_iceberg_merge_staging(catalog_name,operation_id,attempt_id)")
        owner.execute("INSERT INTO repark_iceberg_merge_staging VALUES ('repark','operation','attempt')")
        with closing(sqlite3.connect(path, timeout=0, isolation_level=None)) as gate:
            owner.execute("BEGIN EXCLUSIVE")
            assert drill._registered(gate, "operation") is None
            owner.rollback()
            assert drill._registered(gate, "operation") == "attempt"
            gate.rollback()


def test_driver_helper_rejects_existing_catalog_path(tmp_path: Path) -> None:
    # Rejection occurs before reading intent or opening any catalog.
    with pytest.raises(RuntimeError, match="temporary fixture"):
        drill._driver_fixture(tmp_path, "forged-token")


def test_driver_helper_rejects_linked_fixture(tmp_path: Path) -> None:
    link = tmp_path / "repark-merge-promotion-linked"
    link.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(RuntimeError, match="canonical path"):
        drill._driver_fixture(link, "forged-token")


@pytest.mark.skipif(sys.platform != "linux", reason="Linux pidfds and procfs")
@pytest.mark.parametrize("phase", ["fence-first", "writer-first"])
def test_replacement_driver_and_surviving_native_writer(phase: str, tmp_path: Path) -> None:
    # The drill creates only a local SQLite catalog under TMPDIR. Give it a
    # private HOME and an allowlist so ambient catalog settings cannot enter
    # either driver. Local qualification provides a network namespace outside
    # pytest; hosted runners can run the same fixture without that privilege.
    scripts = Path(__file__).resolve().parent
    report = tmp_path / "restart.json"
    scratch = tmp_path / "temp"
    scratch.mkdir()
    environment = {k: os.environ[k] for k in ("PATH", "DOTNET_ROOT", "DOTNET_PROCESSOR_COUNT") if k in os.environ}
    environment.update(
        HOME=str(tmp_path),
        TMPDIR=str(scratch),
        LANG="C.UTF-8",
        PYTHONNOUSERSITE="1",
        PYTHONPATH=str(Path(repark_dotnet.__file__).resolve().parent.parent),
        REPARK_CLI=_transport._host_command()[-1],
        DOTNET_CLI_TELEMETRY_OPTOUT="1",
        AWS_EC2_METADATA_DISABLED="true",
    )
    result = subprocess.run(
        [
            sys.executable,
            str(scripts / "qualify_merge_promotion.py"),
            "--phase",
            phase,
            "--rows",
            "8192",
            "--timeout",
            "90",
            "--output",
            str(report),
        ],
        env=environment,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-6000:]
    assert not list(scratch.iterdir())
    case = json.loads(report.read_bytes())["cases"][0]
    assert case["phase"] == phase
    assert case["driver_died_before_native"] and case["writer_survived_driver"]
    assert case["native_resumed_after_driver_loss"] and case["complete_owned_tree_reaped"]
    assert case["current_and_retained_rows_verified"] and case["snapshots_stable_after_fence"]
    assert case["historical_pins_and_named_refs_verified"] and case["recreated_uuid_conflict_no_side_effects"]
    replacement = case["replacement"]
    assert replacement["pid"] != case["original_intent"]["controller_pid"]
    assert replacement["uuid_conflict_no_side_effects"] and replacement["unregistered_no_side_effects"]
    if phase == "fence-first":
        assert case["native_exit_code"] != 0 and case["original_operation_never_published"]
        assert replacement["first"]["status"] == "fenced"
        assert replacement["repeated"]["status"] == "already-fenced"
        assert replacement["live_inventory"]["attempts"][0]["active_writer"]
    else:
        assert case["native_exit_code"] == 0 and not case["inventory"]["fenced"]
        assert replacement["first"]["status"] == replacement["repeated"]["status"] == "already-committed"
        assert replacement["first"]["receipt"] == replacement["repeated"]["receipt"]
