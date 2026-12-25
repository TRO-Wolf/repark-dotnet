"""Keep the preregistration restart proof bounded and runnable on hosted Linux."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import qualify_merge_reservation as drill
import repark_dotnet
from repark_dotnet import _transport


def test_stage_rejects_existing_catalog_path(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="temporary fixture"):
        drill._fixture(tmp_path, "forged-token")


def test_stage_rejects_linked_fixture(tmp_path: Path) -> None:
    link = tmp_path / "repark-merge-reservation-linked"
    link.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(RuntimeError, match="canonical"):
        drill._fixture(link, "forged-token")


@pytest.mark.skipif(sys.platform != "linux", reason="Linux procfs and owned-process pidfds")
@pytest.mark.parametrize("phase", ["fence-first", "writer-first"])
@pytest.mark.parametrize("effect", ["mutation", "noop"])
def test_reservation_survives_scheduler_loss(phase: str, effect: str, tmp_path: Path) -> None:
    # The only data source is a 24-row range, and every catalog is under this
    # private TMPDIR. The release controller provides offline.sh externally;
    # hosted pytest must not depend on permission to create another namespace.
    report = tmp_path / "reservation.json"
    environment = {
        key: os.environ[key] for key in ("PATH", "DOTNET_ROOT", "DOTNET_PROCESSOR_COUNT") if key in os.environ
    }
    environment.update(
        HOME=str(tmp_path),
        TMPDIR=str(tmp_path),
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
            str(Path(drill.__file__).resolve()),
            "--phase",
            phase,
            "--effect",
            effect,
            "--timeout",
            "45",
            "--output",
            str(report),
        ],
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-8000:]
    case = json.loads(report.read_bytes())["cases"][0]
    assert case["phase"] == phase and case["effect"] == effect
    assert case["scheduler_killed_before_native_registration"] and case["reservation_survived_process_loss"]
    assert case["current_and_retained_rows_verified"] and case["missing_and_recreated_identity_rejected"]
    assert case["complete_owned_tree_reaped"]
    assert len(set(case["fresh_stage_pids"])) == 3
    assert case["controller"]["pid"] not in case["fresh_stage_pids"]
    assert case["original"]["first"]["status"] == "reserved"
    assert case["original"]["repeated"]["status"] == "already-reserved"
    replacement = case["replacement"]
    assert replacement["warehouse_unchanged"] and replacement["head_and_history_unchanged"]
    if phase == "fence-first":
        assert not case["head_advanced"] and case["final_rows"] == list(range(16))
        assert case["writer"]["status"] == "fence-rejected"
        assert case["writer"]["fence_rejection_proof"] in (
            "explicit-native-fence-rejection",
            "native-commit-unknown-with-exact-durable-fence",
        )
        assert replacement["reserve"]["status"] == "already-reserved"
        assert replacement["first"]["status"] == "fenced"
        assert replacement["repeated"]["status"] == replacement["reserved_again"]["status"] == "already-fenced"
    else:
        assert case["writer"]["status"] == "published"
        receipts = [replacement[key]["receipt"] for key in ("reserve", "first", "repeated", "reserved_again")]
        assert all(receipt == case["writer"]["receipt"] for receipt in receipts)
        assert all(
            replacement[key]["status"] == "already-committed"
            for key in ("reserve", "first", "repeated", "reserved_again")
        )
        assert case["head_advanced"] == (effect == "mutation")
        assert receipts[0]["status"] == ("unchanged" if effect == "noop" else "replayed")
