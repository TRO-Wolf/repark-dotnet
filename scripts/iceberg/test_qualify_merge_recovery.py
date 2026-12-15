"""Check lost-ack reconciliation using a disposable local native table."""

import sys
from pathlib import Path
from unittest.mock import patch

import _writer_interruption as interruption
import pytest
import qualify_merge_recovery as drill
from pytest import MonkeyPatch


def test_lost_merge_ack_reconciles_original_receipt(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(drill, "_ROWS", 257)
    result = drill.run_case("ack")
    assert result.head_advanced and result.receipt_recovered and not result.original_fenced
    assert result.final_rows == 257 and result.replay_verified and result.scratch_empty


def test_writer_temp_files_do_not_escape_the_case(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    # Model a worker which creates a diagnostic file and exits before staging.
    # The controller must clean its temp directory even on this error path.
    scratch = tmp_path / "case" / "spill"
    scratch.mkdir(parents=True)
    caller_temp = tmp_path / "caller"
    caller_temp.mkdir()
    monkeypatch.setenv("TMPDIR", str(caller_temp))
    program = "import tempfile, pathlib; (pathlib.Path(tempfile.gettempdir()) / 'diagnostic').touch(); print('ready')"
    with (
        patch.object(interruption._transport, "_request_bytes", return_value=b""),
        patch.object(interruption, "_observed_bytes", return_value=0),
        patch.object(interruption._transport, "_host_command", return_value=[sys.executable, "-c", program]),
        pytest.raises(AssertionError, match="ready"),
    ):
        interruption.kill_writer({}, "spill", scratch, tmp_path / "stage", lambda: None)
    assert not list(caller_temp.iterdir())
    assert list(scratch.parent.iterdir()) == [scratch]
