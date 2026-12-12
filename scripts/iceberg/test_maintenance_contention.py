"""Small real races; larger repeated trials are explicit CLI qualification work."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from qualify_maintenance_contention import fixture, main, rows_digest, run_child


def test_two_real_independent_session_races(tmp_path: Path) -> None:
    output = tmp_path / "evidence.json"
    assert main(["--rows", "8", "--output", str(output)]) == 0
    report = json.loads(output.read_text())
    assert report["status"] == "passed"
    assert report["metrics"]["passed_trials"] == 2
    assert {trial["mode"] for trial in report["trials"]} == {"compact", "schema"}
    for trial in report["trials"]:
        assert sorted(outcome["status"] for outcome in trial["outcomes"]) == ["committed", "conflict"]
        assert trial["winner"] in {"append", "maintenance"}
        assert all(trial["checks"].values())
        assert trial["pinned_rows"] == 8
        assert trial["current_rows"] == (16 if trial["winner"] == "append" else 8)
        assert trial["exit_code"] == 0
        assert trial["submission_overlap_seconds"] > 0


def test_row_validation_rejects_duplicates_or_loss() -> None:
    data = fixture(0, 4)
    assert rows_digest(data, data, "fixture")
    with pytest.raises(RuntimeError, match="missing, duplicate, or changed"):
        rows_digest(fixture(0, 3), data, "missing")


def test_output_is_never_overwritten(tmp_path: Path) -> None:
    output = tmp_path / "keep.json"
    output.write_text("keep")
    with pytest.raises(SystemExit) as error:
        main(["--output", str(output)])
    assert error.value.code == 2
    assert output.read_text() == "keep"


def test_hard_deadline_returns_failure_evidence(tmp_path: Path) -> None:
    report = run_child(tmp_path / "never-started", "compact", 8, 0.001)
    assert report["status"] == "failed"
    error = report["error"]
    assert isinstance(error, dict)
    assert error["type"] == "TimeoutExpired"


@pytest.mark.parametrize("option,value", [("--rounds", "0"), ("--rows", "5"), ("--timeout", "nan")])
def test_invalid_bounds_fail_before_creating_output(tmp_path: Path, option: str, value: str) -> None:
    output = tmp_path / "invalid.json"
    with pytest.raises(SystemExit) as error:
        main([option, value, "--output", str(output)])
    assert error.value.code == 2
    assert not output.exists()
