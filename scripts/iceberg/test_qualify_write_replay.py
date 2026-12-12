"""Validate receipt and inventory checks with a small, private installed-wheel replay."""

from __future__ import annotations

from importlib.metadata import version
from pathlib import Path

import pytest
import qualify_write_replay as drill


def test_replay_checks_published_state_and_payload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drill, "ROWS", 4_107)
    operation = drill.publish(tmp_path, partitioned=False)
    wrong = operation.copy()
    wrong["state"] = "0" * 64
    with pytest.raises(RuntimeError, match="starting inventory"):
        drill.replay(tmp_path, wrong)
    assert drill.replay(tmp_path, operation) == version("qengine")
