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
    assert drill.replay(tmp_path, operation) == version("repark-dotnet")


def test_cross_version_still_rejects_equal_versions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    replies = iter(['{"writer":"0.88.0"}', "0.88.0\n"])
    monkeypatch.setattr(drill.subprocess, "check_output", lambda *_args, **_kwargs: next(replies))
    with pytest.raises(ValueError, match="distinct installed versions"):
        drill.qualify(tmp_path / "peer")


@pytest.mark.parametrize("digest", ["a" * 64, "not-a-digest"])
def test_cross_build_rejects_equal_or_invalid_hosts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, digest: str
) -> None:
    monkeypatch.setattr(drill.subprocess, "check_output", lambda *_args, **_kwargs: digest)
    with pytest.raises(ValueError, match="distinct native hosts|Invalid installed host digest"):
        drill.qualify(tmp_path / "peer", compare_hosts=True)


def test_cross_build_labels_the_host_in_each_direction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    first, second = "a" * 64, "b" * 64
    replies = iter([first, second] + ['{"writer":"0.88.0"}', "0.88.0\n"] * 4)
    monkeypatch.setattr(drill.subprocess, "check_output", lambda *_args, **_kwargs: next(replies))
    reports = drill.qualify(tmp_path / "peer", compare_hosts=True)
    assert [(r["writer_host_sha256"], r["reader_host_sha256"], r["partitioned"]) for r in reports] == [
        (first, second, False),
        (second, first, False),
        (first, second, True),
        (second, first, True),
    ]


def test_host_check_rejects_an_external_executable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REPARK_CLI", "external")
    with pytest.raises(ValueError, match="override"):
        drill._host_digest()
