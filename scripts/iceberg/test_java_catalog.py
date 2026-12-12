"""Cheap failure checks. The independent Java reader runs explicitly outside push CI."""

from __future__ import annotations

from pathlib import Path

import pytest
from qualify_java_catalog import JAVA, classpath
from qualify_java_sql_merge import _control
from rest_fixture import require_loopback


def test_missing_and_corrupt_jars_cannot_enter_the_classpath(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        classpath(tmp_path)
    artifacts = [Path(line.split()[1]).name for line in (JAVA / "qualification.sha256").read_text().splitlines()]
    assert len(artifacts) == len(set(artifacts)) > 0
    (tmp_path / artifacts[0]).write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="Unexpected digest"):
        classpath(tmp_path)


@pytest.mark.parametrize("uri", ["https://example.com", "http://127.0.0.1:123@other", "http://127.0.0.1:123/path"])
def test_grants_accept_only_literal_loopback_origins(uri: str) -> None:
    with pytest.raises(RuntimeError, match="loopback"):
        require_loopback(uri)


@pytest.mark.parametrize("uri", ["https://example.com/", "http://127.0.0.1:123@other/", "http://localhost:123/"])
def test_java_fault_controls_cannot_contact_non_loopback_catalogs(uri: str) -> None:
    with pytest.raises(RuntimeError, match="loopback"):
        _control(uri, "race-schema", post=True)
