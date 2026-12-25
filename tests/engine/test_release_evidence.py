"""Rebuild checks compare independent files, including when the sidecars agree."""

from __future__ import annotations

import hashlib
import runpy
from pathlib import Path

import pytest


@pytest.mark.parametrize("suffix", [".whl", ".cdx.json"])
def test_rebuild_evidence_requires_two_identical_distinct_outputs(tmp_path: Path, suffix: str) -> None:
    script = Path(__file__).resolve().parents[2] / "scripts" / "release_evidence.py"
    verified_digest = runpy.run_path(str(script))["verified_digest"]
    first, second = (tmp_path / build / f"repark_dotnet{suffix}" for build in ("first", "second"))
    for output in (first, second):
        output.parent.mkdir()
        output.write_bytes(b"independent build")
    assert verified_digest(first, second) == hashlib.sha256(first.read_bytes()).hexdigest()
    second.write_bytes(b"modified rebuild!")
    with pytest.raises(SystemExit, match="Rebuild mismatch"):
        verified_digest(first, second)
    second.unlink()
    second.hardlink_to(first)
    with pytest.raises(SystemExit, match="independent builds"):
        verified_digest(first, second)
