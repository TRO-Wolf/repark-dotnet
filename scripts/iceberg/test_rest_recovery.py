"""Check the event observer that bounds staging in the installed REST qualification."""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.request import urlopen

from recovery_observers import StagingObserver
from rest_roundtrip import _PATH, initial_table, server


def test_staging_observer_counts_removed_workspaces_without_polling(tmp_path: Path) -> None:
    with StagingObserver(tmp_path / "native-tmp") as observer:
        for _ in range(3):
            with TemporaryDirectory(prefix="iceberg-publication-", dir=observer.root):
                pass
        (observer.root / "unrelated").mkdir()
        (observer.root / "iceberg-publication-file").write_bytes(b"")
        assert observer.attempts == 3
        assert observer.attempts == 3
        with TemporaryDirectory(prefix="iceberg-publication-", dir=observer.root):
            assert observer.attempts == 4
        assert observer.attempts == 4


def test_interleaving_pins_the_schema_load_and_advances_the_next_proof_load() -> None:
    class Objects:
        def __init__(self) -> None:
            self.metadata: dict[str, bytes] = {}

        def put_object(self, *, Bucket: str, Key: str, Body: bytes, IfNoneMatch: str) -> object:
            assert IfNoneMatch == "*" and Key not in self.metadata
            self.metadata[Key] = Body
            return {}

    objects = Objects()
    with server(objects, initial_table()) as (uri, state, head):
        original = head["metadata-location"]
        state.load_race = lambda metadata: metadata["properties"].update({"fixture.revision": "interleaved"})
        state.load_race_after = 1  # Skip WriterV2's UUID preflight.

        def load() -> dict[str, Any]:
            with urlopen(uri.rstrip("/") + _PATH, timeout=5) as response:
                return json.load(response)

        assert load()["metadata-location"] == original
        assert state.load_race is not None and len(objects.metadata) == 1
        schema_load = load()
        assert schema_load["metadata-location"] == original
        assert schema_load["metadata"]["properties"] == {}
        assert state.load_race is None and len(objects.metadata) == 2
        proof_load = load()
        assert proof_load["metadata-location"] != original
        assert proof_load["metadata"]["properties"] == {"fixture.revision": "interleaved"}
        assert state.loads == 3
        assert state.posts == 0
