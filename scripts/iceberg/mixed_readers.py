"""Coordinator-owned reader registrations for disposable mixed recovery epochs."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict
from uuid import UUID, uuid4

from repark_dotnet.iceberg import MetadataInventory, NativeCatalog, ReaderRegistration

_SINK = "lab.sink"


class PinEvidence(TypedDict):
    registered: int
    after_crash: int
    after_recovery: int
    after_compaction: int
    remaining_after_release: list[int]
    history_before_release: int
    history_after_release: int


def _check(state: MetadataInventory, owner: str, readers: int, snapshots: int) -> int:
    # Only the original two snapshots, one recovered append and one compaction
    # are possible in this generated fixture. The current head wins over a pin.
    activity = state["activity"]
    pinned = int(readers > 0 and snapshots > 2)
    if (
        state["table_uuid"] != owner
        or state["snapshot_count"] != snapshots
        or state["current"]["manifest_lists"] != 1
        or state["pinned"]["manifest_lists"] != pinned
        or state["history_only"]["manifest_lists"] != snapshots - 1 - pinned
        or activity["registered_readers"] != readers
        or activity["registered_snapshots"] != int(readers > 0)
        or activity["registered_revisions"] != int(readers > 0)
        or any(value for key, value in activity.items() if not key.startswith("registered_"))
    ):
        raise RuntimeError("Unexpected reader ownership, manifest retention or pending writer activity")
    return activity["registered_readers"]


@dataclass(frozen=True)
class ReaderPins:
    root: Path
    owner: str
    snapshot: int
    digest: str
    readers: tuple[UUID, ...]

    @property
    def count(self) -> int:
        return len(self.readers)

    def _checkpoint(self) -> str:
        return json.dumps(
            {
                "readers": [str(reader) for reader in self.readers],
                "owner": self.owner,
                "snapshot": self.snapshot,
                "digest": self.digest,
            }
        )

    @classmethod
    def register(cls, root: Path, owner: str, snapshot: int, readers: int) -> ReaderPins:
        catalog = NativeCatalog.local(root, write_namespaces=["lab"])
        initial = catalog.metadata_inventory(_SINK)
        _check(initial, owner, 0, 2)
        if initial["snapshot_id"] != snapshot:
            raise RuntimeError("Reader registration did not start at the expected head")
        pins = cls(root, owner, snapshot, initial["metadata_sha256"], tuple(uuid4() for _ in range(readers)))
        with pins.path.open("x", encoding="utf-8") as stream:
            stream.write(pins._checkpoint())
            stream.flush()
            os.fsync(stream.fileno())
        for reader in pins.identities():
            catalog.register_reader(_SINK, reader)
        _check(catalog.metadata_inventory(_SINK, expected_metadata_sha256=pins.digest), owner, readers, 2)
        return pins

    @property
    def path(self) -> Path:
        return self.root / "reader-registrations.json"

    @classmethod
    def recover(cls, root: Path, owner: str, snapshot: int, readers: int, checksum: str) -> ReaderPins:
        saved = (root / "reader-registrations.json").read_bytes()
        if hashlib.sha256(saved).hexdigest() != checksum:
            raise RuntimeError("Reader registration checkpoint changed after coordinator loss")
        state = json.loads(saved)
        pins = cls(root, owner, snapshot, state["digest"], tuple(UUID(value) for value in state["readers"]))
        if pins.count != readers or saved != pins._checkpoint().encode():
            raise RuntimeError("Reader registration checkpoint belongs to another epoch")
        pins.identities()
        return pins

    def identities(self) -> list[ReaderRegistration]:
        saved = self.path.read_text(encoding="utf-8")
        if saved != self._checkpoint() or len(set(self.readers)) != self.count:
            raise RuntimeError("Reader registration checkpoint changed")
        return [ReaderRegistration(reader, self.snapshot, self.digest) for reader in self.readers]

    def reopen_after_crash(self) -> MetadataInventory:
        catalog = NativeCatalog.local(self.root, write_namespaces=["lab"])
        committed = catalog.metadata_inventory(_SINK)
        # Prove the pins survived before idempotent registration can hide a loss.
        _check(committed, self.owner, self.count, 3)
        if committed["snapshot_id"] in (None, self.snapshot) or committed["metadata_sha256"] == self.digest:
            raise RuntimeError("Writer crash did not leave a committed append")
        for reader in self.identities():
            catalog.register_reader(_SINK, reader)
        return committed

    def after_recovery(self, committed: MetadataInventory, snapshot: int | None) -> int:
        current = NativeCatalog.local(self.root).metadata_inventory(
            _SINK, expected_metadata_sha256=committed["metadata_sha256"]
        )
        if current["snapshot_id"] != snapshot:
            raise RuntimeError("Recovery and reader inventory disagree on the committed head")
        return _check(current, self.owner, self.count, 3)

    def after_compaction(self, snapshot: int | None) -> MetadataInventory:
        state = NativeCatalog.local(self.root).metadata_inventory(_SINK)
        _check(state, self.owner, self.count, 4)
        if state["snapshot_id"] != snapshot:
            raise RuntimeError("Compaction and reader inventory disagree on the new head")
        return state

    def release(self, appended: MetadataInventory, recovered: int, compacted: MetadataInventory) -> PinEvidence:
        """Called only after every reader finished successfully and was reaped."""
        catalog = NativeCatalog.local(self.root, write_namespaces=["lab"])
        reopened = NativeCatalog.local(self.root, write_namespaces=["lab"])
        remaining = []
        final = compacted
        for i, reader in enumerate(self.identities(), 1):
            catalog.release_reader(_SINK, reader)
            reopened.release_reader(_SINK, reader)
            final = reopened.metadata_inventory(_SINK, expected_metadata_sha256=compacted["metadata_sha256"])
            remaining.append(_check(final, self.owner, self.count - i, 4))
        return {
            "registered": self.count,
            "after_crash": appended["activity"]["registered_readers"],
            "after_recovery": recovered,
            "after_compaction": compacted["activity"]["registered_readers"],
            "remaining_after_release": remaining,
            "history_before_release": compacted["history_only"]["manifest_lists"],
            "history_after_release": final["history_only"]["manifest_lists"],
        }


def start_coordinator(root: Path, owner: str, snapshot: int, readers: int) -> subprocess.Popen[str]:
    """Only this child knows the registration IDs until it is killed."""
    return subprocess.Popen(
        [sys.executable, __file__, str(root), owner, str(snapshot), str(readers)],
        stdin=subprocess.PIPE,
        text=True,
        start_new_session=True,
        env={**os.environ, "TMPDIR": str(root / "staging")},
    )


def wait_for_registration(root: Path, child: subprocess.Popen[str], timeout: float) -> str:
    ready = root / "registrations.ready"
    deadline = time.monotonic() + timeout
    while not ready.exists():
        if child.poll() is not None:
            raise RuntimeError("Reader coordinator exited before registering all readers")
        if time.monotonic() >= deadline:
            raise TimeoutError("Reader coordinator did not confirm registrations")
        time.sleep(0.01)
    return ready.read_text(encoding="ascii")


if __name__ == "__main__":
    work = Path(sys.argv[1])
    registrations = ReaderPins.register(work, sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
    receipt = work / "registrations.tmp"
    receipt.write_text(hashlib.sha256(registrations._checkpoint().encode()).hexdigest(), encoding="ascii")
    receipt.rename(work / "registrations.ready")
    # The supervisor kills the group while the independent readers are active.
    # EOF also ends this child if the supervisor itself disappears.
    sys.stdin.read(1)
