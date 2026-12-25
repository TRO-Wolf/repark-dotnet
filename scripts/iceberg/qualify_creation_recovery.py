"""Interrupt an Iceberg CREATE while another client publishes the same local name.

Run with the installed wheel on Linux through scripts/iceberg/offline.sh.
All files, operations and processes belong to this disposable fixture.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch
from uuid import uuid4

from _writer_interruption import kill_writer
from repark_dotnet import Session, _transport
from repark_dotnet.iceberg import CommitUnknown, NativeCatalog, WriteReceipt

_NAME = "lab.events"
_ROWS = 400_000


def _require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def run() -> dict[str, int | str]:
    if sys.platform != "linux" or not Path("/proc/self/fd").is_dir():
        raise RuntimeError("Writer interruption requires Linux procfs")
    with TemporaryDirectory(prefix="repark-create-recovery-") as directory:
        root = Path(directory).resolve()
        catalog_root, scratch = root / "catalog", root / "scratch"
        scratch.mkdir()
        warehouse = catalog_root / "warehouse"
        writer = NativeCatalog.local(catalog_root, write_namespaces=["lab"])
        writer.create_namespace("lab")
        observer = NativeCatalog.local(catalog_root)
        first, second = uuid4(), uuid4()
        call = _transport.text_result
        observed = 0
        private: dict[Path, bytes] = {}

        def check_creation(exists: bool) -> None:
            evidence = observer.creation_inventory(_NAME)
            _require(evidence == {"table_exists": exists, "staging_attempts": 1}, "Inconsistent creation inventory")
            _require(observer.table_exists(_NAME) == exists, "Unexpected catalog pointer")
            output = observer.creation_staging_inventory(_NAME, first)
            _require(
                output["table_exists"] == exists
                and output["registered_attempts"] == output["attempts_with_files"] == 1
                and output["observed_files"] == len(private)
                and output["observed_bytes"] == sum(path.stat().st_size for path in private),
                "Private creation output disagrees with the frozen writer",
            )
            winner = observer.creation_staging_inventory(_NAME, second)
            _require(winner["table_exists"] == exists and not winner["registered_attempts"], "Mixed creator evidence")

        def competing_create() -> WriteReceipt:
            client = NativeCatalog.local(catalog_root, write_namespaces=["lab"])
            with Session() as session:
                session.register_catalog("local", client)
                return session.createDataFrame({"id": [-2, -2, -1]}).write.iceberg(
                    "local." + _NAME, mode="create", expected_snapshot_id=None, commit_id=second
                )

        def check_live() -> None:
            for path in warehouse.rglob("*.parquet"):
                private[path] = sha256(path.read_bytes()).digest()
            _require(private, "Missing first creator's staged Parquet file")
            check_creation(False)
            receipt = competing_create()
            _require(receipt.status == "committed" and receipt.rows == 3, "Competing creation failed")
            check_creation(True)

        def interrupt(request: Mapping[str, Any], **kwargs: Any) -> str:
            nonlocal observed
            if request["action"] != "icebergWrite" or request["operationId"] != str(first):
                return call(request, **kwargs)
            _require(not observed and request["mode"] == "create", "Unexpected submission")
            observed = kill_writer(request, "parquet", scratch, warehouse, check_live)
            raise _transport.QueryError("host_failed", "Interrupted first creator")

        with Session() as session:
            session.register_catalog("local", writer)
            frame = session.createDataFrame({"id": list(range(_ROWS))})
            with patch.object(_transport, "text_result", interrupt):
                try:
                    frame.write.iceberg("local." + _NAME, mode="create", expected_snapshot_id=None, commit_id=first)
                except CommitUnknown:
                    pass
                else:
                    raise AssertionError("Interrupted creation unexpectedly succeeded")
        _require(observed > 0, "First writer never reached staging")
        check_creation(True)
        reopened = NativeCatalog.local(catalog_root, write_namespaces=["lab"])
        try:
            reopened.reconcile(_NAME, first)
        except CommitUnknown:
            pass
        else:
            raise AssertionError("Interrupted operation unexpectedly has a receipt")
        replay = competing_create()
        _require(replay.status == "replayed" and replay == reopened.reconcile(_NAME, second), "Winner did not replay")
        check_creation(True)
        inventory = reopened.metadata_inventory(_NAME)
        _require(inventory["snapshot_count"] == 1 and not any(inventory["activity"].values()), "Wrong winner inventory")
        with Session() as session:
            session.register_catalog("local", observer)
            rows = session.table("local." + _NAME).toArrow()["id"].to_pylist()
            _require(sorted(rows) == [-2, -2, -1], "Winner exposed unexpected rows")
        for path, digest in private.items():
            _require(sha256(path.read_bytes()).digest() == digest, "First creator's output changed")
        return {
            "version": version("repark-dotnet"),
            "observed_bytes": observed,
            "pending_files": len(private),
            "winner_rows": len(rows),
            "winner_snapshots": inventory["snapshot_count"],
        }


if __name__ == "__main__":
    print(json.dumps(run()))
