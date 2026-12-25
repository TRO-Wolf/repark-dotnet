"""Interrupt a native append epoch while a registered reader holds the sink snapshot.

Run on Linux through scripts/iceberg/offline.sh with an installed wheel. The
drill observes only its own disposable catalog and the child it launches.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, NoReturn
from unittest.mock import patch
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from _writer_interruption import kill_writer
from repark_dotnet import Session, _transport
from repark_dotnet.dataframe import DataFrame
from repark_dotnet.iceberg import CommitUnknown, NativeCatalog, ReaderRegistration, pipeline

_SINK = "lab.sink"
_SOURCE = "lab.source"
_ROWS = 400_000


def _require(value: object, message: str) -> None:
    if not value:
        raise RuntimeError(message)


def _no_retry(_: DataFrame) -> NoReturn:
    raise AssertionError("An unresolved write must not reevaluate its source")


def run() -> dict[str, int | str]:
    if sys.platform != "linux" or not Path("/proc/self/fd").is_dir():
        raise RuntimeError("Writer interruption requires Linux procfs")
    with TemporaryDirectory(prefix="repark-epoch-recovery-") as directory:
        root = Path(directory).resolve()
        warehouse, checkpoint, scratch = root / "catalog", root / "checkpoint", root / "scratch"
        scratch.mkdir()
        catalog = NativeCatalog.local(warehouse, write_namespaces=["lab"])
        catalog.create_namespace("lab")
        with Session() as session:
            session.register_catalog("local", catalog)

            def seed(name: str, values: list[int], base: int | None = None) -> int:
                head = (
                    session.createDataFrame({"id": values})
                    .write.iceberg(
                        "local." + name,
                        mode="create" if base is None else "append",
                        expected_snapshot_id=base,
                        commit_id=uuid4(),
                    )
                    .snapshot_id
                )
                if head is None:
                    raise RuntimeError("Seed produced no snapshot")
                return head

            after = seed(_SOURCE, [-1])
            through = seed(_SOURCE, list(range(_ROWS)), after)
            base = seed(_SINK, [-2, -2])
        source = catalog.inspect(_SOURCE)["uuid"]
        original = catalog.metadata_inventory(_SINK)
        stream = uuid4()
        reader = ReaderRegistration(uuid4(), base, original["metadata_sha256"])
        catalog.register_reader(_SINK, reader)
        pinned = catalog.metadata_inventory(_SINK)
        _require(pinned["activity"]["registered_readers"] == 1, "Reader was not registered")
        (part,) = catalog.files(_SINK)
        data = Path(unquote(urlsplit(part["file_path"]).path)).resolve().parents[1]
        _require(data.name == "data" and data.is_relative_to(warehouse), "Expected a private sink")
        files = set(data.rglob("*.parquet"))

        def drain(client: NativeCatalog, *, retry: bool) -> None:
            with Session() as session:
                session.register_catalog("local", client)
                try:
                    pipeline.drain_appends(
                        session,
                        "local." + _SOURCE,
                        "local." + _SINK,
                        stream_id=stream,
                        checkpoint=checkpoint,
                        source_uuid=source,
                        target_uuid=original["table_uuid"],
                        after_snapshot_id=after,
                        through_snapshot_id=through,
                        expected_snapshot_id=base,
                        transform_revision="v1",
                        transform=_no_retry if retry else None,
                    )
                except CommitUnknown:
                    return
                raise AssertionError("Interrupted epoch unexpectedly advanced")

        private: dict[Path, bytes] = {}
        operation = ""

        def check_output() -> None:
            output = NativeCatalog.local(warehouse).write_staging_inventory(
                _SINK, operation, expected_table_uuid=original["table_uuid"]
            )
            _require(output["metadata_sha256"] == pinned["metadata_sha256"], "Sink revision changed")
            _require(output["registered_attempts"] == output["attempts_with_files"] == 1, "Lost staged epoch")
            _require(output["observed_files"] == len(private), "Staged file count changed")
            _require(output["observed_bytes"] == sum(path.stat().st_size for path in private), "Wrong staged size")

        def check_pending() -> None:
            check_output()
            inventory = NativeCatalog.local(warehouse).metadata_inventory(_SINK)
            expected = {**pinned["activity"], "epoch_staging_attempts": 1}
            _require(inventory == {**pinned, "activity": expected}, "Unexpected sink activity or history")
            _require(not (checkpoint / "progress.json").exists(), "Cursor advanced without proof")

        def check_live() -> None:
            for path in set(data.rglob("*.parquet")) - files:
                private[path] = sha256(path.read_bytes()).digest()
            _require(private, "Expected an interrupted Parquet write")
            check_pending()

        call = _transport.text_result
        observed = 0

        def interrupt(request: Mapping[str, Any], **kwargs: Any) -> str:
            nonlocal operation, observed
            if request["action"] != "icebergWrite":
                return call(request, **kwargs)
            _require(not observed and request["epochAttemptId"], "Expected one new epoch")
            operation = request["operationId"]
            observed = kill_writer(request, "parquet", scratch, data, check_live)
            raise _transport.QueryError("host_failed", "Interrupted epoch writer")

        with patch.object(_transport, "text_result", interrupt):
            drain(catalog, retry=False)
        _require(observed > 0, "Writer never reached staging")
        record = checkpoint / f"{operation}.json"
        intent = record.read_bytes()
        check_pending()
        reopened = NativeCatalog.local(warehouse, write_namespaces=["lab"])
        try:
            reopened.reconcile(_SINK, operation)
        except CommitUnknown:
            pass
        else:
            raise AssertionError("Interrupted epoch unexpectedly has a receipt")
        drain(reopened, retry=True)
        check_pending()
        _require(record.read_bytes() == intent, "Unexpected replacement intent")
        with Session() as session:
            session.register_catalog("local", reopened)
            for snapshot in (base, None):
                frame = session.read.iceberg("local." + _SINK, reader="native", snapshot_id=snapshot)
                _require(frame.toArrow()["id"].to_pylist() == [-2, -2], "Unexpected sink rows")
        reopened.release_reader(_SINK, reader)
        check_output()
        final = reopened.metadata_inventory(_SINK)
        _require(
            final["activity"] == {**original["activity"], "epoch_staging_attempts": 1},
            "Reader release affected the write",
        )
        _require(set(data.rglob("*.parquet")) == files | private.keys(), "Unexpected sink file change")
        for path, digest in private.items():
            _require(sha256(path.read_bytes()).digest() == digest, "Staged output changed during recovery")
        return {
            "version": version("repark-dotnet"),
            "source_rows": _ROWS,
            "observed_bytes": observed,
            "pending_files": len(private),
            "pending_epochs": final["activity"]["epoch_staging_attempts"],
        }


if __name__ == "__main__":
    print(json.dumps(run()))
