"""A single-writer, crash-recoverable Iceberg append consumer."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from hashlib import sha256
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Literal, TypedDict
from uuid import UUID, uuid4, uuid5

from .._job_checkpoint import durable_mkdir, encoded, fixed_json, lock_dir, private_json, sync_dir
from ..session import _wire_plan
from ._catalog import resolve_catalog
from ._dotnet import NativeCatalog
from ._dotnet_receipts import _MissingReceipt
from ._types import CommitId, CommitUnknown, IcebergConflict, WriteReceipt

if TYPE_CHECKING:
    from ..dataframe import DataFrame
    from ..session import Session


class _StreamIdentity(TypedDict):
    version: Literal[1]
    stream: str
    source: str
    ref: str
    source_uuid: str
    target: str
    target_uuid: str


class _DrainEpoch(TypedDict):
    after: int
    through: int
    base: int | None
    revision: str
    calendar: str | None
    commit: str


class _DrainProgress(TypedDict):
    source: int
    target: int | None
    commit: str


def _replace_document(path: Path, document: object) -> None:
    """Durably replace one document under the stream directory lock."""
    scratch = path.parent / f".qengine-pending-{uuid4()}"
    try:
        private_json(scratch, document)
        os.replace(scratch, path)
        sync_dir(path.parent)
    finally:
        scratch.unlink(missing_ok=True)


def _advance(directory: Path, epoch: _DrainEpoch, receipt: WriteReceipt) -> None:
    """The sink was verified. Atomically advance both cursor and expected target."""
    progress = {"source": epoch["through"], "target": receipt.snapshot_id, "commit": receipt.commit_id}
    _replace_document(
        directory / "progress.json", {"progress": progress, "sha256": sha256(encoded(progress)).hexdigest()}
    )


def _validate_text(value: str) -> None:
    # Keep in step with IcebergEpoch.ValidText (UTF-16 code units in .NET).
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value.encode("utf-16-le")) > 2048
        or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in value)
    ):
        raise ValueError("Expected a nonblank epoch label without control characters, up to 1024 UTF-16 units")


def _plan_digest(frame: DataFrame, source: DataFrame) -> str:
    root, bindings, sources = _wire_plan(frame._plan)
    if frame._session is not source._session or sources != {source._plan["name"]}:
        raise ValueError("The epoch transform must depend only on its incremental input")
    for node in (root, *bindings.values()):
        stack = [node]
        while stack:
            part = stack.pop()
            if part["op"] in {"scan", "iceberg"}:
                part["name"] = "incremental_input"
            stack.extend(part[key] for key in ("input", "left", "right") if key in part)
    return sha256(encoded([root, bindings])).hexdigest()


def drain_appends(
    session: Session,
    source: str,
    target: str,
    *,
    checkpoint: str | PathLike[str],
    stream_id: CommitId,
    source_uuid: CommitId,
    target_uuid: CommitId,
    after_snapshot_id: int,
    through_snapshot_id: int,
    expected_snapshot_id: int | None,
    transform_revision: str,
    transform: Callable[[DataFrame], DataFrame] | None = None,
    calendar_id: str | None = None,
    ref: str = "main",
    max_stage_bytes: int = 1 << 30,
) -> WriteReceipt:
    """Append one contiguous (after, through] interval. Retry with identical arguments.

    Use a dedicated trusted POSIX checkpoint per stream, a stable UUID, and a
    deterministic transform. Change transform_revision whenever its semantics change.
    A stream exclusively owns its target base across consecutive epochs.
    """
    if not all(isinstance(s, str) and s for s in (source, target)):
        raise ValueError("Provide source and target names")
    _validate_text(transform_revision)
    _validate_text(ref)
    if calendar_id is not None:
        _validate_text(calendar_id)
    for value in (
        after_snapshot_id,
        through_snapshot_id,
        max_stage_bytes,
        *(() if expected_snapshot_id is None else (expected_snapshot_id,)),
    ):
        if type(value) is not int or not 0 < value < 2**63:
            raise ValueError("Expected positive signed 64-bit snapshot IDs and stage limit")
    if after_snapshot_id == through_snapshot_id:
        raise ValueError("A drain must advance the source snapshot")
    stream_id = UUID(str(stream_id))
    source_uuid, target_uuid = str(UUID(str(source_uuid))), str(UUID(str(target_uuid)))
    if not stream_id.int or str(UUID(int=0)) in (source_uuid, target_uuid):
        raise ValueError("Stream and table UUIDs must be nonempty")
    if source_uuid == target_uuid:
        raise ValueError("An append consumer cannot target its own source")
    catalog, name = resolve_catalog(session, target)
    if ".".join(name[:-1]) not in catalog.write_namespaces:
        raise PermissionError("Iceberg namespace has no write grant")
    if catalog._remote_json is not None or catalog.logical_prefix is not None:
        raise NotImplementedError("Append epochs require a writable local Iceberg target")
    directory = Path(checkpoint).expanduser().resolve()
    durable_mkdir(directory)
    identity: _StreamIdentity = {
        "version": 1,
        "stream": str(stream_id),
        "source": source,
        "ref": ref,
        "source_uuid": source_uuid,
        "target": target,
        "target_uuid": target_uuid,
    }
    # Bind one exclusive lower bound to a single operation, even across processes.
    operation = str(uuid5(stream_id, f"{source_uuid}:{after_snapshot_id}"))
    epoch: _DrainEpoch = {
        "after": after_snapshot_id,
        "through": through_snapshot_id,
        "base": expected_snapshot_id,
        "revision": transform_revision,
        "calendar": calendar_id,
        "commit": operation,
    }
    with lock_dir(directory):
        fixed_json(directory / "stream.json", identity)
        progress = directory / "progress.json"
        previous: _DrainProgress | None = None
        if progress.exists():
            try:
                saved = json.loads(progress.read_bytes())
                previous = saved["progress"]
                if saved["sha256"] != sha256(encoded(previous)).hexdigest():
                    raise CommitUnknown("Invalid epoch cursor checksum")
            except (OSError, ValueError, KeyError, TypeError) as exc:
                raise CommitUnknown("Invalid epoch cursor") from exc
        if previous is None:
            fixed_json(directory / "origin.json", {"source": after_snapshot_id, "target": expected_snapshot_id})
        retry = previous is not None and previous["commit"] == operation
        if (
            previous is not None
            and not retry
            and (previous["source"], previous["target"]) != (after_snapshot_id, expected_snapshot_id)
        ):
            raise IcebergConflict("Expected the last verified source and target snapshots")
        record = directory / f"{operation}.json"
        receipt = _native_epoch(
            session, catalog, name, identity, epoch, record, previous if retry else None, transform, max_stage_bytes
        )
        if not retry:
            _advance(directory, epoch, receipt)
        return receipt


def _native_epoch(
    session: Session,
    catalog: NativeCatalog,
    name: tuple[str, ...],
    identity: _StreamIdentity,
    epoch: _DrainEpoch,
    record: Path,
    previous: _DrainProgress | None,
    transform: Callable[[DataFrame], DataFrame] | None,
    max_stage_bytes: int,
) -> WriteReceipt:
    """A durable epoch record marks possible submission. Only matching SQLite proof may advance it."""
    operation = epoch["commit"]
    rejected_context: str | None = None
    if record.exists():
        try:
            saved = json.loads(record.read_bytes())
            digest = sha256(encoded([identity, saved["epoch"], saved["plan"]])).hexdigest()
            if saved["sha256"] != digest:
                raise CommitUnknown("Invalid epoch intent checksum")
            attempt = saved.get("attempt")
            if "attempt" in saved or "attemptSha256" in saved:
                if (
                    not isinstance(attempt, str)
                    or str(UUID(attempt)) != attempt
                    or saved["attemptSha256"] != sha256(encoded([digest, attempt])).hexdigest()
                ):
                    raise CommitUnknown("Invalid epoch attempt checksum")
        except (OSError, ValueError, TypeError, KeyError) as error:
            raise CommitUnknown("Invalid epoch intent") from error
        if saved["epoch"] != epoch:
            raise IcebergConflict("Epoch parameters differ from the original operation")
        try:
            receipt = catalog._reconcile(
                name, operation, digest, expected_table_uuid=identity["target_uuid"], expected_snapshot_id=epoch["base"]
            )
        except _MissingReceipt:
            if (
                previous is not None
                or attempt is None
                or not catalog._epoch_stage_rejected(name, operation, attempt, identity["target_uuid"], digest)
            ):
                raise
            rejected_context = digest
        else:
            if not isinstance(receipt, WriteReceipt) or receipt.table_uuid != identity["target_uuid"]:
                raise IcebergConflict("The recovered operation belongs to a different target")
            if previous is not None and (previous["source"], previous["target"]) != (
                epoch["through"],
                receipt.snapshot_id,
            ):
                raise CommitUnknown("Progress disagrees with the committed epoch")
            return receipt
    if previous is not None:
        raise CommitUnknown("Progress exists without its epoch intent")
    target = catalog.inspect(name)
    if target["uuid"] != identity["target_uuid"] or target["snapshot_id"] != epoch["base"]:
        raise IcebergConflict("Epoch target identity or base snapshot changed")
    frame = session.read.iceberg_appends(
        identity["source"],
        table_uuid=identity["source_uuid"],
        after_snapshot_id=epoch["after"],
        through_snapshot_id=epoch["through"],
        ref=identity["ref"],
        max_stage_bytes=max_stage_bytes,
    )
    try:
        result = transform(frame) if transform else frame
        plan = _plan_digest(result, frame)
        context = sha256(encoded([identity, epoch, plan])).hexdigest()
        if rejected_context is not None and context != rejected_context:
            raise IcebergConflict("Epoch transform differs from the rejected staging attempt")
        # Persist a fresh physical attempt before dispatch. Proof for an older
        # attempt must never authorize another retry after a lost response.
        attempt = str(uuid4())
        _replace_document(
            record,
            {
                "epoch": epoch,
                "plan": plan,
                "sha256": context,
                "attempt": attempt,
                "attemptSha256": sha256(encoded([context, attempt])).hexdigest(),
            },
        )
        return catalog._write(
            result,
            name,
            mode="append",
            commit_id=operation,
            expected_snapshot_id=epoch["base"],
            expected_table_uuid=identity["target_uuid"],
            require_expected_snapshot=True,
            max_stage_bytes=max_stage_bytes,
            epoch_attempt_id=attempt,
            epoch={
                "streamId": identity["stream"],
                "sourceUuid": identity["source_uuid"],
                "reference": identity["ref"],
                "after": epoch["after"],
                "through": epoch["through"],
                "transformRevision": epoch["revision"],
                "calendarId": epoch["calendar"],
                "planSha256": plan,
                "contextSha256": context,
            },
        )
    finally:
        with session._lock:
            session._sources.pop(frame._plan["name"], None)
