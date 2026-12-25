"""Bounded, append-only epoch processing over local Parquet snapshots."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from .dataframe import DataFrame
from .snapshots import SnapshotConflict, TableSnapshot, _sync_directory, load_snapshot, snapshot_version, write_snapshot

if TYPE_CHECKING:
    from .session import Session


class PipelineMismatch(ValueError):
    """The stored checkpoint and requested source, transform or sink history disagree."""


@dataclass(frozen=True)
class DrainResult:
    source_version: int
    checkpoint_version: int
    commits_written: int


@dataclass(frozen=True)
class SnapshotPipeline:
    """Apply row-local SQL to each append epoch, committing transformed rows and checkpoint together."""

    source: Path
    sink: Path
    sql: str
    transform_revision: str = field(default="1", kw_only=True)

    def __post_init__(self) -> None:
        object.__setattr__(self, "source", Path(self.source).expanduser().resolve())
        object.__setattr__(self, "sink", Path(self.sink).expanduser().resolve())
        if self.source == self.sink:
            raise ValueError("Source and sink must be different tables")
        if not isinstance(self.sql, str) or not self.sql.strip():
            raise ValueError("Supply a deterministic SELECT query over input")
        object.__setattr__(self, "sql", self.sql.strip())
        if not isinstance(self.transform_revision, str) or not self.transform_revision.strip():
            raise ValueError("transform_revision must be a nonempty release identifier")

    def _transaction(
        self, source: TableSnapshot, *, kind: str = "repark-append-projection-v1"
    ) -> Mapping[str, str | int]:
        transform_id = hashlib.sha256(self.sql.encode("utf-8")).hexdigest()
        identity: dict[str, str | int] = {
            "kind": kind,
            "sourcePath": str(self.source),
            "sourceTableId": source.table_id,
            "inputVersion": source.version,
            "transformRevision": self.transform_revision,
            "inputManifestSha256": source.digest,
            "transformSha256": transform_id,
        }
        commit_id = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return {**identity, "commitId": commit_id}

    def _checkpoint(self, source_head: TableSnapshot) -> TableSnapshot | None:
        version = snapshot_version(self.sink)
        if not version:
            return None
        sink = load_snapshot(self.sink, version)
        if sink.transaction is None or (version > 1 and sink.operation != "append"):
            raise PipelineMismatch("Output table is not exclusively committed by this pipeline")
        if source_head.version < version:
            latest = load_snapshot(self.source)
            if latest.table_id != source_head.table_id or latest.version < version:
                raise PipelineMismatch("Source history ends before the committed checkpoint")
        consumed = load_snapshot(self.source, version)
        valid_transactions = (
            self._transaction(consumed),
            self._transaction(consumed, kind="qengine-append-projection-v1"),
        )
        if consumed.table_id != source_head.table_id or sink.transaction not in valid_transactions:
            raise PipelineMismatch("Checkpoint source identity, manifest digest or SQL transform differs")
        # A previous process may have died between installing the manifest and syncing
        # its directory. Make a recovered checkpoint durable before reporting completion.
        _sync_directory(sink.manifest.parent)
        return consumed

    def drain(self, session: Session, *, max_versions: int = 64, max_rows_per_fragment: int = 1_000_000) -> DrainResult:
        """Consume up to max_versions commits from the input high-water mark captured on entry."""
        if type(max_versions) is not int or max_versions < 1:
            raise ValueError("max_versions must be a positive integer")
        if type(max_rows_per_fragment) is not int or max_rows_per_fragment < 1:
            raise ValueError("max_rows_per_fragment must be a positive integer")
        session._check_open()
        source_head = load_snapshot(self.source)
        _sync_directory(source_head.manifest.parent)
        previous = self._checkpoint(source_head)
        checkpoint = previous.version if previous is not None else 0
        stop_at = min(source_head.version, checkpoint + max_versions)
        written = 0
        while checkpoint < stop_at:
            current = load_snapshot(self.source, checkpoint + 1)
            if current.table_id != source_head.table_id or current.operation == "overwrite":
                raise PipelineMismatch(f"Input version {current.version} replaces the source table or its contents")
            first_fragment = 0
            if previous is not None:
                first_fragment = len(previous.fragments)
                if (
                    current.operation != "append"
                    or current.fragments[:first_fragment] != previous.fragments
                    or not current.schema.equals(previous.schema, check_metadata=True)
                ):
                    raise PipelineMismatch(f"Input version {current.version} breaks append-only history")

            # This private scan lives for just one action; the public session need not retain one
            # registration per processed epoch. The worker gets one manifest path and one ordinal.
            scan = session._snapshot_scan(current, first_fragment)
            node = {"op": "pipelineSelect", "sql": self.sql, "input": scan._plan}
            try:
                write_snapshot(
                    DataFrame(session, node),
                    self.sink,
                    "append" if checkpoint else "create",
                    checkpoint,
                    max_rows_per_fragment,
                    transaction=self._transaction(current),
                )
            except SnapshotConflict:
                # A compatible competing drain may have committed more than one epoch.
                # A writer reaching a later input head can also finish beyond this call's bound.
                latest_source = load_snapshot(self.source)
                if latest_source.table_id != source_head.table_id:
                    raise PipelineMismatch("The source table changed during the drain")
                winner = self._checkpoint(latest_source)
                if winner is None or winner.version <= checkpoint:
                    raise
                previous = winner
                checkpoint = winner.version
                continue
            finally:
                with session._lock:
                    session._sources.pop(scan._plan["name"], None)
            previous = current
            checkpoint = current.version
            written += 1
        return DrainResult(source_head.version, checkpoint, written)
