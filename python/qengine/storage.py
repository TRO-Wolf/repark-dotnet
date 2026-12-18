"""Batch-based adapters for local Arrow IPC and Parquet files."""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq

from ._fs import sync_directory

if TYPE_CHECKING:
    from tempfile import _TemporaryFileWrapper

    from .dataframe import DataFrame
    from .functions import Column
    from .iceberg._scan import IcebergScanPlan
    from .iceberg._types import MergeReceipt, TableIdentifier, WriteReceipt
    from .session import Session


_LocalPath = str | os.PathLike[str]


class _BatchWriter(Protocol):
    def write_batch(self, batch: pa.RecordBatch) -> None: ...


class DataFrameReader:
    def __init__(self, session: Session) -> None:
        self._session = session

    def arrow(self, path: _LocalPath) -> DataFrame:
        """Read an IPC stream in place, or stage an indexed IPC file as a stream."""
        path = Path(path).expanduser().resolve(strict=True)
        with path.open("rb") as source:
            if source.read(6) == b"ARROW1":
                source.seek(0)
                reader = pa.ipc.open_file(source)
                batches = (reader.get_batch(i) for i in range(reader.num_record_batches))
                return self._session._stage(reader.schema, batches)
        return self._session._scan(path)

    def parquet(self, path: _LocalPath) -> DataFrame:
        """Register one local Parquet file for a lazy scan by the C# host."""
        return self._session._scan(Path(path).expanduser().resolve(strict=True), "parquet")

    def snapshot(self, path: _LocalPath, version: int | None = None) -> DataFrame:
        """Capture a table version now and scan its Parquet fragments on each action."""
        from .snapshots import load_snapshot

        return self._session._snapshot_scan(load_snapshot(path, version))

    def iceberg(
        self,
        identifier: TableIdentifier,
        *,
        snapshot_id: int | None = None,
        ref: str | None = None,
        as_of_ms: int | None = None,
        columns: Iterable[str] | None = None,
        predicate: Column | None = None,
        max_stage_bytes: int = 1 << 30,
        reader: str = "native",
        reference_type: str | None = None,
        metadata_table: str | None = None,
    ) -> DataFrame:
        """Pin the table now and read it through .NET on each action. The legacy arrow spelling is an alias."""
        from .iceberg._scan import read_table

        with self._session._lock:
            self._session._check_open()
            return read_table(
                self._session,
                identifier,
                snapshot_id=snapshot_id,
                ref=ref,
                as_of_ms=as_of_ms,
                columns=columns,
                predicate=predicate,
                max_stage_bytes=max_stage_bytes,
                reference_type=reference_type,
                reader=reader,
                metadata_table=metadata_table,
            )

    def plan_iceberg(
        self,
        identifier: TableIdentifier,
        *,
        snapshot_id: int | None = None,
        ref: str | None = None,
        as_of_ms: int | None = None,
        columns: Iterable[str] | None = None,
        predicate: Column | None = None,
        reader: str = "native",
    ) -> IcebergScanPlan:
        """Read manifests and estimate candidate files without opening table data files."""
        from .iceberg._scan import plan_table

        with self._session._lock:
            self._session._check_open()
            return plan_table(
                self._session,
                identifier,
                snapshot_id=snapshot_id,
                ref=ref,
                as_of_ms=as_of_ms,
                columns=columns,
                predicate=predicate,
                reader=reader,
            )

    def iceberg_appends(
        self,
        identifier: TableIdentifier,
        *,
        table_uuid: str | UUID,
        after_snapshot_id: int,
        through_snapshot_id: int,
        ref: str = "main",
        max_stage_bytes: int = 1 << 30,
    ) -> DataFrame:
        """Read an exclusive-to-inclusive append range on a retained branch."""
        from .iceberg._catalog import resolve_catalog

        with self._session._lock:
            self._session._check_open()
            identifier = identifier if isinstance(identifier, str) else tuple(identifier)
            catalog, parts = resolve_catalog(self._session, identifier)
            if any(
                type(n) is not int or not 0 < n < 2**63
                for n in (after_snapshot_id, through_snapshot_id, max_stage_bytes)
            ):
                raise ValueError("Range bounds and stage limit must be positive signed 64-bit integers")
            if not isinstance(ref, str) or not ref:
                raise ValueError("A snapshot reference is required")
            from ._transport import QueryError

            try:
                return catalog._read(
                    self._session,
                    parts,
                    snapshot_id=None,
                    ref=None,
                    as_of_ms=None,
                    columns=None,
                    predicate=None,
                    append_range={
                        "tableUuid": str(UUID(str(table_uuid))),
                        "start": after_snapshot_id,
                        "end": through_snapshot_id,
                        "reference": ref,
                    },
                )
            except QueryError as error:
                if error.code == "invalid_query":
                    raise ValueError(str(error)) from error
                raise


@dataclass(frozen=True)
class DataFrameWriter:
    _frame: DataFrame
    _overwrite: bool = False

    def mode(self, value: str) -> DataFrameWriter:
        if value not in ("overwrite", "error", "errorifexists"):
            raise ValueError("Writer mode must be overwrite or errorifexists")
        return DataFrameWriter(self._frame, value == "overwrite")

    def _write(
        self,
        path: _LocalPath,
        factory: Callable[[_TemporaryFileWrapper[bytes], pa.Schema], AbstractContextManager[_BatchWriter]],
    ) -> None:
        target = Path(path).expanduser().absolute()
        if not self._overwrite and target.exists():
            raise FileExistsError(target)
        with self._frame.iter_batches() as batches:
            temp = NamedTemporaryFile(dir=target.parent, prefix=".qengine-", delete=False)
            try:
                with temp:
                    with factory(temp, batches.schema) as writer:
                        for batch in batches:
                            writer.write_batch(batch)
                    temp.flush()
                    os.fsync(temp.fileno())
                if self._overwrite:
                    os.replace(temp.name, target)
                else:
                    # Atomic creation also handles concurrent writers.
                    os.link(temp.name, target)
            finally:
                Path(temp.name).unlink(missing_ok=True)
            if hasattr(os, "O_DIRECTORY"):
                sync_directory(target.parent)

    def arrow(self, path: _LocalPath) -> None:
        self._write(path, pa.ipc.new_stream)

    def parquet(self, path: _LocalPath) -> None:
        self._write(path, pq.ParquetWriter)

    def iceberg(
        self,
        identifier: TableIdentifier,
        *,
        mode: str,
        expected_snapshot_id: int | None,
        commit_id: str | UUID,
        expected_table_uuid: str | UUID | None = None,
        expected_schema_id: int | None = None,
        expected_spec_id: int | None = None,
        max_stage_bytes: int = 1 << 30,
        format_version: int = 2,
        branch: str | None = None,
    ) -> WriteReceipt:
        """Create, append, overwrite or replace touched partitions with an explicit base and operation ID."""
        from .iceberg._catalog import resolve_catalog

        if self._overwrite and mode != "overwrite":
            raise ValueError("Conflicting Iceberg write modes")
        identifier = identifier if isinstance(identifier, str) else tuple(identifier)
        catalog, parts = resolve_catalog(self._frame._session, identifier)
        return catalog._write(
            self._frame,
            parts,
            mode=mode,
            commit_id=commit_id,
            expected_snapshot_id=expected_snapshot_id,
            expected_table_uuid=expected_table_uuid,
            expected_schema_id=expected_schema_id,
            expected_spec_id=expected_spec_id,
            require_expected_snapshot=True,
            max_stage_bytes=max_stage_bytes,
            format_version=format_version,
            branch=branch,
        )

    def merge_iceberg(
        self,
        identifier: TableIdentifier,
        *,
        keys: Iterable[str],
        expected_snapshot_id: int,
        commit_id: str | UUID,
        expected_table_uuid: str | UUID | None = None,
        delete_missing_in: Column | None = None,
        stamp_columns: Iterable[str] = (),
        max_stage_bytes: int = 1 << 30,
    ) -> MergeReceipt:
        """Merge unique keys against a pinned snapshot, optionally deleting absent rows in a scope.

        With a scope, all incoming rows must be inside it. A typed empty source
        clears that scope. An omitted scope preserves all unmatched target rows.
        """
        from .iceberg._catalog import resolve_catalog

        if self._overwrite:
            raise ValueError("A keyed merge cannot be combined with overwrite mode")
        identifier = identifier if isinstance(identifier, str) else tuple(identifier)
        catalog, parts = resolve_catalog(self._frame._session, identifier)
        return catalog._merge(
            self._frame,
            parts,
            keys=keys,
            expected_snapshot_id=expected_snapshot_id,
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            delete_missing_in=delete_missing_in,
            stamp_columns=stamp_columns,
            max_stage_bytes=max_stage_bytes,
        )

    def snapshot(
        self,
        path: _LocalPath,
        mode: str | None = None,
        *,
        expected_version: int | None = None,
        max_rows_per_fragment: int = 1_000_000,
        commit_id: str | UUID | None = None,
    ) -> int:
        """Commit a local Parquet snapshot and return its version.

        Reuse the same commit_id, explicit expected_version, mode and immutable input
        to recover the committed version after an interrupted or unacknowledged write.
        """
        from .snapshots import write_snapshot

        if self._overwrite and mode not in (None, "overwrite"):
            raise ValueError("Specify the snapshot write mode once")
        if mode is None:
            mode = "overwrite" if self._overwrite else "create"
        return write_snapshot(self._frame, path, mode, expected_version, max_rows_per_fragment, commit_id=commit_id)
