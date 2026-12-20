"""Batch-based adapters for local Arrow IPC and Parquet files."""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.json as pa_json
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


def _normalize_staged_schema(schema: pa.Schema) -> pa.Schema:
    fields: list[pa.Field] = []
    changed = False
    for field in schema:
        dtype = field.type
        if pa.types.is_timestamp(dtype) and dtype.unit != "us":
            target = pa.timestamp("us", tz=dtype.tz)
            fields.append(pa.field(field.name, target, field.nullable, field.metadata))
            changed = True
        elif pa.types.is_date64(dtype):
            fields.append(pa.field(field.name, pa.date32(), field.nullable, field.metadata))
            changed = True
        elif pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype):
            fields.append(pa.field(field.name, pa.string(), field.nullable, field.metadata))
            changed = True
        elif (
            pa.types.is_int8(dtype) or pa.types.is_int16(dtype) or pa.types.is_uint8(dtype) or pa.types.is_uint16(dtype)
        ):
            fields.append(pa.field(field.name, pa.int32(), field.nullable, field.metadata))
            changed = True
        elif pa.types.is_uint32(dtype):
            fields.append(pa.field(field.name, pa.int64(), field.nullable, field.metadata))
            changed = True
        else:
            fields.append(field)
    return pa.schema(fields, metadata=schema.metadata) if changed else schema


def _cast_batch_to_schema(batch: pa.RecordBatch, target: pa.Schema) -> pa.RecordBatch:
    if batch.schema.equals(target):
        return batch
    columns = [col if col.type == field.type else col.cast(field.type) for col, field in zip(batch.columns, target)]
    return pa.RecordBatch.from_arrays(columns, schema=target)


def _json_default(value: object) -> object:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value) if value.is_finite() else str(value)
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


class _NdjsonWriter:
    def __init__(self, handle: _TemporaryFileWrapper[bytes]) -> None:
        self._handle = handle

    def write_batch(self, batch: pa.RecordBatch) -> None:
        lines = [json.dumps(row, default=_json_default, separators=(",", ":")) + "\n" for row in batch.to_pylist()]
        if lines:
            self._handle.write("".join(lines).encode("utf-8"))


@contextmanager
def _open_ndjson_writer(handle: _TemporaryFileWrapper[bytes], _schema: pa.Schema) -> Iterator[_NdjsonWriter]:
    yield _NdjsonWriter(handle)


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
        """Register a local Parquet file, flat directory, or Hive-partitioned directory tree for lazy C# scanning."""
        from ._hive_parquet import build_hive_frame, discover_parquet

        resolved = Path(path).expanduser().resolve(strict=True)
        if resolved.is_file():
            return self._session._scan(resolved, "parquet")
        flat, hive = discover_parquet([resolved])
        if hive is not None:
            return build_hive_frame(self._session, hive)
        if len(flat) > 1:
            first = pq.read_schema(flat[0])
            for candidate in flat[1:]:
                if not pq.read_schema(candidate).equals(first):
                    raise ValueError(f"Parquet fragment schema differs from the first file at {candidate}")
        frames = [self._session._scan(file_path, "parquet") for file_path in flat]
        while len(frames) > 1:
            frames = [
                frames[i].unionAll(frames[i + 1]) if i + 1 < len(frames) else frames[i]
                for i in range(0, len(frames), 2)
            ]
        return frames[0]

    def csv(
        self,
        path: _LocalPath,
        *,
        header: bool = True,
        separator: str = ",",
        schema: pa.Schema | None = None,
        infer_schema: bool = True,
    ) -> DataFrame:
        """Stream a local CSV file through PyArrow into session-staged Arrow IPC."""
        if not isinstance(separator, str) or len(separator) != 1:
            raise ValueError("CSV separator must be a single character")
        resolved = Path(path).expanduser().resolve(strict=True)
        read_opts = pa_csv.ReadOptions(
            autogenerate_column_names=not header,
            block_size=1 << 20,
        )
        parse_opts = pa_csv.ParseOptions(delimiter=separator)
        if schema is not None:
            convert_opts = pa_csv.ConvertOptions(column_types=schema)
        elif not infer_schema:
            # Read header first to force all columns to string.
            probe = pa_csv.open_csv(resolved, read_options=read_opts, parse_options=parse_opts)
            convert_opts = pa_csv.ConvertOptions(column_types={name: pa.string() for name in probe.schema.names})
            probe.close()
        else:
            convert_opts = pa_csv.ConvertOptions()
        reader = pa_csv.open_csv(
            resolved, read_options=read_opts, parse_options=parse_opts, convert_options=convert_opts
        )
        try:
            target = _normalize_staged_schema(reader.schema)

            def normalized() -> Iterator[pa.RecordBatch]:
                for batch in reader:
                    yield _cast_batch_to_schema(batch, target)

            return self._session._stage(target, normalized())
        finally:
            reader.close()

    def json(self, path: _LocalPath, *, schema: pa.Schema | None = None) -> DataFrame:
        """Read a local NDJSON (JSON Lines) or JSON array-of-objects file into session-staged IPC."""
        resolved = Path(path).expanduser().resolve(strict=True)
        with resolved.open("rb") as handle:
            head = handle.read(64).lstrip()
        if head.startswith(b"["):
            records = json.loads(resolved.read_text(encoding="utf-8"))
            if not isinstance(records, list):
                raise ValueError("Expected a JSON array of row objects")
            table = pa.Table.from_pylist(records, schema=schema)
        else:
            parse_opts = pa_json.ParseOptions(explicit_schema=schema) if schema is not None else None
            table = pa_json.read_json(resolved, parse_options=parse_opts)
        target = _normalize_staged_schema(table.schema)
        if not table.schema.equals(target):
            table = table.cast(target)
        return self._session._stage(target, table.to_batches())

    ndjson = json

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
        max_stage_bytes: int | None = None,
        reader: str = "native",
        reference_type: str | None = None,
        metadata_table: str | None = None,
        start_snapshot_id: int | None = None,
        end_snapshot_id: int | None = None,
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
                start_snapshot_id=start_snapshot_id,
                end_snapshot_id=end_snapshot_id,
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
    _mode: str = "error"
    _partition_by: tuple[str, ...] = ()

    def mode(self, value: str) -> DataFrameWriter:
        if value not in ("overwrite", "error", "errorifexists", "append", "ignore"):
            raise ValueError("Writer mode must be overwrite, errorifexists, append, or ignore")
        return DataFrameWriter(self._frame, value == "overwrite", value, self._partition_by)

    def partitionBy(self, *cols: str) -> DataFrameWriter:
        if not cols:
            raise ValueError("partitionBy requires at least one column name")
        names = tuple(cols)
        if any(not isinstance(c, str) or not c for c in names):
            raise TypeError("partitionBy expects nonempty column name strings")
        if len(names) != len(set(names)):
            raise ValueError("partitionBy columns must be unique")
        return DataFrameWriter(self._frame, self._overwrite, self._mode, names)

    partition_by = partitionBy

    def _write(
        self,
        path: _LocalPath,
        factory: Callable[[_TemporaryFileWrapper[bytes], pa.Schema], AbstractContextManager[_BatchWriter]],
    ) -> None:
        if self._mode in ("append", "ignore"):
            if self._mode == "ignore":
                target = Path(path).expanduser().absolute()
                if target.exists():
                    return
            else:
                raise ValueError("append mode is supported only for partitioned Parquet or table writes")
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
        if self._partition_by:
            raise ValueError("partitionBy is supported only for Parquet writes")
        self._write(path, pa.ipc.new_stream)

    def parquet(self, path: _LocalPath) -> None:
        if self._partition_by:
            from ._hive_parquet import write_partitioned_parquet

            write_partitioned_parquet(self._frame, path, self._partition_by, self._mode)
            return
        self._write(path, pq.ParquetWriter)

    def csv(self, path: _LocalPath, *, header: bool = True, separator: str = ",") -> None:
        if not isinstance(separator, str) or len(separator) != 1:
            raise ValueError("CSV separator must be a single character")
        write_opts = pa_csv.WriteOptions(include_header=header, delimiter=separator)
        self._write(path, lambda handle, schema: pa_csv.CSVWriter(handle, schema, write_options=write_opts))

    def json(self, path: _LocalPath) -> None:
        self._write(path, _open_ndjson_writer)

    ndjson = json

    def iceberg(
        self,
        identifier: TableIdentifier,
        *,
        mode: str,
        expected_snapshot_id: int | None = None,
        commit_id: str | UUID | None = None,
        expected_table_uuid: str | UUID | None = None,
        expected_schema_id: int | None = None,
        expected_spec_id: int | None = None,
        max_stage_bytes: int = 1 << 30,
        format_version: int = 2,
        branch: str | None = None,
        initial_partition: tuple[dict[str, str], ...] | None = None,
        table_properties: Mapping[str, str] | None = None,
        require_expected_snapshot: bool = True,
    ) -> WriteReceipt:
        """Create, append, overwrite or replace touched partitions with an explicit or auto-resolved base."""
        from uuid import uuid4

        from .iceberg._catalog import resolve_catalog

        if self._overwrite and mode != "overwrite":
            raise ValueError("Conflicting Iceberg write modes")
        identifier = identifier if isinstance(identifier, str) else tuple(identifier)
        catalog, parts = resolve_catalog(self._frame._session, identifier)
        effective_commit_id = uuid4() if commit_id is None else commit_id
        return catalog._write(
            self._frame,
            parts,
            mode=mode,
            commit_id=effective_commit_id,
            expected_snapshot_id=expected_snapshot_id,
            expected_table_uuid=expected_table_uuid,
            expected_schema_id=expected_schema_id,
            expected_spec_id=expected_spec_id,
            require_expected_snapshot=require_expected_snapshot,
            max_stage_bytes=max_stage_bytes,
            format_version=format_version,
            branch=branch,
            initial_partition=initial_partition,
            table_properties=table_properties,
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
