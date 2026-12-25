"""Structured Streaming micro-batch sources, checkpointed sinks, and query lifecycle."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import UUID, uuid4, uuid5

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq

from . import _transport
from ._fs import sync_directory
from ._job_checkpoint import arrow_rows, digest, durable_mkdir, encoded, private_json, sync_dir
from .dataframe import DataFrame, _balanced_union
from .storage import _cast_batch_to_schema, _normalize_staged_schema, _open_ndjson_writer

if TYPE_CHECKING:
    from .iceberg._dotnet import NativeCatalog
    from .iceberg._types import WriteReceipt
    from .session import Session

_LocalPath = str | os.PathLike[str]
_SOURCE_FORMATS = frozenset({"parquet", "json", "ndjson", "csv", "arrow", "iceberg", "rate"})
_SINK_FORMATS = frozenset({"parquet", "json", "ndjson", "csv", "arrow", "iceberg", "memory"})
_FILE_FORMATS = frozenset({"parquet", "json", "csv", "arrow"})
_FILE_EXTENSIONS: dict[str, tuple[str, ...]] = {
    "parquet": (".parquet",),
    "arrow": (".arrows", ".arrow", ".ipc"),
    "json": (".json", ".ndjson", ".jsonl"),
    "csv": (".csv", ".tsv", ".txt"),
}
_OUTPUT_EXTENSIONS: dict[str, str] = {
    "parquet": "parquet",
    "arrow": "arrows",
    "json": "ndjson",
    "csv": "csv",
}
_RATE_SCHEMA = pa.schema(
    [
        pa.field("timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("value", pa.int64(), nullable=False),
    ]
)
_INTERVAL_RE = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*(milliseconds?|millis?|ms|seconds?|secs?|s|minutes?|mins?|m|hours?|hrs?|h)\s*$",
    re.IGNORECASE,
)
_UNIT_SECONDS: dict[str, float] = {
    "ms": 0.001,
    "milli": 0.001,
    "millis": 0.001,
    "millisecond": 0.001,
    "milliseconds": 0.001,
    "s": 1.0,
    "sec": 1.0,
    "secs": 1.0,
    "second": 1.0,
    "seconds": 1.0,
    "m": 60.0,
    "min": 60.0,
    "mins": 60.0,
    "minute": 60.0,
    "minutes": 60.0,
    "h": 3600.0,
    "hr": 3600.0,
    "hrs": 3600.0,
    "hour": 3600.0,
    "hours": 3600.0,
}


@dataclass(frozen=True)
class _StreamSourceSpec:
    source_id: str
    format: str
    path: str | None
    schema: pa.Schema
    options: dict[str, Any]
    empty_plan: dict[str, Any]


def has_stream_source(plan: Mapping[str, Any]) -> bool:
    """Return True if any leaf in the lazy plan tree is a streaming source."""
    stack: list[Mapping[str, Any]] = [plan]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        ident = id(node)
        if ident in seen:
            continue
        seen.add(ident)
        op = node.get("op")
        if op == "streamSource":
            return True
        for key in ("input", "left", "right"):
            child = node.get(key)
            if isinstance(child, Mapping):
                stack.append(child)
        if op == "sql":
            views = node.get("views")
            if isinstance(views, Mapping):
                for view in views.values():
                    if isinstance(view, Mapping):
                        stack.append(view)
    return False


def stream_source_ids(plan: Mapping[str, Any]) -> list[str]:
    """Return all streaming source IDs referenced by the plan, preserving encounter order."""
    ids: list[str] = []
    stack: list[Mapping[str, Any]] = [plan]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        ident = id(node)
        if ident in seen:
            continue
        seen.add(ident)
        op = node.get("op")
        if op == "streamSource":
            ids.append(str(node["sourceId"]))
            continue
        for key in ("input", "left", "right"):
            child = node.get(key)
            if isinstance(child, Mapping):
                stack.append(child)
        if op == "sql":
            views = node.get("views")
            if isinstance(views, Mapping):
                for view in views.values():
                    if isinstance(view, Mapping):
                        stack.append(view)
    return ids


def validate_streaming_plan(plan: Mapping[str, Any]) -> str:
    """Validate that a plan references exactly one streaming source and has no stream-stream join."""
    ids: set[str] = set()

    def walk(node: Mapping[str, Any]) -> bool:
        op = node.get("op")
        if op == "streamSource":
            ids.add(str(node["sourceId"]))
            return True
        if op in ("join", "cross_join", "crossJoin"):
            left_has = walk(node["left"])
            right_has = walk(node["right"])
            if left_has and right_has:
                raise NotImplementedError("Stream-stream joins are not supported")
            return left_has or right_has
        found = False
        for key in ("input", "left", "right"):
            child = node.get(key)
            if isinstance(child, Mapping) and walk(child):
                found = True
        if op == "sql":
            views = node.get("views")
            if isinstance(views, Mapping):
                stream_views = 0
                for view in views.values():
                    if isinstance(view, Mapping) and walk(view):
                        stream_views += 1
                        found = True
                if stream_views > 1:
                    raise NotImplementedError("Stream-stream joins and multi-stream queries are not supported")
        return found

    if not walk(plan) or not ids:
        raise ValueError("DataFrame does not have a streaming source")
    if len(ids) > 1:
        raise NotImplementedError("Stream-stream joins and multi-stream queries are not supported")
    return next(iter(ids))


def substitute_stream_source(plan: dict[str, Any], replacements: Mapping[str, dict[str, Any]]) -> dict[str, Any]:
    """Return a copy of plan with every streamSource leaf replaced by its concrete batch plan."""
    memo: dict[int, dict[str, Any]] = {}

    def visit(node: dict[str, Any]) -> dict[str, Any]:
        ident = id(node)
        if ident in memo:
            return memo[ident]
        op = node.get("op")
        if op == "streamSource":
            sid = str(node["sourceId"])
            if sid not in replacements:
                raise KeyError(f"Unknown streaming source {sid!r}")
            return replacements[sid]
        changed = False
        out: dict[str, Any] = dict(node)
        for key in ("input", "left", "right"):
            if key in node and isinstance(node[key], dict):
                replaced = visit(node[key])
                if replaced is not node[key]:
                    out[key] = replaced
                    changed = True
        if op == "sql" and isinstance(node.get("views"), dict):
            new_views: dict[str, dict[str, Any]] = {}
            views_changed = False
            for name, view in node["views"].items():
                replaced = visit(view)
                new_views[name] = replaced
                if replaced is not view:
                    views_changed = True
            if views_changed:
                out["views"] = new_views
                changed = True
        result = out if changed else node
        memo[ident] = result
        return result

    return visit(plan)


def _canonical_format(source: str, allowed: frozenset[str], kind: str) -> str:
    if not isinstance(source, str) or not source.strip():
        raise ValueError(f"{kind} format must be a nonempty string")
    fmt = source.strip().lower()
    if fmt not in allowed:
        raise NotImplementedError(f"Unsupported streaming {kind} format {source!r}")
    return "json" if fmt == "ndjson" else fmt


def _parse_bool(value: object, name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("true", "1", "yes"):
            return True
        if lowered in ("false", "0", "no"):
            return False
    raise ValueError(f"Expected a boolean for option {name!r}, got {value!r}")


def _parse_positive_int(value: object, name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"Expected a positive integer for option {name!r}")
    if isinstance(value, str):
        value = int(value.strip())
    if type(value) is not int or value <= 0:
        raise ValueError(f"Expected a positive integer for option {name!r}, got {value!r}")
    return value


def _parse_positive_float(value: object, name: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"Expected a positive number for option {name!r}")
    parsed = float(str(value).strip()) if isinstance(value, str) else float(cast(int | float, value))
    if not parsed > 0:
        raise ValueError(f"Expected a positive number for option {name!r}, got {value!r}")
    return parsed


def _parse_interval_seconds(spec: str | int | float) -> float:
    if isinstance(spec, bool):
        raise ValueError("processingTime must be an interval string or nonnegative number of seconds")
    if isinstance(spec, (int, float)):
        if spec < 0:
            raise ValueError("processingTime must be nonnegative")
        return float(spec)
    if not isinstance(spec, str) or not spec.strip():
        raise ValueError("processingTime must be a nonempty interval string")
    match = _INTERVAL_RE.match(spec)
    if match is None:
        raise ValueError(f"Unsupported processingTime interval {spec!r}; use e.g. '500 milliseconds' or '2 seconds'")
    amount = float(match.group(1))
    unit = match.group(2).lower()
    if amount < 0:
        raise ValueError("processingTime must be nonnegative")
    return amount * _UNIT_SECONDS[unit]


def _replace_json(path: Path, document: object) -> None:
    scratch = path.parent / f".repark-pending-{uuid4()}"
    try:
        private_json(scratch, document)
        os.replace(scratch, path)
        sync_dir(path.parent)
    finally:
        scratch.unlink(missing_ok=True)


def _signed_document(payload: dict[str, Any]) -> dict[str, Any]:
    return {"payload": payload, "sha256": hashlib.sha256(encoded(payload)).hexdigest()}


def _load_signed_document(path: Path, label: str) -> dict[str, Any]:
    try:
        raw = json.loads(path.read_bytes())
        if not isinstance(raw, dict) or not isinstance(raw.get("payload"), dict):
            raise ValueError("missing payload")
        payload = cast(dict[str, Any], raw["payload"])
        if raw.get("sha256") != hashlib.sha256(encoded(payload)).hexdigest():
            raise ValueError("checksum mismatch")
        return payload
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise ValueError(f"Corrupt streaming checkpoint {label} ({path.name}): {exc}") from exc


def _discover_source_files(directory: Path, fmt: str) -> list[tuple[str, Path]]:
    if not directory.exists():
        return []
    if not directory.is_dir():
        raise NotADirectoryError(f"Streaming file source path is not a directory: {directory}")
    exts = _FILE_EXTENSIONS[fmt]
    found: list[tuple[str, Path]] = []
    for root, dirs, files in os.walk(directory):
        dirs[:] = sorted(d for d in dirs if not d.startswith((".", "_")))
        root_path = Path(root)
        for filename in sorted(files):
            if filename.startswith((".", "_")):
                continue
            path = root_path / filename
            if path.suffix.lower() in exts:
                rel = path.relative_to(directory).as_posix()
                found.append((rel, path))
    found.sort(key=lambda item: item[0])
    return found


def _read_csv_file(
    session: Session,
    path: Path,
    *,
    schema: pa.Schema | None,
    options: Mapping[str, Any],
    spark_default_header: bool = False,
) -> DataFrame:
    raw_header = options.get("header", not spark_default_header)
    has_header = _parse_bool(raw_header, "header")
    raw_infer = options.get("inferschema", True)
    infer = _parse_bool(raw_infer, "inferSchema")
    separator = str(options.get("sep", options.get("delimiter", ",")))
    if len(separator) != 1:
        raise ValueError("CSV separator must be a single character")
    if schema is not None:
        read_opts = pa_csv.ReadOptions(
            skip_rows=1 if has_header else 0,
            column_names=list(schema.names),
            block_size=1 << 20,
        )
        parse_opts = pa_csv.ParseOptions(delimiter=separator)
        convert_opts = pa_csv.ConvertOptions(column_types=schema)
        reader = pa_csv.open_csv(path, read_options=read_opts, parse_options=parse_opts, convert_options=convert_opts)
        try:
            target = _normalize_staged_schema(reader.schema)

            def normalized() -> Iterator[pa.RecordBatch]:
                for batch in reader:
                    yield _cast_batch_to_schema(batch, target)

            return session._stage(target, normalized())
        finally:
            reader.close()
    frame = session.read.csv(path, header=has_header, separator=separator, schema=None, infer_schema=infer)
    if spark_default_header and not has_header:
        renames = {f"f{i}": f"_c{i}" for i in range(len(frame.columns)) if f"f{i}" in frame.columns}
        if renames:
            frame = frame.rename(renames)
    return frame


def _read_single_source_file(session: Session, path: Path, spec: _StreamSourceSpec) -> DataFrame:
    fmt = spec.format
    if fmt == "parquet":
        return session.read.parquet(path)
    if fmt == "arrow":
        return session.read.arrow(path)
    if fmt == "json":
        return session.read.json(path, schema=spec.schema)
    if fmt == "csv":
        spark_mode = bool(spec.options.get("__spark_csv_defaults__", False))
        return _read_csv_file(session, path, schema=spec.schema, options=spec.options, spark_default_header=spark_mode)
    raise NotImplementedError(f"Unsupported file source format {fmt!r}")


def _write_arrow_state_file(path: Path, frame: DataFrame) -> tuple[int, str]:
    scratch = path.parent / f".repark-pending-{uuid4()}"
    rows = 0
    try:
        with frame.iter_batches() as batches:
            with scratch.open("wb") as stream:
                with pa.ipc.new_stream(stream, batches.schema) as writer:
                    for batch in batches:
                        writer.write_batch(batch)
                        rows += batch.num_rows
                stream.flush()
                os.fsync(stream.fileno())
        sha = digest(scratch)
        os.replace(scratch, path)
        sync_dir(path.parent)
        return rows, sha
    finally:
        scratch.unlink(missing_ok=True)


def _write_sink_file(
    frame: DataFrame,
    target_path: Path,
    fmt: str,
    options: Mapping[str, Any],
) -> int:
    rows = 0
    scratch = NamedTemporaryFile(dir=target_path.parent, prefix=".repark-pending-", delete=False)
    scratch_path = Path(scratch.name)
    try:
        with frame.iter_batches() as batches:
            schema = batches.schema
            with scratch:
                if fmt == "parquet":
                    with pq.ParquetWriter(scratch, schema) as writer:
                        for batch in batches:
                            writer.write_batch(batch)
                            rows += batch.num_rows
                elif fmt == "arrow":
                    with pa.ipc.new_stream(scratch, schema) as writer:
                        for batch in batches:
                            writer.write_batch(batch)
                            rows += batch.num_rows
                elif fmt == "json":
                    with _open_ndjson_writer(scratch, schema) as writer:
                        for batch in batches:
                            writer.write_batch(batch)
                            rows += batch.num_rows
                elif fmt == "csv":
                    has_header = _parse_bool(options.get("header", True), "header")
                    separator = str(options.get("sep", options.get("delimiter", ",")))
                    if len(separator) != 1:
                        raise ValueError("CSV separator must be a single character")
                    write_opts = pa_csv.WriteOptions(include_header=has_header, delimiter=separator)
                    with pa_csv.CSVWriter(scratch, schema, write_options=write_opts) as writer:
                        for batch in batches:
                            writer.write_batch(batch)
                            rows += batch.num_rows
                else:
                    raise NotImplementedError(f"Unsupported file sink format {fmt!r}")
                scratch.flush()
                os.fsync(scratch.fileno())
        os.replace(scratch_path, target_path)
        if hasattr(os, "O_DIRECTORY"):
            sync_directory(target_path.parent)
        return rows
    finally:
        scratch_path.unlink(missing_ok=True)


def _clean_pending_files(directory: Path) -> None:
    if not directory.is_dir():
        return
    for orphan in directory.glob(".repark-pending-*"):
        if orphan.is_file():
            orphan.unlink(missing_ok=True)


def _resolve_iceberg_table(session: Session, identifier: str) -> tuple[NativeCatalog, tuple[str, ...]]:
    from .iceberg._catalog import resolve_catalog

    return resolve_catalog(session, identifier)


def _iceberg_ref_head(catalog: NativeCatalog, parts: tuple[str, ...], ref: str) -> tuple[str, int | None]:
    inspection = catalog.inspect(parts)
    table_uuid = inspection["uuid"]
    if ref == "main":
        head = inspection["snapshot_id"]
    else:
        ref_entry = inspection["refs"].get(ref)
        if ref_entry is None:
            raise KeyError(f"Iceberg reference {ref!r} not found")
        head = ref_entry.snapshot_id
    return table_uuid, head


def _iceberg_lineage(catalog: NativeCatalog, parts: tuple[str, ...], head_snapshot_id: int) -> list[dict[str, Any]]:
    snapshots = {snap["snapshot_id"]: cast(dict[str, Any], snap) for snap in catalog.snapshots(parts)}
    chain: list[dict[str, Any]] = []
    seen: set[int] = set()
    cursor: int | None = head_snapshot_id
    while cursor is not None:
        if cursor in seen:
            break
        snap = snapshots.get(cursor)
        if snap is None:
            break
        seen.add(cursor)
        chain.append(snap)
        cursor = cast(int | None, snap.get("parent_snapshot_id"))
    chain.reverse()
    return chain


@dataclass(frozen=True)
class DataStreamReader:
    _session: Session
    _format: str = "parquet"
    _schema: pa.Schema | None = None
    _options: tuple[tuple[str, Any], ...] = ()

    def format(self, source: str) -> DataStreamReader:
        return replace(self, _format=_canonical_format(source, _SOURCE_FORMATS, "source"))

    def schema(self, schema: pa.Schema) -> DataStreamReader:
        if not isinstance(schema, pa.Schema):
            raise TypeError("schema expects a pyarrow.Schema")
        return replace(self, _schema=schema)

    def option(self, key: str, value: object) -> DataStreamReader:
        if not isinstance(key, str) or not key.strip():
            raise ValueError("Option key must be a nonempty string")
        opts = dict(self._options)
        opts[key.strip().lower()] = value
        return replace(self, _options=tuple(opts.items()))

    def options(self, **options: object) -> DataStreamReader:
        reader = self
        for key, value in options.items():
            reader = reader.option(key, value)
        return reader

    def load(
        self,
        path: _LocalPath | None = None,
        *,
        format: str | None = None,
        schema: pa.Schema | None = None,
        **options: object,
    ) -> DataFrame:
        reader = self.format(format) if format is not None else self
        if schema is not None:
            reader = reader.schema(schema)
        if options:
            reader = reader.options(**options)
        fmt = reader._format
        opts = dict(reader._options)
        if path is None and "path" in opts:
            path = cast(_LocalPath, opts["path"])
        return reader._create_stream(fmt, path, opts)

    def parquet(self, path: _LocalPath) -> DataFrame:
        return self.format("parquet").load(path)

    def json(self, path: _LocalPath) -> DataFrame:
        return self.format("json").load(path)

    ndjson = json

    def csv(self, path: _LocalPath) -> DataFrame:
        return self.format("csv").load(path)

    def arrow(self, path: _LocalPath) -> DataFrame:
        return self.format("arrow").load(path)

    def table(self, identifier: str) -> DataFrame:
        if not isinstance(identifier, str) or not identifier.strip():
            raise ValueError("table expects a nonempty Iceberg table identifier")
        return self.format("iceberg").load(identifier.strip())

    def _create_stream(self, fmt: str, path: _LocalPath | None, opts: dict[str, Any]) -> DataFrame:
        self._session._check_open()
        resolved_path: str | None = None
        if fmt == "rate":
            if self._schema is not None:
                raise ValueError("Rate streaming source does not accept a custom schema")
            if "rowspersecond" in opts:
                _parse_positive_float(opts["rowspersecond"], "rowsPerSecond")
            for k in ("rowsperbatch", "numrows"):
                if k in opts:
                    _parse_positive_int(opts[k], k)
            resolved_schema = _RATE_SCHEMA
        elif fmt == "iceberg":
            if not isinstance(path, str) or not path.strip():
                raise ValueError("Iceberg streaming source requires a table identifier")
            if self._schema is not None:
                raise ValueError("Iceberg streaming source schema is defined by the catalog table")
            resolved_path = path.strip()
            ref = str(opts.get("ref", "main"))
            if "startingsnapshotid" in opts or "start-snapshot-id" in opts:
                raw_start = opts.get("startingsnapshotid", opts.get("start-snapshot-id"))
                _parse_positive_int(raw_start, "startingSnapshotId")
            if "maxsnapshotspertrigger" in opts:
                _parse_positive_int(opts["maxsnapshotspertrigger"], "maxSnapshotsPerTrigger")
            resolved_schema = self._session.read.iceberg(resolved_path, ref=ref).schema
        elif fmt in _FILE_FORMATS:
            if path is None:
                raise ValueError(f"Streaming {fmt} source requires a directory path")
            directory = Path(path).expanduser().resolve()
            if directory.exists() and not directory.is_dir():
                raise NotADirectoryError(f"Streaming file source path must be a directory: {directory}")
            if "maxfilespertrigger" in opts:
                _parse_positive_int(opts["maxfilespertrigger"], "maxFilesPerTrigger")
            if "latestfirst" in opts:
                _parse_bool(opts["latestfirst"], "latestFirst")
            resolved_path = str(directory)
            if self._schema is not None:
                resolved_schema = _normalize_staged_schema(self._schema)
            else:
                if not directory.exists():
                    raise FileNotFoundError(f"Streaming source directory does not exist: {directory}")
                discovered = _discover_source_files(directory, fmt)
                if not discovered:
                    raise ValueError(
                        "Schema must be specified when creating a streaming source from an empty directory"
                    )
                first_path = discovered[0][1]
                if fmt == "parquet":
                    resolved_schema = self._session.read.parquet(first_path).schema
                elif fmt == "arrow":
                    resolved_schema = self._session.read.arrow(first_path).schema
                elif fmt == "json":
                    resolved_schema = self._session.read.json(first_path).schema
                else:
                    spark_mode = bool(opts.get("__spark_csv_defaults__", False))
                    resolved_schema = _read_csv_file(
                        self._session, first_path, schema=None, options=opts, spark_default_header=spark_mode
                    ).schema
        else:
            raise NotImplementedError(f"Unsupported streaming source format {fmt!r}")

        source_id = str(uuid4())
        empty_frame = self._session._stage(resolved_schema, [])
        spec = _StreamSourceSpec(
            source_id=source_id,
            format=fmt,
            path=resolved_path,
            schema=resolved_schema,
            options=opts,
            empty_plan=empty_frame._plan,
        )
        with self._session._lock:
            self._session._check_open()
            self._session._stream_sources[source_id] = spec
        return DataFrame(self._session, {"op": "streamSource", "sourceId": source_id})


@dataclass(frozen=True)
class _TriggerSpec:
    kind: Literal["availableNow", "once", "processingTime"]
    interval_seconds: float = 0.0


@dataclass(frozen=True)
class DataStreamWriter:
    _frame: DataFrame
    _format: str = "parquet"
    _output_mode: str = "append"
    _options: tuple[tuple[str, Any], ...] = ()
    _query_name: str | None = None
    _partition_by: tuple[str, ...] = ()
    _trigger: _TriggerSpec | None = None
    _foreach_batch: Callable[[DataFrame, int], object] | None = None
    _foreach_batch_wrapper: Callable[[DataFrame], Any] | None = None

    def format(self, source: str) -> DataStreamWriter:
        return replace(self, _format=_canonical_format(source, _SINK_FORMATS, "sink"))

    def outputMode(self, outputMode: str) -> DataStreamWriter:
        if not isinstance(outputMode, str):
            raise TypeError("outputMode must be a string")
        mode = outputMode.strip().lower()
        if mode not in ("append", "complete", "update"):
            raise ValueError(f"Unsupported outputMode {outputMode!r}; expected 'append', 'complete', or 'update'")
        return replace(self, _output_mode=mode)

    output_mode = outputMode

    def option(self, key: str, value: object) -> DataStreamWriter:
        if not isinstance(key, str) or not key.strip():
            raise ValueError("Option key must be a nonempty string")
        opts = dict(self._options)
        opts[key.strip().lower()] = value
        return replace(self, _options=tuple(opts.items()))

    def options(self, **options: object) -> DataStreamWriter:
        writer = self
        for key, value in options.items():
            writer = writer.option(key, value)
        return writer

    def queryName(self, queryName: str) -> DataStreamWriter:
        if not isinstance(queryName, str) or not queryName.strip():
            raise ValueError("queryName must be a nonempty string")
        return replace(self, _query_name=queryName.strip())

    query_name = queryName

    def partitionBy(self, *cols: str | Sequence[str]) -> DataStreamWriter:
        names: list[str] = []
        for item in cols:
            if isinstance(item, str):
                names.append(item)
            else:
                names.extend(item)
        if not names or any(not isinstance(c, str) or not c for c in names):
            raise ValueError("partitionBy requires one or more nonempty column names")
        if len(names) != len(set(names)):
            raise ValueError("partitionBy columns must be unique")
        return replace(self, _partition_by=tuple(names))

    partition_by = partitionBy

    def trigger(
        self,
        *,
        processingTime: str | int | float | None = None,
        once: bool | None = None,
        continuous: str | None = None,
        availableNow: bool | None = None,
    ) -> DataStreamWriter:
        if continuous is not None:
            raise NotImplementedError("Continuous trigger is not supported; use processingTime, once, or availableNow")
        specified = sum(
            1
            for flag in (
                processingTime is not None,
                bool(once),
                bool(availableNow),
            )
            if flag
        )
        if specified != 1:
            raise ValueError("Specify exactly one of processingTime, once=True, or availableNow=True")
        if availableNow:
            return replace(self, _trigger=_TriggerSpec("availableNow"))
        if once:
            return replace(self, _trigger=_TriggerSpec("once"))
        assert processingTime is not None
        return replace(self, _trigger=_TriggerSpec("processingTime", _parse_interval_seconds(processingTime)))

    def foreachBatch(self, func: Callable[[DataFrame, int], object]) -> DataStreamWriter:
        if not callable(func):
            raise TypeError("foreachBatch expects a callable taking (batch_df, batch_id)")
        return replace(self, _foreach_batch=func)

    foreach_batch = foreachBatch

    def start(
        self,
        path: _LocalPath | None = None,
        *,
        format: str | None = None,
        outputMode: str | None = None,
        partitionBy: str | Sequence[str] | None = None,
        queryName: str | None = None,
        **options: object,
    ) -> StreamingQuery:
        writer = self
        if format is not None:
            writer = writer.format(format)
        if outputMode is not None:
            writer = writer.outputMode(outputMode)
        if partitionBy is not None:
            writer = writer.partitionBy(partitionBy)
        if queryName is not None:
            writer = writer.queryName(queryName)
        if options:
            writer = writer.options(**options)
        opts = dict(writer._options)
        if path is not None:
            opts["path"] = str(Path(path).expanduser().resolve()) if writer._format != "iceberg" else str(path)
        return writer._launch(opts, sink_format=None)

    def toTable(
        self,
        tableName: str,
        *,
        format: str | None = None,
        outputMode: str | None = None,
        partitionBy: str | Sequence[str] | None = None,
        queryName: str | None = None,
        **options: object,
    ) -> StreamingQuery:
        if not isinstance(tableName, str) or not tableName.strip():
            raise ValueError("toTable expects a nonempty table identifier")
        writer = self.format(format if format is not None else "iceberg")
        if outputMode is not None:
            writer = writer.outputMode(outputMode)
        if partitionBy is not None:
            writer = writer.partitionBy(partitionBy)
        if queryName is not None:
            writer = writer.queryName(queryName)
        if options:
            writer = writer.options(**options)
        if writer._format != "iceberg":
            raise NotImplementedError("toTable currently supports only the 'iceberg' sink format")
        opts = dict(writer._options)
        opts["table"] = tableName.strip()
        return writer._launch(opts, sink_format="iceberg")

    to_table = toTable

    def _launch(self, opts: dict[str, Any], *, sink_format: str | None) -> StreamingQuery:
        session = self._frame._session
        session._check_open()
        source_id = validate_streaming_plan(self._frame._plan)
        with session._lock:
            spec = session._stream_sources.get(source_id)
        if spec is None:
            raise ValueError("Streaming source is no longer registered on this session")

        eff_sink = "foreachBatch" if self._foreach_batch is not None else (sink_format or self._format)
        if eff_sink == "memory":
            if not self._query_name:
                raise ValueError("queryName must be specified for the 'memory' streaming sink")
            sink_target = self._query_name
        elif eff_sink == "foreachBatch":
            sink_target = self._query_name or "foreachBatch"
        elif eff_sink == "iceberg":
            table_target = opts.get("table") or opts.get("path")
            if not isinstance(table_target, str) or not table_target.strip():
                raise ValueError("Iceberg streaming sink requires a table name via toTable(name) or start(name)")
            sink_target = table_target.strip()
            if self._output_mode == "update":
                raise ValueError("Output mode 'update' is supported only for memory and foreachBatch sinks")
        elif eff_sink in _FILE_FORMATS:
            raw_path = opts.get("path")
            if not isinstance(raw_path, (str, os.PathLike)) or not str(raw_path).strip():
                raise ValueError(f"Streaming {eff_sink} sink requires an output directory path")
            sink_target = str(Path(raw_path).expanduser().resolve())
            if self._output_mode == "update":
                raise ValueError("Output mode 'update' is supported only for memory and foreachBatch sinks")
        else:
            raise NotImplementedError(f"Unsupported streaming sink format {eff_sink!r}")

        raw_checkpoint = opts.get("checkpointlocation")
        ephemeral_checkpoint = False
        if raw_checkpoint is None or not str(raw_checkpoint).strip():
            if eff_sink in ("memory", "foreachBatch"):
                checkpoint_dir = Path(session._temp.name) / f"stream-ckpt-{uuid4().hex}"
                ephemeral_checkpoint = True
            else:
                raise ValueError("checkpointLocation must be specified via option('checkpointLocation', path)")
        else:
            checkpoint_dir = Path(str(raw_checkpoint)).expanduser().resolve()

        trigger = self._trigger if self._trigger is not None else _TriggerSpec("processingTime", 0.25)
        query = StreamingQuery(
            session=session,
            frame=self._frame,
            source_spec=spec,
            sink_format=eff_sink,
            sink_target=sink_target,
            output_mode=self._output_mode,
            options=opts,
            partition_by=self._partition_by,
            checkpoint_dir=checkpoint_dir,
            ephemeral_checkpoint=ephemeral_checkpoint,
            trigger=trigger,
            query_name=self._query_name,
            foreach_batch=self._foreach_batch,
            foreach_batch_wrapper=self._foreach_batch_wrapper,
        )
        query._start()
        return query


class StreamingQuery:
    """Handle to an active or completed checkpointed micro-batch streaming query."""

    def __init__(
        self,
        *,
        session: Session,
        frame: DataFrame,
        source_spec: _StreamSourceSpec,
        sink_format: str,
        sink_target: str,
        output_mode: str,
        options: dict[str, Any],
        partition_by: tuple[str, ...],
        checkpoint_dir: Path,
        ephemeral_checkpoint: bool,
        trigger: _TriggerSpec,
        query_name: str | None,
        foreach_batch: Callable[[DataFrame, int], object] | None,
        foreach_batch_wrapper: Callable[[DataFrame], Any] | None,
    ) -> None:
        self._session = session
        self._frame = frame
        self._source_spec = source_spec
        self._sink_format = sink_format
        self._sink_target = sink_target
        self._output_mode = output_mode
        self._options = options
        self._partition_by = partition_by
        self._checkpoint_dir = checkpoint_dir
        self._ephemeral_checkpoint = ephemeral_checkpoint
        self._trigger = trigger
        self._name = query_name
        self._foreach_batch = foreach_batch
        self._foreach_batch_wrapper = foreach_batch_wrapper

        self._run_id = str(uuid4())
        self._stream_id = ""
        self._lock_file: Any = None
        self._state_lock = threading.RLock()
        self._batch_lock = threading.RLock()
        self._stop_event = threading.Event()
        self._terminated_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._is_active = False
        self._is_trigger_active = False
        self._is_data_available = False
        self._status_message = "Initializing"
        self._exception: BaseException | None = None
        self._progress: deque[dict[str, Any]] = deque(maxlen=100)

        self._last_committed_batch = -1
        self._committed_files: set[str] = set()
        self._last_iceberg_snapshot: int | None = None
        self._source_iceberg_uuid: str | None = None
        self._rate_next_value = 0
        self._memory_table: pa.Table | None = None
        self._state_paths: list[Path] = []

    @property
    def id(self) -> str:
        return self._stream_id

    @property
    def runId(self) -> str:
        return self._run_id

    @property
    def name(self) -> str | None:
        return self._name

    @property
    def isActive(self) -> bool:
        with self._state_lock:
            return self._is_active

    @property
    def status(self) -> dict[str, Any]:
        with self._state_lock:
            return {
                "message": self._status_message,
                "isDataAvailable": self._is_data_available,
                "isTriggerActive": self._is_trigger_active,
            }

    @property
    def lastProgress(self) -> dict[str, Any] | None:
        with self._state_lock:
            return dict(self._progress[-1]) if self._progress else None

    @property
    def recentProgress(self) -> list[dict[str, Any]]:
        with self._state_lock:
            return [dict(item) for item in self._progress]

    def exception(self) -> BaseException | None:
        with self._state_lock:
            return self._exception

    def _start(self) -> None:
        self._init_checkpoint()
        manager = self._session.streams
        manager._register(self)
        with self._state_lock:
            self._is_active = True
            self._status_message = "Waiting for data to arrive"
        if self._trigger.kind in ("once", "availableNow"):
            try:
                self._run_synchronous_trigger()
            except BaseException as exc:
                with self._state_lock:
                    self._exception = exc
                    self._status_message = f"Terminated with exception: {exc}"
                self._finish(manager)
                raise
            else:
                with self._state_lock:
                    self._status_message = "Stopped"
                self._finish(manager)
        else:
            thread = threading.Thread(
                target=self._background_loop,
                name=f"repark-stream-{self._stream_id[:8]}",
                daemon=True,
            )
            self._thread = thread
            thread.start()

    def _finish(self, manager: StreamingQueryManager) -> None:
        with self._state_lock:
            self._is_active = False
            self._is_trigger_active = False
            self._is_data_available = False
        self._release_checkpoint_lock()
        self._terminated_event.set()
        manager._mark_terminated(self)

    def _acquire_checkpoint_lock(self) -> None:
        durable_mkdir(self._checkpoint_dir)
        lock_path = self._checkpoint_dir / ".lock"
        handle = lock_path.open("a+b")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise RuntimeError(
                    f"Checkpoint directory is already locked by an active query: {self._checkpoint_dir}"
                ) from exc
            raise
        self._lock_file = handle

    def _release_checkpoint_lock(self) -> None:
        handle = self._lock_file
        self._lock_file = None
        if handle is not None:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            finally:
                handle.close()

    def _expected_metadata(self) -> dict[str, Any]:
        source_meta: dict[str, Any] = {
            "format": self._source_spec.format,
            "path": self._source_spec.path,
        }
        if self._source_spec.format == "iceberg":
            source_meta["ref"] = str(self._source_spec.options.get("ref", "main"))
        return {
            "version": 1,
            "source": source_meta,
            "sink": {
                "format": self._sink_format,
                "target": self._sink_target,
                "partitionBy": list(self._partition_by),
            },
            "outputMode": self._output_mode,
        }

    def _init_checkpoint(self) -> None:
        self._acquire_checkpoint_lock()
        try:
            offsets_dir = self._checkpoint_dir / "offsets"
            commits_dir = self._checkpoint_dir / "commits"
            state_dir = self._checkpoint_dir / "state"
            durable_mkdir(offsets_dir)
            durable_mkdir(commits_dir)
            if self._output_mode == "complete":
                durable_mkdir(state_dir)
            _clean_pending_files(self._checkpoint_dir)
            _clean_pending_files(offsets_dir)
            _clean_pending_files(commits_dir)
            if state_dir.is_dir():
                _clean_pending_files(state_dir)

            meta_path = self._checkpoint_dir / "metadata.json"
            expected = self._expected_metadata()
            if meta_path.exists():
                saved = _load_signed_document(meta_path, "metadata")
                saved_id = saved.get("id")
                if not isinstance(saved_id, str) or str(UUID(saved_id)) != saved_id:
                    raise ValueError("Corrupt streaming checkpoint metadata: invalid stream UUID")
                comparable = {k: v for k, v in saved.items() if k != "id"}
                if comparable != expected:
                    raise ValueError(
                        f"Streaming checkpoint metadata mismatch: expected {expected!r}, found {comparable!r}"
                    )
                self._stream_id = saved_id
            else:
                self._stream_id = str(uuid4())
                _replace_json(meta_path, _signed_document({"id": self._stream_id, **expected}))

            self._load_checkpoint_logs(offsets_dir, commits_dir, state_dir)
        except BaseException:
            self._release_checkpoint_lock()
            raise

    def _batch_file(self, subdir: str, batch_id: int) -> Path:
        return self._checkpoint_dir / subdir / f"{batch_id:020d}.json"

    def _state_file(self, batch_id: int) -> Path:
        return self._checkpoint_dir / "state" / f"batch_{batch_id:020d}.arrows"

    def _parse_batch_ids(self, directory: Path) -> list[int]:
        ids: list[int] = []
        for entry in sorted(directory.iterdir()):
            if entry.name.startswith("."):
                continue
            if entry.suffix != ".json" or not entry.stem.isdigit():
                raise ValueError(f"Unexpected entry in streaming checkpoint {directory.name}: {entry.name}")
            ids.append(int(entry.stem))
        return ids

    def _load_checkpoint_logs(self, offsets_dir: Path, commits_dir: Path, state_dir: Path) -> None:
        offset_ids = self._parse_batch_ids(offsets_dir)
        commit_ids = self._parse_batch_ids(commits_dir)
        if offset_ids != list(range(len(offset_ids))):
            raise ValueError("Corrupt streaming checkpoint: non-contiguous offset log")
        if commit_ids != list(range(len(commit_ids))):
            raise ValueError("Corrupt streaming checkpoint: non-contiguous commit log")
        if len(commit_ids) > len(offset_ids):
            raise ValueError("Corrupt streaming checkpoint: commit log ahead of offset log")
        if len(offset_ids) - len(commit_ids) > 1:
            raise ValueError("Corrupt streaming checkpoint: multiple uncommitted offsets")

        for batch_id in commit_ids:
            offset_doc = _load_signed_document(self._batch_file("offsets", batch_id), f"offset {batch_id}")
            commit_doc = _load_signed_document(self._batch_file("commits", batch_id), f"commit {batch_id}")
            if offset_doc.get("batchId") != batch_id or commit_doc.get("batchId") != batch_id:
                raise ValueError(f"Corrupt streaming checkpoint: batchId mismatch at {batch_id}")
            if offset_doc.get("commitId") != commit_doc.get("commitId"):
                raise ValueError(f"Corrupt streaming checkpoint: commitId mismatch at {batch_id}")
            self._apply_committed_offset(batch_id, offset_doc, state_dir)

        self._last_committed_batch = len(commit_ids) - 1
        if self._source_spec.format == "iceberg" and self._last_committed_batch < 0:
            raw_start = self._source_spec.options.get(
                "startingsnapshotid", self._source_spec.options.get("start-snapshot-id")
            )
            if raw_start is not None:
                self._last_iceberg_snapshot = _parse_positive_int(raw_start, "startingSnapshotId")

        if len(offset_ids) == len(commit_ids) + 1:
            pending_id = offset_ids[-1]
            self._recover_pending_batch(pending_id, state_dir)

    def _apply_committed_offset(self, batch_id: int, offset_doc: dict[str, Any], state_dir: Path) -> None:
        source_offset = cast(dict[str, Any], offset_doc["sourceOffset"])
        kind = source_offset["kind"]
        if kind == "files":
            for entry in source_offset["files"]:
                self._committed_files.add(str(entry["path"]))
        elif kind == "iceberg":
            self._source_iceberg_uuid = str(source_offset["tableUuid"])
            self._last_iceberg_snapshot = int(source_offset["endSnapshotId"])
        elif kind == "rate":
            self._rate_next_value = int(source_offset["endValue"])
        if self._output_mode == "complete":
            state_info = offset_doc.get("state")
            if not isinstance(state_info, dict):
                raise ValueError(f"Corrupt streaming checkpoint: missing state entry for batch {batch_id}")
            state_path = state_dir / str(state_info["file"])
            if not state_path.is_file() or digest(state_path) != state_info["sha256"]:
                raise ValueError(f"Corrupt streaming checkpoint: invalid state file for batch {batch_id}")
            if arrow_rows(state_path, lambda: None) != state_info["rows"]:
                raise ValueError(f"Corrupt streaming checkpoint: state row count mismatch at batch {batch_id}")
            self._state_paths.append(state_path)

    def _recover_pending_batch(self, batch_id: int, state_dir: Path) -> None:
        offset_doc = _load_signed_document(self._batch_file("offsets", batch_id), f"offset {batch_id}")
        if offset_doc.get("batchId") != batch_id:
            raise ValueError(f"Corrupt streaming checkpoint: batchId mismatch at pending offset {batch_id}")
        expected_commit_id = str(uuid5(UUID(self._stream_id), f"batch-{batch_id}"))
        if offset_doc.get("commitId") != expected_commit_id:
            raise ValueError(f"Corrupt streaming checkpoint: invalid commitId at pending offset {batch_id}")

        start_ts = time.perf_counter()
        if self._sink_format == "iceberg":
            recovered = self._try_reconcile_iceberg_sink(offset_doc, expected_commit_id)
            if recovered is not None:
                input_rows = int(offset_doc.get("numInputRows", recovered.rows))
                self._commit_batch(
                    batch_id,
                    offset_doc,
                    num_input_rows=input_rows,
                    num_output_rows=recovered.rows,
                    sink_receipt={
                        "tableUuid": recovered.table_uuid,
                        "snapshotId": recovered.snapshot_id,
                        "status": recovered.status,
                        "reconciled": True,
                    },
                    elapsed_ms=(time.perf_counter() - start_ts) * 1000.0,
                    state_dir=state_dir,
                )
                return

        self._execute_and_commit_offset(batch_id, offset_doc, start_ts=start_ts, recovering=True)

    def _try_reconcile_iceberg_sink(self, offset_doc: dict[str, Any], commit_id: str) -> WriteReceipt | None:
        from .iceberg._dotnet_receipts import _MissingReceipt
        from .iceberg._types import IcebergConflict, WriteReceipt

        catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
        target_info = cast(dict[str, Any], offset_doc.get("target", {}))
        try:
            receipt = catalog._reconcile(parts, commit_id, None)
        except _MissingReceipt:
            return None
        except KeyError:
            if target_info.get("mode") == "create":
                return None
            raise
        except _transport.QueryError as exc:
            if target_info.get("mode") == "create" and exc.code in ("not_found", "invalid_query"):
                return None
            raise
        if not isinstance(receipt, WriteReceipt):
            raise IcebergConflict("Recovered Iceberg receipt is not a data write receipt")
        expected_uuid = target_info.get("tableUuid")
        if expected_uuid is not None and receipt.table_uuid != expected_uuid:
            raise IcebergConflict("Recovered Iceberg receipt belongs to a different table")
        return receipt

    def _run_synchronous_trigger(self) -> None:
        available_files: set[str] | None = None
        available_iceberg_end: int | None = None
        if self._trigger.kind == "availableNow":
            if self._source_spec.format in _FILE_FORMATS:
                assert self._source_spec.path is not None
                available_files = {
                    rel for rel, _ in _discover_source_files(Path(self._source_spec.path), self._source_spec.format)
                }
            elif self._source_spec.format == "iceberg":
                assert self._source_spec.path is not None
                catalog, parts = _resolve_iceberg_table(self._session, self._source_spec.path)
                ref = str(self._source_spec.options.get("ref", "main"))
                _, available_iceberg_end = _iceberg_ref_head(catalog, parts, ref)

        batches_run = 0
        while not self._stop_event.is_set():
            ran = self._run_one_batch(
                available_files=available_files,
                available_iceberg_end=available_iceberg_end,
            )
            if not ran:
                break
            batches_run += 1
            if self._trigger.kind == "once":
                break
            if self._source_spec.format == "rate":
                break

    def _background_loop(self) -> None:
        manager = self._session.streams
        try:
            while not self._stop_event.is_set():
                if self._session._closed:
                    break
                tick_start = time.perf_counter()
                self._run_one_batch()
                elapsed = time.perf_counter() - tick_start
                wait_s = max(0.0, self._trigger.interval_seconds - elapsed)
                if wait_s > 0:
                    self._stop_event.wait(wait_s)
                else:
                    self._stop_event.wait(0.005)
        except BaseException as exc:
            with self._state_lock:
                self._exception = exc
                self._status_message = f"Terminated with exception: {exc}"
        else:
            with self._state_lock:
                self._status_message = "Stopped"
        finally:
            self._finish(manager)

    def _plan_next_source_offset(
        self,
        *,
        available_files: set[str] | None = None,
        available_iceberg_end: int | None = None,
    ) -> dict[str, Any] | None:
        fmt = self._source_spec.format
        opts = self._source_spec.options
        if fmt in _FILE_FORMATS:
            assert self._source_spec.path is not None
            directory = Path(self._source_spec.path)
            discovered = _discover_source_files(directory, fmt)
            unseen = [
                (rel, path)
                for rel, path in discovered
                if rel not in self._committed_files and (available_files is None or rel in available_files)
            ]
            if not unseen:
                return None
            if _parse_bool(opts.get("latestfirst", False), "latestFirst"):
                unseen.sort(key=lambda item: (item[1].stat().st_mtime_ns, item[0]), reverse=True)
            if "maxfilespertrigger" in opts:
                limit = _parse_positive_int(opts["maxfilespertrigger"], "maxFilesPerTrigger")
                unseen = unseen[:limit]
            entries = []
            for rel, path in unseen:
                st = path.stat()
                entries.append(
                    {
                        "path": rel,
                        "size": st.st_size,
                        "mtimeNs": st.st_mtime_ns,
                        "sha256": digest(path),
                    }
                )
            return {"kind": "files", "files": entries}

        if fmt == "iceberg":
            from .iceberg._types import IcebergConflict

            assert self._source_spec.path is not None
            ref = str(opts.get("ref", "main"))
            catalog, parts = _resolve_iceberg_table(self._session, self._source_spec.path)
            table_uuid, current_head = _iceberg_ref_head(catalog, parts, ref)
            if self._source_iceberg_uuid is not None and self._source_iceberg_uuid != table_uuid:
                raise IcebergConflict("Streaming Iceberg source table UUID changed")
            head = available_iceberg_end if available_iceberg_end is not None else current_head
            if head is None:
                return None
            if self._last_iceberg_snapshot == head:
                return None
            chain = _iceberg_lineage(catalog, parts, head)
            if not chain:
                return None
            max_snaps = (
                _parse_positive_int(opts["maxsnapshotspertrigger"], "maxSnapshotsPerTrigger")
                if "maxsnapshotspertrigger" in opts
                else None
            )
            if self._last_iceberg_snapshot is None:
                if max_snaps is None:
                    target_snap = head
                else:
                    target_snap = int(chain[min(max_snaps, len(chain)) - 1]["snapshot_id"])
                return {
                    "kind": "iceberg",
                    "tableUuid": table_uuid,
                    "ref": ref,
                    "startSnapshotId": None,
                    "endSnapshotId": target_snap,
                }
            anchor_idx: int | None = None
            for idx, snap in enumerate(chain):
                if int(snap["snapshot_id"]) == self._last_iceberg_snapshot:
                    anchor_idx = idx
                    break
            if anchor_idx is None:
                raise IcebergConflict(
                    f"Streaming Iceberg source snapshot {self._last_iceberg_snapshot} is no longer in {ref!r} lineage"
                )
            pending = chain[anchor_idx + 1 :]
            if not pending:
                return None
            selected = pending[:max_snaps] if max_snaps is not None else pending
            for snap in selected:
                op = snap.get("operation")
                if op is not None and str(op).lower() != "append":
                    raise IcebergConflict(
                        f"Streaming Iceberg source does not support non-append snapshot {snap['snapshot_id']} ({op})"
                    )
            return {
                "kind": "iceberg",
                "tableUuid": table_uuid,
                "ref": ref,
                "startSnapshotId": self._last_iceberg_snapshot,
                "endSnapshotId": int(selected[-1]["snapshot_id"]),
            }

        if fmt == "rate":
            if "rowsperbatch" in opts:
                count = _parse_positive_int(opts["rowsperbatch"], "rowsPerBatch")
            elif "numrows" in opts:
                count = _parse_positive_int(opts["numrows"], "numRows")
            else:
                rps = _parse_positive_float(opts.get("rowspersecond", 1), "rowsPerSecond")
                interval = self._trigger.interval_seconds if self._trigger.kind == "processingTime" else 1.0
                count = max(1, int(round(rps * max(interval, 0.1))))
            start_val = self._rate_next_value
            end_val = start_val + count
            return {
                "kind": "rate",
                "startValue": start_val,
                "endValue": end_val,
                "timestampUs": int(datetime.now(timezone.utc).timestamp() * 1_000_000),
            }

        raise NotImplementedError(f"Unsupported streaming source format {fmt!r}")

    def _build_source_frame(self, source_offset: dict[str, Any]) -> DataFrame:
        kind = source_offset["kind"]
        if kind == "files":
            assert self._source_spec.path is not None
            base_dir = Path(self._source_spec.path)
            frames = [
                _read_single_source_file(self._session, base_dir / str(entry["path"]), self._source_spec)
                for entry in source_offset["files"]
            ]
            return _balanced_union(frames)
        if kind == "iceberg":
            assert self._source_spec.path is not None
            start_snap = source_offset["startSnapshotId"]
            end_snap = int(source_offset["endSnapshotId"])
            ref = str(source_offset["ref"])
            if start_snap is None:
                return self._session.read.iceberg(self._source_spec.path, snapshot_id=end_snap)
            return self._session.read.iceberg_appends(
                self._source_spec.path,
                table_uuid=str(source_offset["tableUuid"]),
                after_snapshot_id=int(start_snap),
                through_snapshot_id=end_snap,
                ref=ref,
            )
        if kind == "rate":
            start_val = int(source_offset["startValue"])
            end_val = int(source_offset["endValue"])
            ts_us = int(source_offset["timestampUs"])
            count = end_val - start_val
            ts_arr = pa.array([ts_us + i for i in range(count)], type=pa.timestamp("us", tz="UTC"))
            val_arr = pa.array(range(start_val, end_val), type=pa.int64())
            return self._session.createDataFrame(pa.table({"timestamp": ts_arr, "value": val_arr}, schema=_RATE_SCHEMA))
        raise ValueError(f"Unknown source offset kind {kind!r}")

    def _prepare_target_info(self) -> dict[str, Any]:
        if self._sink_format != "iceberg":
            return {"format": self._sink_format, "target": self._sink_target}
        catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
        if not catalog.table_exists(parts):
            return {
                "format": "iceberg",
                "target": self._sink_target,
                "mode": "create",
                "tableUuid": None,
                "expectedSnapshotId": None,
            }
        head = catalog.inspect(parts)
        return {
            "format": "iceberg",
            "target": self._sink_target,
            "mode": "append" if self._output_mode == "append" else "overwrite",
            "tableUuid": head["uuid"],
            "expectedSnapshotId": head["snapshot_id"],
        }

    def _run_one_batch(
        self,
        *,
        available_files: set[str] | None = None,
        available_iceberg_end: int | None = None,
    ) -> bool:
        with self._batch_lock:
            with self._state_lock:
                self._is_trigger_active = True
                self._status_message = "Checking for new data"
            try:
                source_offset = self._plan_next_source_offset(
                    available_files=available_files,
                    available_iceberg_end=available_iceberg_end,
                )
                if source_offset is None:
                    with self._state_lock:
                        self._is_data_available = False
                        self._status_message = "Waiting for data to arrive"
                    return False

                start_ts = time.perf_counter()
                with self._state_lock:
                    self._is_data_available = True
                    self._status_message = "Processing new data"

                batch_id = self._last_committed_batch + 1
                commit_id = str(uuid5(UUID(self._stream_id), f"batch-{batch_id}"))
                target_info = self._prepare_target_info()
                offset_doc: dict[str, Any] = {
                    "batchId": batch_id,
                    "commitId": commit_id,
                    "sourceOffset": source_offset,
                    "target": target_info,
                }
                if self._output_mode == "complete":
                    state_path = self._state_file(batch_id)
                    raw_frame = self._build_source_frame(source_offset)
                    input_rows, state_sha = _write_arrow_state_file(state_path, raw_frame)
                    offset_doc["state"] = {"file": state_path.name, "rows": input_rows, "sha256": state_sha}
                    offset_doc["numInputRows"] = input_rows

                # Write-ahead offset log is durably committed before any sink write runs.
                _replace_json(self._batch_file("offsets", batch_id), _signed_document(offset_doc))
                self._execute_and_commit_offset(batch_id, offset_doc, start_ts=start_ts, recovering=False)
                return True
            finally:
                with self._state_lock:
                    self._is_trigger_active = False

    def _execute_and_commit_offset(
        self,
        batch_id: int,
        offset_doc: dict[str, Any],
        *,
        start_ts: float,
        recovering: bool,
    ) -> None:
        source_offset = cast(dict[str, Any], offset_doc["sourceOffset"])
        commit_id = str(offset_doc["commitId"])
        state_dir = self._checkpoint_dir / "state"

        if self._output_mode == "complete":
            state_info = cast(dict[str, Any], offset_doc["state"])
            current_state_path = state_dir / str(state_info["file"])
            if not current_state_path.is_file() or digest(current_state_path) != state_info["sha256"]:
                raise ValueError(f"Corrupt streaming checkpoint state for batch {batch_id}")
            all_paths = [*self._state_paths, current_state_path]
            batch_source_frame = _balanced_union([self._session.read.arrow(p) for p in all_paths])
            num_input_rows = int(state_info["rows"])
        else:
            batch_source_frame = self._build_source_frame(source_offset)
            num_input_rows = -1

        concrete_plan = substitute_stream_source(
            self._frame._plan, {self._source_spec.source_id: batch_source_frame._plan}
        )
        batch_result_frame = DataFrame(self._session, concrete_plan)

        num_output_rows, sink_receipt = self._write_sink(
            batch_result_frame,
            batch_id=batch_id,
            commit_id=commit_id,
            target_info=cast(dict[str, Any], offset_doc.get("target", {})),
            recovering=recovering,
        )
        if num_input_rows < 0:
            num_input_rows = num_output_rows

        self._commit_batch(
            batch_id,
            offset_doc,
            num_input_rows=num_input_rows,
            num_output_rows=num_output_rows,
            sink_receipt=sink_receipt,
            elapsed_ms=(time.perf_counter() - start_ts) * 1000.0,
            state_dir=state_dir,
        )

    def _write_sink(
        self,
        result_frame: DataFrame,
        *,
        batch_id: int,
        commit_id: str,
        target_info: dict[str, Any],
        recovering: bool,
    ) -> tuple[int, dict[str, Any]]:
        if self._sink_format == "foreachBatch":
            assert self._foreach_batch is not None
            wrapped = (
                self._foreach_batch_wrapper(result_frame) if self._foreach_batch_wrapper is not None else result_frame
            )
            self._foreach_batch(wrapped, batch_id)
            return 0, {"kind": "foreachBatch"}

        if self._sink_format == "memory":
            assert self._name is not None
            table = result_frame.toArrow()
            rows = table.num_rows
            with self._session._lock:
                if self._output_mode == "append" and self._memory_table is not None:
                    self._memory_table = pa.concat_tables([self._memory_table, table])
                else:
                    self._memory_table = table
                materialized = self._session.createDataFrame(self._memory_table)
                self._session._register_view(self._name, materialized)
            return rows, {"kind": "memory", "view": self._name, "totalRows": self._memory_table.num_rows}

        if self._sink_format == "iceberg":
            from .iceberg._types import IcebergConflict
            from .spark.sql._partition import _partition_fields

            catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
            write_mode = str(target_info["mode"])
            expected_uuid = target_info.get("tableUuid")
            expected_snap = target_info.get("expectedSnapshotId")
            if recovering and write_mode != "create":
                head = catalog.inspect(parts)
                if head["uuid"] != expected_uuid or head["snapshot_id"] != expected_snap:
                    raise IcebergConflict("Streaming Iceberg target advanced outside this stream before recovery")
            initial_partition = (
                _partition_fields(tuple((c, "identity") for c in self._partition_by))
                if self._partition_by and write_mode == "create"
                else None
            )
            fmt_ver = _parse_positive_int(
                self._options.get("format-version", self._options.get("formatversion", 2)), "format-version"
            )
            branch = str(self._options["branch"]) if "branch" in self._options else None
            receipt = catalog._write(
                result_frame,
                parts,
                mode=write_mode,
                commit_id=commit_id,
                expected_snapshot_id=expected_snap,
                expected_table_uuid=expected_uuid,
                require_expected_snapshot=write_mode != "create",
                initial_partition=initial_partition,
                format_version=fmt_ver,
                branch=branch,
            )
            return receipt.rows, {
                "kind": "iceberg",
                "tableUuid": receipt.table_uuid,
                "snapshotId": receipt.snapshot_id,
                "status": receipt.status,
            }

        if self._sink_format in _FILE_FORMATS:
            target_dir = Path(self._sink_target)
            durable_mkdir(target_dir)
            _clean_pending_files(target_dir)
            ext = _OUTPUT_EXTENSIONS[self._sink_format]
            part_name = f"part-{batch_id:08d}-{commit_id}.{ext}"
            part_path = target_dir / part_name
            rows = _write_sink_file(result_frame, part_path, self._sink_format, self._options)
            if self._output_mode == "append" and rows == 0 and batch_id > 0:
                part_path.unlink(missing_ok=True)
                sync_dir(target_dir)
                return 0, {"kind": self._sink_format, "file": None}
            if self._output_mode == "complete":
                for existing in target_dir.glob(f"part-*.{ext}"):
                    if existing.name != part_name:
                        existing.unlink(missing_ok=True)
                sync_dir(target_dir)
            return rows, {"kind": self._sink_format, "file": part_name}

        raise NotImplementedError(f"Unsupported streaming sink format {self._sink_format!r}")

    def _commit_batch(
        self,
        batch_id: int,
        offset_doc: dict[str, Any],
        *,
        num_input_rows: int,
        num_output_rows: int,
        sink_receipt: dict[str, Any],
        elapsed_ms: float,
        state_dir: Path,
    ) -> None:
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        commit_doc = {
            "batchId": batch_id,
            "commitId": offset_doc["commitId"],
            "numInputRows": num_input_rows,
            "numOutputRows": num_output_rows,
            "sinkReceipt": sink_receipt,
            "timestampMs": now_ms,
        }
        _replace_json(self._batch_file("commits", batch_id), _signed_document(commit_doc))
        self._apply_committed_offset(batch_id, offset_doc, state_dir)
        self._last_committed_batch = batch_id
        progress = {
            "id": self._stream_id,
            "runId": self._run_id,
            "name": self._name,
            "timestamp": datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).isoformat(),
            "batchId": batch_id,
            "numInputRows": num_input_rows,
            "numOutputRows": num_output_rows,
            "durationMs": {"triggerExecution": round(elapsed_ms, 3)},
            "sources": [{"format": self._source_spec.format, "offset": offset_doc["sourceOffset"]}],
            "sink": {"format": self._sink_format, "target": self._sink_target, "receipt": sink_receipt},
        }
        with self._state_lock:
            self._progress.append(progress)

    def processAllAvailable(self) -> None:
        """Synchronously drain all data currently available for this query."""
        if self._exception is not None:
            raise self._exception
        if not self.isActive:
            return
        available_files: set[str] | None = None
        available_iceberg_end: int | None = None
        if self._source_spec.format in _FILE_FORMATS:
            assert self._source_spec.path is not None
            available_files = {
                rel for rel, _ in _discover_source_files(Path(self._source_spec.path), self._source_spec.format)
            }
        elif self._source_spec.format == "iceberg":
            assert self._source_spec.path is not None
            catalog, parts = _resolve_iceberg_table(self._session, self._source_spec.path)
            ref = str(self._source_spec.options.get("ref", "main"))
            _, available_iceberg_end = _iceberg_ref_head(catalog, parts, ref)
        while self.isActive and not self._stop_event.is_set():
            ran = self._run_one_batch(
                available_files=available_files,
                available_iceberg_end=available_iceberg_end,
            )
            if not ran or self._source_spec.format == "rate":
                break
        if self._exception is not None:
            raise self._exception

    def awaitTermination(self, timeout: float | None = None) -> bool | None:
        """Wait until this query terminates, re-raising any failure encountered."""
        if timeout is not None:
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0:
                raise ValueError("timeout must be a nonnegative number or None")
            terminated = self._terminated_event.wait(float(timeout))
            if terminated and self._exception is not None:
                raise self._exception
            return terminated
        self._terminated_event.wait()
        if self._exception is not None:
            raise self._exception
        return None

    def stop(self) -> None:
        """Stop this streaming query and wait for its background worker to exit."""
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=30.0)
        self._terminated_event.wait(timeout=5.0)
        self._release_checkpoint_lock()


class StreamingQueryManager:
    """Tracks active and recently terminated streaming queries for one session."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._active: dict[str, StreamingQuery] = {}
        self._terminated: list[StreamingQuery] = []
        self._any_terminated = threading.Condition(self._lock)

    def _register(self, query: StreamingQuery) -> None:
        with self._lock:
            self._active[query.id] = query

    def _mark_terminated(self, query: StreamingQuery) -> None:
        with self._any_terminated:
            self._active.pop(query.id, None)
            self._terminated.append(query)
            self._any_terminated.notify_all()

    @property
    def active(self) -> list[StreamingQuery]:
        with self._lock:
            return list(self._active.values())

    def get(self, id: str) -> StreamingQuery | None:
        with self._lock:
            return self._active.get(id)

    def awaitAnyTermination(self, timeout: float | None = None) -> bool | None:
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0):
            raise ValueError("timeout must be a nonnegative number or None")
        with self._any_terminated:
            if not self._terminated:
                if timeout is None:
                    while not self._terminated:
                        self._any_terminated.wait()
                else:
                    deadline = time.monotonic() + float(timeout)
                    while not self._terminated:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return False
                        self._any_terminated.wait(remaining)
            for query in self._terminated:
                exc = query.exception()
                if exc is not None:
                    raise exc
            return True if timeout is not None else None

    def resetTerminated(self) -> None:
        with self._lock:
            self._terminated.clear()

    def _stop_all(self) -> None:
        with self._lock:
            running = list(self._active.values())
        for query in running:
            query.stop()


__all__ = [
    "DataStreamReader",
    "DataStreamWriter",
    "StreamingQuery",
    "StreamingQueryManager",
]
