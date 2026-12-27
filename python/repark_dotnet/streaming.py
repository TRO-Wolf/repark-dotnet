"""Structured Streaming micro-batch sources, checkpointed sinks, and query lifecycle."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import math
import os
import re
import shutil
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast
from uuid import UUID, uuid4, uuid5

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq

from . import _transport
from ._env import env_get as _env_get
from ._fs import sync_directory
from ._job_checkpoint import arrow_rows, digest, durable_mkdir, encoded, private_json, sync_dir
from ._streaming_state import (
    StatefulAggPlan,
    StatefulDedupPlan,
    WatermarkSpec,
    _apply_post_agg_ops,
    build_merge_clause,
    can_observe_watermark_inline,
    compute_max_event_time_us,
    execute_algebraic_stateful_batch,
    execute_native_streaming_dedup_step,
    execute_native_streaming_state_step,
    execute_raw_stateful_batch,
    extract_stateful_agg,
    extract_stateful_dedup,
    extract_watermark,
    filter_windowed_pre_agg,
    plan_has_aggregate,
    plan_has_dedup,
    pre_watermark_plan,
    refresh_static_iceberg_plan,
    replace_watermark,
    stage_and_count,
    substitute_watermark,
)
from .dataframe import DataFrame, _balanced_union
from .storage import _cast_batch_to_schema, _normalize_staged_schema, _open_ndjson_writer

if TYPE_CHECKING:
    from .iceberg._dotnet import NativeCatalog
    from .iceberg._types import WriteReceipt
    from .session import Session

_LocalPath = str | os.PathLike[str]


class _UnsetType:
    pass


_UNSET = _UnsetType()
_STATE_COMPACT_THRESHOLD = 16
_SOURCE_FORMATS = frozenset({"parquet", "json", "ndjson", "csv", "arrow", "iceberg", "rate"})
_SINK_FORMATS = frozenset({"parquet", "json", "ndjson", "csv", "arrow", "iceberg", "memory"})
_FILE_FORMATS = frozenset({"parquet", "json", "csv", "arrow"})
_ALLOWED_SOURCE_OPTIONS: dict[str, frozenset[str]] = {
    "parquet": frozenset({"path", "maxfilespertrigger", "latestfirst"}),
    "arrow": frozenset({"path", "maxfilespertrigger", "latestfirst"}),
    "json": frozenset({"path", "maxfilespertrigger", "latestfirst"}),
    "csv": frozenset({"path", "maxfilespertrigger", "latestfirst", "header", "sep", "delimiter", "inferschema"}),
    "iceberg": frozenset(
        {
            "path",
            "ref",
            "startingsnapshotid",
            "start-snapshot-id",
            "startingtimestamp",
            "starting-timestamp",
            "maxsnapshotspertrigger",
            "maxbytespertrigger",
            "max-bytes-per-trigger",
            "skipdeletesnapshots",
            "skip-delete-snapshots",
            "skipoverwritesnapshots",
            "skip-overwrite-snapshots",
        }
    ),
    "rate": frozenset({"rowspersecond", "rowsperbatch", "numrows"}),
}
_ALLOWED_SINK_OPTIONS: dict[str, frozenset[str]] = {
    "parquet": frozenset({"path", "checkpointlocation"}),
    "arrow": frozenset({"path", "checkpointlocation"}),
    "json": frozenset({"path", "checkpointlocation"}),
    "csv": frozenset({"path", "checkpointlocation", "header", "sep", "delimiter"}),
    "iceberg": frozenset(
        {"table", "path", "checkpointlocation", "format-version", "formatversion", "branch", "mergekeys"}
    ),
    "memory": frozenset({"checkpointlocation"}),
    "foreachBatch": frozenset({"path", "checkpointlocation"}),
}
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
    spark_csv_defaults: bool = False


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
        for key in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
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


def _inline_parsed_sql(node: object, views: Mapping[str, Mapping[str, Any]]) -> object:
    if isinstance(node, list):
        return [_inline_parsed_sql(item, views) for item in node]
    if not isinstance(node, Mapping):
        return node
    if node.get("op") == "table":
        ident = node.get("identifier")
        if isinstance(ident, list) and len(ident) == 1 and isinstance(ident[0], str) and ident[0] in views:
            return views[ident[0]]
    return {k: _inline_parsed_sql(v, views) for k, v in node.items()}


def validate_streaming_plan(plan: Mapping[str, Any], session: Session | None = None) -> str:
    """Validate that a plan has exactly one streaming source and only streaming-safe binary operators."""
    ids: set[str] = set()
    memo: dict[int, bool] = {}

    def walk_expr(node: object) -> bool:
        if isinstance(node, list):
            return any(walk_expr(item) for item in node)
        if not isinstance(node, Mapping):
            return False
        if "op" in node and node["op"] in (
            "scan",
            "parquet",
            "snapshot",
            "iceberg",
            "streamSource",
            "project",
            "filter",
            "join",
            "sqlJoin",
            "cross_join",
            "crossJoin",
            "union",
            "intersect",
            "except",
            "aggregate",
            "sql",
            "correlatedFilter",
        ):
            return walk(node)
        found = False
        for key in ("subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
            sub = node.get(key)
            if isinstance(sub, Mapping) and walk(sub):
                found = True
        for k, v in node.items():
            if k not in ("subquery", "scalarSubquery", "existsSubquery", "inSubquery") and isinstance(
                v, (Mapping, list)
            ):
                if walk_expr(v):
                    found = True
        return found

    def walk(node: Mapping[str, Any]) -> bool:
        ident = id(node)
        if ident in memo:
            return memo[ident]
        op = node.get("op")
        if op == "streamSource":
            ids.add(str(node["sourceId"]))
            memo[ident] = True
            return True
        if op == "sql":
            views = node.get("views")
            text = node.get("text")
            if session is not None and isinstance(text, str) and isinstance(views, Mapping):
                parsed = session._parse_sql(text)
                expanded = _inline_parsed_sql(parsed, views)
                result = walk(expanded) if isinstance(expanded, Mapping) else False
                memo[ident] = result
                return result
            found = False
            if isinstance(views, Mapping):
                stream_views = 0
                for view in views.values():
                    if isinstance(view, Mapping) and walk(view):
                        stream_views += 1
                        found = True
                if stream_views > 1:
                    raise NotImplementedError("Stream-stream joins and multi-stream queries are not supported")
            memo[ident] = found
            return found
        if op in ("join", "cross_join", "crossJoin", "sqlJoin"):
            left_has = walk(node["left"])
            right_has = walk(node["right"])
            if left_has and right_has:
                raise NotImplementedError("Stream-stream joins are not supported")
            how = str(node.get("how", node.get("kind", "inner"))).lower()
            if (
                left_has
                and not right_has
                and how in ("right", "right_outer", "rightouter", "full", "full_outer", "fullouter")
            ):
                raise NotImplementedError(
                    "Outer joins preserving the static side are not supported for streaming queries"
                )
            if (
                right_has
                and not left_has
                and how
                in (
                    "left",
                    "left_outer",
                    "leftouter",
                    "full",
                    "full_outer",
                    "fullouter",
                    "left_anti",
                    "leftanti",
                    "anti",
                )
            ):
                raise NotImplementedError(
                    "Outer or anti joins preserving the static side are not supported for streaming queries"
                )
            result = left_has or right_has
            memo[ident] = result
            return result
        if op == "correlatedFilter":
            outer_node = node.get("left") if isinstance(node.get("left"), Mapping) else node.get("input")
            sub_node = node.get("right") if isinstance(node.get("right"), Mapping) else node.get("subquery")
            outer_has = walk(outer_node) if isinstance(outer_node, Mapping) else False
            sub_has = walk(sub_node) if isinstance(sub_node, Mapping) else False
            if outer_has and sub_has:
                raise NotImplementedError("Stream-stream subqueries are not supported")
            if sub_has and not outer_has:
                raise NotImplementedError("Streaming subqueries inside static queries are not supported")
            memo[ident] = outer_has
            return outer_has
        if op in ("intersect", "except"):
            left_has = walk(node["left"])
            right_has = walk(node["right"])
            if left_has or right_has:
                raise NotImplementedError(f"{op.upper()} is not supported on streaming DataFrames")
            memo[ident] = False
            return False
        if op == "union":
            left_has = walk(node["left"])
            right_has = walk(node["right"])
            if left_has and right_has:
                raise NotImplementedError("Stream-stream unions are not supported")
            if left_has != right_has:
                raise NotImplementedError("Union between streaming and static DataFrames is not supported")
            memo[ident] = False
            return False

        found = False
        for key in ("input", "left", "right"):
            child = node.get(key)
            if isinstance(child, Mapping) and walk(child):
                found = True
        for expr_key in ("where", "expr", "predicate", "having", "on", "columns"):
            expr_val = node.get(expr_key)
            if expr_val is not None and walk_expr(expr_val):
                if found:
                    raise NotImplementedError("Stream-stream subqueries are not supported")
                found = True
        memo[ident] = found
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
        for key in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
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


def _validate_options(opts: Mapping[str, Any], allowed: frozenset[str], kind: str, fmt: str) -> None:
    unknown = sorted(k for k in opts if k not in allowed)
    if unknown:
        raise NotImplementedError(f"Unsupported streaming {kind} option(s) for format {fmt!r}: {unknown}")


def _parse_merge_keys(raw: object) -> tuple[str, ...]:
    if isinstance(raw, str):
        parts = [item.strip() for item in raw.split(",")]
    elif isinstance(raw, Sequence) and not isinstance(raw, (bytes, bytearray)):
        parts = [str(item).strip() for item in raw]
    else:
        raise TypeError("mergeKeys must be a column name, comma-separated names, or a sequence of column names")
    if not parts or any(not p for p in parts):
        raise ValueError("mergeKeys requires one or more nonempty column names")
    if len(parts) > 8:
        raise ValueError(f"Iceberg streaming mergeKeys supports at most 8 columns, got {len(parts)}")
    if len(parts) != len(set(parts)):
        raise ValueError("mergeKeys column names must be unique")
    return tuple(parts)


def _format_utc_us(micros: int | None) -> str | None:
    if micros is None:
        return None
    return datetime.fromtimestamp(micros / 1_000_000.0, tz=timezone.utc).isoformat()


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


_OptT = TypeVar("_OptT")


def _resolve_iceberg_opt(
    opts: Mapping[str, Any],
    primary: str,
    alias: str,
    parser: Callable[[object, str], _OptT],
    label: str,
) -> _OptT | None:
    has_p = primary in opts
    has_a = alias in opts
    if not has_p and not has_a:
        return None
    val_p = parser(opts[primary], label) if has_p else None
    val_a = parser(opts[alias], label) if has_a else None
    if has_p and has_a and val_p != val_a:
        raise ValueError(f"Conflicting values for {label} options ({primary!r} vs {alias!r})")
    return val_p if has_p else val_a


def _parse_timestamp_ms(value: object, name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"Expected epoch milliseconds or ISO-8601 timestamp for option {name!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return int(round(dt.timestamp() * 1000))
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError(f"Expected nonempty timestamp for option {name!r}")
        if text.lstrip("-").isdigit():
            return int(text)
        normalized = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(round(dt.timestamp() * 1000))
    raise ValueError(f"Expected epoch milliseconds or ISO-8601 timestamp for option {name!r}, got {value!r}")


def _parse_positive_float(value: object, name: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"Expected a positive number for option {name!r}")
    parsed = float(str(value).strip()) if isinstance(value, str) else float(cast(int | float, value))
    if not math.isfinite(parsed) or parsed <= 0:
        raise ValueError(f"Expected a positive finite number for option {name!r}, got {value!r}")
    return parsed


def _parse_interval_seconds(spec: str | int | float) -> float:
    if isinstance(spec, bool):
        raise ValueError("processingTime must be an interval string or nonnegative number of seconds")
    if isinstance(spec, (int, float)):
        val = float(spec)
        if not math.isfinite(val) or val < 0:
            raise ValueError("processingTime must be a finite nonnegative number")
        return val
    if not isinstance(spec, str) or not spec.strip():
        raise ValueError("processingTime must be a nonempty interval string")
    match = _INTERVAL_RE.match(spec)
    if match is None:
        raise ValueError(f"Unsupported processingTime interval {spec!r}; use e.g. '500 milliseconds' or '2 seconds'")
    amount = float(match.group(1))
    unit = match.group(2).lower()
    if not math.isfinite(amount) or amount < 0:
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
        raw_bytes = path.read_bytes()
        lines = raw_bytes.splitlines()
        if not lines or (has_header and len(lines) <= 1):
            return session._stage(_normalize_staged_schema(schema), [])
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


def _align_frame_to_schema(frame: DataFrame, target: pa.Schema, path: Path) -> DataFrame:
    actual = frame.schema
    if actual.equals(target):
        return frame
    actual_by_name = {field.name: field.type for field in actual}
    missing = [name for name in target.names if name not in actual_by_name]
    if missing:
        raise ValueError(f"Streaming source file {path.name} is missing expected column(s): {missing}")
    from . import functions as F
    from .dataframe import _arrow_cast_name

    cols = []
    for field in target:
        col_expr = F.col(field.name)
        if actual_by_name[field.name] != field.type:
            col_expr = col_expr.cast(_arrow_cast_name(field.type)).alias(field.name)
        cols.append(col_expr)
    return frame.select(*cols)


def _read_single_source_file(session: Session, path: Path, spec: _StreamSourceSpec) -> DataFrame:
    fmt = spec.format
    if fmt == "parquet":
        return _align_frame_to_schema(session.read.parquet(path), spec.schema, path)
    if fmt == "arrow":
        return _align_frame_to_schema(session.read.arrow(path), spec.schema, path)
    if fmt == "json":
        if path.stat().st_size == 0 or not path.read_bytes().strip():
            return session._stage(spec.schema, [])
        return session.read.json(path, schema=spec.schema)
    if fmt == "csv":
        return _read_csv_file(
            session, path, schema=spec.schema, options=spec.options, spark_default_header=spec.spark_csv_defaults
        )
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
    *,
    default_csv_header: bool = True,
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
                    has_header = _parse_bool(options.get("header", default_csv_header), "header")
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


def _canonical_iceberg_identifier(session: Session, identifier: str) -> str:
    from .iceberg._catalog import resolve_table_identifier

    alias, parts = resolve_table_identifier(session, identifier)
    return ".".join((alias, *parts))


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
        head = ref_entry.snapshot_id if ref_entry is not None else None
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


def _is_strict_append_snapshot(snap: Mapping[str, Any]) -> bool:
    if snap.get("operation") != "append":
        return False
    summary = snap.get("summary")
    if isinstance(summary, Mapping):
        for forbidden in ("deleted-data-files", "added-delete-files", "removed-delete-files"):
            if int(summary.get(forbidden, 0)) != 0:
                return False
    return True


def _snapshot_added_bytes(snap: Mapping[str, Any]) -> int:
    summary = snap.get("summary")
    if isinstance(summary, Mapping):
        raw = summary.get("added-files-size")
        if raw is not None:
            try:
                return max(0, int(raw))
            except (TypeError, ValueError):
                return 0
    return 0


def _classify_iceberg_snapshot(
    snap: Mapping[str, Any], *, skip_deletes: bool, skip_overwrites: bool
) -> Literal["append", "skip"]:
    if _is_strict_append_snapshot(snap):
        return "append"
    op = str(snap.get("operation") or "").lower()
    if op == "delete" and skip_deletes:
        return "skip"
    if op == "overwrite" and skip_overwrites:
        return "skip"
    from .iceberg import IcebergConflict

    raise IcebergConflict(
        f"Streaming Iceberg source does not support non-append snapshot {snap['snapshot_id']} ({snap.get('operation')})"
    )


def _validate_iceberg_remote_journal(catalog: NativeCatalog) -> None:
    if catalog._remote_json is None:
        return
    env_map = catalog._host_env if catalog._host_env is not None else os.environ
    root = _env_get("REPARK_ICEBERG_REST_JOURNAL", env_map)
    if not root or not Path(root).is_absolute() or not Path(root).is_dir():
        raise PermissionError(
            "Streaming writes to a remote Iceberg catalog require a configured REPARK_ICEBERG_REST_JOURNAL directory"
        )


@dataclass(frozen=True)
class DataStreamReader:
    _session: Session
    _format: str = "parquet"
    _schema: pa.Schema | None = None
    _options: tuple[tuple[str, Any], ...] = ()
    _spark_csv_defaults: bool = False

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
        _validate_options(opts, _ALLOWED_SOURCE_OPTIONS[fmt], "source", fmt)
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
            resolved_path = _canonical_iceberg_identifier(self._session, path.strip())
            ref = str(opts.get("ref", "main"))
            start_snap = _resolve_iceberg_opt(
                opts, "startingsnapshotid", "start-snapshot-id", _parse_positive_int, "startingSnapshotId"
            )
            start_ts = _resolve_iceberg_opt(
                opts, "startingtimestamp", "starting-timestamp", _parse_timestamp_ms, "startingTimestamp"
            )
            if start_snap is not None and start_ts is not None:
                raise ValueError("startingSnapshotId and startingTimestamp cannot both be specified")
            if "maxsnapshotspertrigger" in opts:
                _parse_positive_int(opts["maxsnapshotspertrigger"], "maxSnapshotsPerTrigger")
            _resolve_iceberg_opt(
                opts, "maxbytespertrigger", "max-bytes-per-trigger", _parse_positive_int, "maxBytesPerTrigger"
            )
            _resolve_iceberg_opt(
                opts, "skipdeletesnapshots", "skip-delete-snapshots", _parse_bool, "skipDeleteSnapshots"
            )
            _resolve_iceberg_opt(
                opts, "skipoverwritesnapshots", "skip-overwrite-snapshots", _parse_bool, "skipOverwriteSnapshots"
            )
            resolved_schema = self._session.read.iceberg(resolved_path, ref=None if ref == "main" else ref).schema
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
            if fmt == "csv":
                if "header" in opts:
                    _parse_bool(opts["header"], "header")
                if "inferschema" in opts:
                    _parse_bool(opts["inferschema"], "inferSchema")
                sep = str(opts.get("sep", opts.get("delimiter", ",")))
                if len(sep) != 1:
                    raise ValueError("CSV separator must be a single character")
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
                    resolved_schema = _read_csv_file(
                        self._session,
                        first_path,
                        schema=None,
                        options=opts,
                        spark_default_header=self._spark_csv_defaults,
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
            spark_csv_defaults=self._spark_csv_defaults,
        )
        with self._session._lock:
            self._session._check_open()
            self._session._stream_sources[source_id] = spec
            self._session._had_stream_sources = True
        return DataFrame(self._session, {"op": "streamSource", "sourceId": source_id})


@dataclass(frozen=True)
class _TriggerSpec:
    kind: Literal["availableNow", "once", "processingTime"]
    interval_seconds: float = 0.0


@dataclass(frozen=True)
class DataStreamWriter:
    _frame: DataFrame
    _format: str = "parquet"
    _format_explicit: bool = False
    _output_mode: str = "append"
    _options: tuple[tuple[str, Any], ...] = ()
    _query_name: str | None = None
    _partition_by: tuple[str, ...] = ()
    _trigger: _TriggerSpec | None = None
    _foreach_batch: Callable[[DataFrame, int], object] | None = None
    _foreach_batch_wrapper: Callable[[DataFrame], Any] | None = None
    _error_translator: Callable[[_transport.QueryError], Exception] | None = None
    _default_csv_header: bool = True

    def format(self, source: str) -> DataStreamWriter:
        return replace(self, _format=_canonical_format(source, _SINK_FORMATS, "sink"), _format_explicit=True)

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
        if once is not None and type(once) is not bool:
            raise TypeError("once must be a boolean")
        if availableNow is not None and type(availableNow) is not bool:
            raise TypeError("availableNow must be a boolean")
        specified = sum(
            1
            for flag in (
                processingTime is not None,
                once is True,
                availableNow is True,
            )
            if flag
        )
        if specified != 1:
            raise ValueError("Specify exactly one of processingTime, once=True, or availableNow=True")
        if availableNow is True:
            return replace(self, _trigger=_TriggerSpec("availableNow"))
        if once is True:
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
        writer = self
        if format is not None:
            writer = writer.format(format)
        elif not writer._format_explicit:
            writer = writer.format("iceberg")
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
        source_id = validate_streaming_plan(self._frame._plan, session)
        with session._lock:
            spec = session._stream_sources.get(source_id)
        if spec is None:
            raise ValueError("Streaming source is no longer registered on this session")

        eff_sink = "foreachBatch" if self._foreach_batch is not None else (sink_format or self._format)
        _validate_options(opts, _ALLOWED_SINK_OPTIONS[eff_sink], "sink", eff_sink)

        if self._partition_by and eff_sink != "iceberg":
            raise NotImplementedError("partitionBy is currently supported only for Iceberg streaming sinks")

        watermark = extract_watermark(self._frame._plan)
        stateful_agg = extract_stateful_agg(self._frame._plan, session, watermark)
        stateful_dedup = extract_stateful_dedup(self._frame._plan, session, watermark)
        has_agg = stateful_agg is not None or plan_has_aggregate(self._frame._plan, session)
        has_dedup = stateful_dedup is not None or plan_has_dedup(self._frame._plan)
        if has_agg and has_dedup:
            raise NotImplementedError(
                "Combining streaming aggregation and streaming deduplication in one query is not supported"
            )
        if has_dedup and stateful_dedup is None:
            raise NotImplementedError(
                "Streaming deduplication must be a top-level operator (with optional stateless post-ops)"
            )
        if stateful_dedup is not None and self._output_mode == "complete":
            raise ValueError(
                "Complete output mode is not supported for streaming dropDuplicates; use 'append' or 'update'"
            )
        if self._output_mode == "append" and has_agg:
            if watermark is None or stateful_agg is None or stateful_agg.window_col is None:
                raise ValueError(
                    "Append output mode is not supported on streaming aggregations without a watermark on an event-time window"
                )
        if self._output_mode == "update" and has_agg and stateful_agg is None:
            raise NotImplementedError("Output mode 'update' currently requires a top-level DataFrame aggregation")

        merge_keys: tuple[str, ...] = ()
        if "mergekeys" in opts:
            if self._output_mode == "complete":
                raise ValueError("mergeKeys is supported only for 'append' and 'update' output modes")
            merge_keys = _parse_merge_keys(opts["mergekeys"])
            build_merge_clause(merge_keys, self._frame.schema)

        if eff_sink == "memory":
            if self._output_mode == "update":
                raise ValueError(
                    "Memory streaming sink does not support 'update' output mode; use 'append' or 'complete'"
                )
            if not self._query_name:
                raise ValueError("queryName must be specified for the 'memory' streaming sink")
            sink_target = self._query_name
        elif eff_sink == "foreachBatch":
            sink_target = self._query_name or "foreachBatch"
        elif eff_sink == "iceberg":
            table_target = opts.get("table") or opts.get("path")
            if not isinstance(table_target, str) or not table_target.strip():
                raise ValueError("Iceberg streaming sink requires a table name via toTable(name) or start(name)")
            sink_target = _canonical_iceberg_identifier(session, table_target.strip())
            fmt_ver = _parse_positive_int(opts.get("format-version", opts.get("formatversion", 2)), "format-version")
            if fmt_ver not in (2, 3):
                raise ValueError("Iceberg format-version must be 2 or 3")
            if "branch" in opts and (not isinstance(opts["branch"], str) or not opts["branch"].strip()):
                raise ValueError("Iceberg branch option must be a nonempty string")
            catalog, _ = _resolve_iceberg_table(session, sink_target)
            _validate_iceberg_remote_journal(catalog)
        elif eff_sink in _FILE_FORMATS:
            raw_path = opts.get("path")
            if not isinstance(raw_path, (str, os.PathLike)) or not str(raw_path).strip():
                raise ValueError(f"Streaming {eff_sink} sink requires an output directory path")
            sink_target = str(Path(raw_path).expanduser().resolve())
            if eff_sink == "csv":
                if "header" in opts:
                    _parse_bool(opts["header"], "header")
                sep = str(opts.get("sep", opts.get("delimiter", ",")))
                if len(sep) != 1:
                    raise ValueError("CSV separator must be a single character")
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
            if eff_sink == "memory":
                raise ValueError("Memory streaming sink does not support a persistent checkpointLocation")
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
            error_translator=self._error_translator,
            default_csv_header=self._default_csv_header,
            watermark=watermark,
            stateful_agg=stateful_agg,
            stateful_dedup=stateful_dedup,
            merge_keys=merge_keys,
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
        error_translator: Callable[[_transport.QueryError], Exception] | None = None,
        default_csv_header: bool = True,
        watermark: WatermarkSpec | None = None,
        stateful_agg: StatefulAggPlan | None = None,
        stateful_dedup: StatefulDedupPlan | None = None,
        merge_keys: tuple[str, ...] = (),
    ) -> None:
        self._session = session
        self._frame: DataFrame | None = frame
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
        self._error_translator = error_translator
        self._default_csv_header = default_csv_header
        self._watermark = watermark
        self._stateful_agg = stateful_agg
        self._stateful_dedup = stateful_dedup
        self._merge_keys = merge_keys
        self._watermark_us: int | None = None
        self._watermark_field_type: pa.DataType | None = None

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

    def _translate_exc(self, exc: BaseException) -> BaseException:
        if self._error_translator is not None and isinstance(exc, _transport.QueryError):
            return self._error_translator(exc)
        return exc

    def _start(self) -> None:
        recovered = self._init_checkpoint()
        manager: StreamingQueryManager | None = None
        try:
            if self._sink_format == "memory":
                assert self._name is not None and self._frame is not None
                out_schema = self._frame.schema
                with self._session._lock:
                    if self._name not in self._session._views:
                        empty_tbl = pa.Table.from_batches([], schema=out_schema)
                        self._memory_table = empty_tbl
                        self._session._register_view(self._name, self._session.createDataFrame(empty_tbl))
            manager = self._session.streams
            manager._register(self)
            with self._state_lock:
                self._is_active = True
                self._status_message = "Waiting for data to arrive"
            if self._trigger.kind in ("once", "availableNow"):
                try:
                    if not (self._trigger.kind == "once" and recovered):
                        self._run_synchronous_trigger()
                except BaseException as exc:
                    translated = self._translate_exc(exc)
                    with self._state_lock:
                        self._exception = translated
                        self._status_message = f"Terminated with exception: {translated}"
                    self._finish(manager)
                    raise translated from (exc if translated is not exc else None)
                else:
                    with self._state_lock:
                        self._status_message = "Stopped"
                    self._finish(manager)
            else:
                thread = threading.Thread(
                    target=self._background_loop,
                    args=(manager,),
                    name=f"repark-stream-{self._stream_id[:8]}",
                    daemon=True,
                )
                self._thread = thread
                thread.start()
        except BaseException:
            if manager is not None and self.isActive:
                self._finish(manager)
            elif manager is None:
                self._release_checkpoint_lock()
                if self._ephemeral_checkpoint:
                    shutil.rmtree(self._checkpoint_dir, ignore_errors=True)
            raise

    def _finish(self, manager: StreamingQueryManager) -> None:
        with self._state_lock:
            self._is_active = False
            self._is_trigger_active = False
            self._is_data_available = False
            self._memory_table = None
            self._frame = None
            self._foreach_batch = None
        self._release_checkpoint_lock()
        if self._ephemeral_checkpoint:
            shutil.rmtree(self._checkpoint_dir, ignore_errors=True)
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
        with self._state_lock:
            self._lock_file = handle

    def _release_checkpoint_lock(self) -> None:
        with self._state_lock:
            handle = self._lock_file
            self._lock_file = None
        if handle is not None:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            finally:
                handle.close()

    @property
    def _uses_incremental_state(self) -> bool:
        return (self._stateful_agg is not None or self._stateful_dedup is not None) and self._output_mode in (
            "update",
            "append",
        )

    @property
    def _uses_state_dir(self) -> bool:
        return self._output_mode == "complete" or self._uses_incremental_state

    def _sink_branch(self) -> str | None:
        raw = self._options.get("branch")
        return str(raw).strip() if isinstance(raw, str) and raw.strip() else None

    def _expected_metadata(self) -> dict[str, Any]:
        source_meta: dict[str, Any] = {
            "format": self._source_spec.format,
            "path": self._source_spec.path,
        }
        if self._source_spec.format == "iceberg":
            source_meta["ref"] = str(self._source_spec.options.get("ref", "main"))
            start_snap = _resolve_iceberg_opt(
                self._source_spec.options,
                "startingsnapshotid",
                "start-snapshot-id",
                _parse_positive_int,
                "startingSnapshotId",
            )
            if start_snap is not None:
                source_meta["startingSnapshotId"] = start_snap
            start_ts = _resolve_iceberg_opt(
                self._source_spec.options,
                "startingtimestamp",
                "starting-timestamp",
                _parse_timestamp_ms,
                "startingTimestamp",
            )
            if start_ts is not None:
                source_meta["startingTimestampMs"] = start_ts
            skip_del = _resolve_iceberg_opt(
                self._source_spec.options,
                "skipdeletesnapshots",
                "skip-delete-snapshots",
                _parse_bool,
                "skipDeleteSnapshots",
            )
            if skip_del is True:
                source_meta["skipDeleteSnapshots"] = True
            skip_ow = _resolve_iceberg_opt(
                self._source_spec.options,
                "skipoverwritesnapshots",
                "skip-overwrite-snapshots",
                _parse_bool,
                "skipOverwriteSnapshots",
            )
            if skip_ow is True:
                source_meta["skipOverwriteSnapshots"] = True
        sink_meta: dict[str, Any] = {
            "format": self._sink_format,
            "target": self._sink_target,
            "partitionBy": list(self._partition_by),
        }
        if self._sink_format == "iceberg" and self._sink_branch() is not None:
            sink_meta["branch"] = self._sink_branch()
        if self._merge_keys:
            sink_meta["mergeKeys"] = list(self._merge_keys)
        meta: dict[str, Any] = {
            "version": 1,
            "source": source_meta,
            "sink": sink_meta,
            "outputMode": self._output_mode,
        }
        if self._watermark is not None:
            meta["watermark"] = {
                "eventTime": self._watermark.event_time,
                "delayThresholdUs": self._watermark.delay_us,
            }
        if self._stateful_agg is not None and (self._uses_incremental_state or self._output_mode == "complete"):
            agg = self._stateful_agg
            meta["statefulAgg"] = {
                "keys": list(agg.keys),
                "metrics": list(agg.metrics),
                "windowCol": agg.window_col,
                "algebraic": agg.algebraic,
                "preAggSchema": [
                    {"name": f.name, "type": str(f.type), "nullable": f.nullable} for f in agg.pre_agg_schema
                ],
            }
        if self._stateful_dedup is not None and self._uses_incremental_state:
            dedup = self._stateful_dedup
            meta["statefulDedup"] = {
                "keys": list(dedup.keys),
                "withinWatermark": dedup.within_watermark,
                "preDedupSchema": [
                    {"name": f.name, "type": str(f.type), "nullable": f.nullable} for f in dedup.pre_dedup_schema
                ],
            }
        return meta

    def _init_checkpoint(self) -> bool:
        self._acquire_checkpoint_lock()
        try:
            offsets_dir = self._checkpoint_dir / "offsets"
            commits_dir = self._checkpoint_dir / "commits"
            state_dir = self._checkpoint_dir / "state"
            durable_mkdir(offsets_dir)
            durable_mkdir(commits_dir)
            if self._uses_state_dir:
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
                # Allow restarts to omit startingSnapshotId once persisted in metadata.
                saved_src = dict(cast(dict[str, Any], comparable.get("source", {})))
                exp_src = dict(cast(dict[str, Any], expected["source"]))
                if "startingSnapshotId" in saved_src and "startingSnapshotId" not in exp_src:
                    exp_src["startingSnapshotId"] = saved_src["startingSnapshotId"]
                comparable_norm = {**comparable, "source": saved_src}
                expected_norm = {**expected, "source": exp_src}
                if comparable_norm != expected_norm:
                    raise ValueError(
                        f"Streaming checkpoint metadata mismatch: expected {expected_norm!r}, found {comparable_norm!r}"
                    )
                self._stream_id = saved_id
                if "startingSnapshotId" in saved_src:
                    self._last_iceberg_snapshot = int(saved_src["startingSnapshotId"])
            else:
                self._stream_id = str(uuid4())
                if "startingSnapshotId" in expected["source"]:
                    self._last_iceberg_snapshot = int(expected["source"]["startingSnapshotId"])
                _replace_json(meta_path, _signed_document({"id": self._stream_id, **expected}))

            return self._load_checkpoint_logs(offsets_dir, commits_dir, state_dir)
        except BaseException:
            self._release_checkpoint_lock()
            raise

    def _batch_file(self, subdir: str, batch_id: int) -> Path:
        return self._checkpoint_dir / subdir / f"{batch_id:020d}.json"

    def _state_file(self, batch_id: int, *, compacted: bool = False) -> Path:
        prefix = "compact" if compacted else "batch"
        return self._checkpoint_dir / "state" / f"{prefix}_{batch_id:020d}.arrows"

    def _commit_id_for(self, batch_id: int, attempt: int = 0) -> str:
        suffix = f"batch-{batch_id}" if attempt == 0 else f"batch-{batch_id}-attempt-{attempt}"
        return str(uuid5(UUID(self._stream_id), suffix))

    def _parse_batch_ids(self, directory: Path) -> list[int]:
        ids: list[int] = []
        for entry in sorted(directory.iterdir()):
            if entry.name.startswith("."):
                continue
            if entry.suffix != ".json" or not (entry.stem.isascii() and entry.stem.isdigit()):
                raise ValueError(f"Unexpected entry in streaming checkpoint {directory.name}: {entry.name}")
            ids.append(int(entry.stem))
        return ids

    def _load_checkpoint_logs(self, offsets_dir: Path, commits_dir: Path, state_dir: Path) -> bool:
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

        committed_offsets: list[tuple[int, dict[str, Any]]] = []
        for batch_id in commit_ids:
            offset_doc = _load_signed_document(self._batch_file("offsets", batch_id), f"offset {batch_id}")
            commit_doc = _load_signed_document(self._batch_file("commits", batch_id), f"commit {batch_id}")
            if offset_doc.get("batchId") != batch_id or commit_doc.get("batchId") != batch_id:
                raise ValueError(f"Corrupt streaming checkpoint: batchId mismatch at {batch_id}")
            if offset_doc.get("commitId") != commit_doc.get("commitId"):
                raise ValueError(f"Corrupt streaming checkpoint: commitId mismatch at {batch_id}")
            committed_offsets.append((batch_id, offset_doc))

        # Only verify state files from the most recent compaction point onward.
        state_start_idx = 0
        if self._uses_state_dir:
            for idx, (_, doc) in enumerate(committed_offsets):
                state_info = doc.get("state")
                if isinstance(state_info, dict) and state_info.get("compacted") is True:
                    state_start_idx = idx

        for idx, (batch_id, offset_doc) in enumerate(committed_offsets):
            self._apply_committed_offset(batch_id, offset_doc, state_dir, verify_state=(idx >= state_start_idx))

        self._last_committed_batch = len(commit_ids) - 1
        if len(offset_ids) == len(commit_ids) + 1:
            pending_id = offset_ids[-1]
            self._recover_pending_batch(pending_id, state_dir)
            return True
        self._ensure_iceberg_remote_journal()
        return False

    def _ensure_iceberg_remote_journal(self) -> None:
        if self._sink_format != "iceberg":
            return
        catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
        if catalog._remote_json is None:
            return
        settings = catalog._write_settings(".".join(parts[:-1]))
        message = {
            "version": 3,
            "action": "icebergInitJournal",
            "queryId": str(uuid4()),
            "options": {},
            "identifier": parts,
            **settings,
        }
        if catalog._host_env is not None:
            _transport.text_result(message, env=catalog._host_env)
        else:
            _transport.text_result(message)

    def _verify_offset_state(
        self,
        batch_id: int,
        offset_doc: dict[str, Any],
        state_dir: Path,
        *,
        verified_state_path: Path | None = None,
    ) -> Path | None:
        if not self._uses_state_dir:
            return None
        state_info = offset_doc.get("state")
        if not isinstance(state_info, dict):
            raise ValueError(f"Corrupt streaming checkpoint: missing state entry for batch {batch_id}")
        state_path = state_dir / str(state_info["file"])
        if verified_state_path is None or verified_state_path != state_path:
            if not state_path.is_file() or digest(state_path) != state_info["sha256"]:
                raise ValueError(f"Corrupt streaming checkpoint: invalid state file for batch {batch_id}")
            if arrow_rows(state_path, lambda: None) != state_info["rows"]:
                raise ValueError(f"Corrupt streaming checkpoint: state row count mismatch at batch {batch_id}")
        return state_path

    def _apply_committed_offset(
        self,
        batch_id: int,
        offset_doc: dict[str, Any],
        state_dir: Path,
        *,
        verify_state: bool = True,
        verified_state_path: Path | None = None,
    ) -> None:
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
        if self._watermark is not None and "nextWatermarkUs" in offset_doc:
            raw_wm = offset_doc["nextWatermarkUs"]
            self._watermark_us = None if raw_wm is None else int(raw_wm)
        if self._uses_state_dir and verify_state:
            state_path = self._verify_offset_state(
                batch_id, offset_doc, state_dir, verified_state_path=verified_state_path
            )
            assert state_path is not None
            state_info = cast(dict[str, Any], offset_doc["state"])
            if state_info.get("compacted") is True:
                old_paths = list(self._state_paths)
                self._state_paths = [state_path]
                for obsolete in old_paths:
                    if obsolete != state_path:
                        obsolete.unlink(missing_ok=True)
            else:
                self._state_paths.append(state_path)

    def _recover_pending_batch(self, batch_id: int, state_dir: Path) -> None:
        offset_path = self._batch_file("offsets", batch_id)
        offset_doc = _load_signed_document(offset_path, f"offset {batch_id}")
        if offset_doc.get("batchId") != batch_id:
            raise ValueError(f"Corrupt streaming checkpoint: batchId mismatch at pending offset {batch_id}")
        attempt = int(offset_doc.get("attempt", 0))
        if attempt < 0:
            raise ValueError(f"Corrupt streaming checkpoint: invalid attempt at pending offset {batch_id}")
        expected_commit_id = self._commit_id_for(batch_id, attempt)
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
            # Previous attempt never published: fence prior local ID, verify target did not advance,
            # and rotate to a fresh deterministic attempt commitId so repark_iceberg_uncertain never wedges recovery.
            self._fence_prior_iceberg_attempt(expected_commit_id)
            self._verify_iceberg_target_unchanged(cast(dict[str, Any], offset_doc.get("target", {})))
            next_attempt = attempt + 1
            offset_doc = {
                **offset_doc,
                "attempt": next_attempt,
                "commitId": self._commit_id_for(batch_id, next_attempt),
            }
            _replace_json(offset_path, _signed_document(offset_doc))

        self._execute_and_commit_offset(batch_id, offset_doc, start_ts=start_ts, recovering=True)

    def _fence_prior_iceberg_attempt(self, commit_id: str) -> None:
        catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
        if catalog._remote_json is not None:
            return
        if not catalog.table_exists(parts):
            return
        try:
            settings = catalog._write_settings(".".join(parts[:-1]))
            message = {
                "version": 3,
                "action": "icebergFence",
                "queryId": str(uuid4()),
                "options": {},
                "identifier": parts,
                "operationId": commit_id,
                **settings,
            }
            if catalog._host_env is not None:
                _transport.text_result(message, env=catalog._host_env)
            else:
                _transport.text_result(message)
        except (_transport.QueryError, OSError, KeyError):
            pass

    def _verify_iceberg_target_unchanged(self, target_info: dict[str, Any]) -> None:
        from .iceberg._types import IcebergConflict

        catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
        write_mode = str(target_info.get("mode", ""))
        if write_mode == "create":
            if catalog.table_exists(parts):
                raise IcebergConflict("Streaming Iceberg target table was created outside this stream before recovery")
            return
        branch = str(target_info.get("branch") or self._sink_branch() or "main")
        inspection = catalog.inspect(parts)
        table_uuid = inspection["uuid"]
        head_snap = (
            inspection["snapshot_id"]
            if branch == "main"
            else (inspection["refs"][branch].snapshot_id if branch in inspection["refs"] else None)
        )
        if table_uuid != target_info.get("tableUuid") or head_snap != target_info.get("expectedSnapshotId"):
            raise IcebergConflict("Streaming Iceberg target advanced outside this stream before recovery")
        exp_schema = target_info.get("expectedSchemaId")
        if exp_schema is not None and inspection["schema_id"] != exp_schema:
            raise IcebergConflict("Streaming Iceberg target schema changed outside this stream before recovery")
        exp_spec = target_info.get("expectedSpecId")
        if exp_spec is not None and inspection["spec_id"] != exp_spec:
            raise IcebergConflict("Streaming Iceberg target partition spec changed outside this stream before recovery")

    def _try_reconcile_iceberg_sink(self, offset_doc: dict[str, Any], commit_id: str) -> WriteReceipt | None:
        from .iceberg._dotnet_receipts import _MissingReceipt
        from .iceberg._types import IcebergConflict, WriteReceipt

        catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
        target_info = cast(dict[str, Any], offset_doc.get("target", {}))
        try:
            receipt = catalog._reconcile(parts, commit_id, None)
        except _MissingReceipt:
            return None
        except IcebergConflict as exc:
            # A previously rejected REST commit never published; allow attempt rotation after base check.
            if "rejected" in str(exc).lower():
                return None
            raise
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

    def _capture_available_bounds(self) -> tuple[set[str] | None, Any]:
        available_files: set[str] | None = None
        available_iceberg_end: Any = _UNSET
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
        return available_files, available_iceberg_end

    def _run_synchronous_trigger(self) -> None:
        available_files: set[str] | None = None
        available_iceberg_end: Any = _UNSET
        if self._trigger.kind == "availableNow":
            available_files, available_iceberg_end = self._capture_available_bounds()

        while not self._stop_event.is_set():
            ran = self._run_one_batch(
                available_files=available_files,
                available_iceberg_end=available_iceberg_end,
            )
            if not ran:
                break
            if self._trigger.kind == "once":
                break
            if self._source_spec.format == "rate":
                break

    def _background_loop(self, manager: StreamingQueryManager) -> None:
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
            translated = self._translate_exc(exc)
            with self._state_lock:
                self._exception = translated
                self._status_message = f"Terminated with exception: {translated}"
        else:
            with self._state_lock:
                if self._exception is None:
                    self._status_message = "Stopped"
        finally:
            self._finish(manager)

    def _plan_next_source_offset(
        self,
        *,
        available_files: set[str] | None = None,
        available_iceberg_end: int | None | _UnsetType = _UNSET,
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
                entries.append({"path": rel, "size": st.st_size, "mtimeNs": st.st_mtime_ns})
            return {"kind": "files", "files": entries}

        if fmt == "iceberg":
            from .iceberg._types import IcebergConflict

            assert self._source_spec.path is not None
            ref = str(opts.get("ref", "main"))
            catalog, parts = _resolve_iceberg_table(self._session, self._source_spec.path)
            table_uuid, current_head = _iceberg_ref_head(catalog, parts, ref)
            if self._source_iceberg_uuid is not None and self._source_iceberg_uuid != table_uuid:
                raise IcebergConflict("Streaming Iceberg source table UUID changed")
            head: int | None = (
                current_head if available_iceberg_end is _UNSET else cast(int | None, available_iceberg_end)
            )
            if head is None:
                if self._last_iceberg_snapshot is not None:
                    raise IcebergConflict(
                        f"Streaming Iceberg source snapshot {self._last_iceberg_snapshot} does not exist on empty table"
                    )
                return None
            if self._last_iceberg_snapshot == head:
                return None
            chain = _iceberg_lineage(catalog, parts, head)
            if not chain:
                raise IcebergConflict(
                    f"Streaming Iceberg source head snapshot {head} is missing from retained snapshots"
                )
            max_snaps = (
                _parse_positive_int(opts["maxsnapshotspertrigger"], "maxSnapshotsPerTrigger")
                if "maxsnapshotspertrigger" in opts
                else None
            )
            max_bytes = _resolve_iceberg_opt(
                opts, "maxbytespertrigger", "max-bytes-per-trigger", _parse_positive_int, "maxBytesPerTrigger"
            )
            skip_deletes = bool(
                _resolve_iceberg_opt(
                    opts, "skipdeletesnapshots", "skip-delete-snapshots", _parse_bool, "skipDeleteSnapshots"
                )
                or False
            )
            skip_overwrites = bool(
                _resolve_iceberg_opt(
                    opts, "skipoverwritesnapshots", "skip-overwrite-snapshots", _parse_bool, "skipOverwriteSnapshots"
                )
                or False
            )
            start_ts_ms = _resolve_iceberg_opt(
                opts, "startingtimestamp", "starting-timestamp", _parse_timestamp_ms, "startingTimestamp"
            )

            anchor_snap: int | None = self._last_iceberg_snapshot
            if anchor_snap is None and start_ts_ms is not None:
                first_idx: int | None = None
                for idx, snap in enumerate(chain):
                    ts_val = snap.get("timestamp_ms")
                    if ts_val is not None and int(ts_val) >= start_ts_ms:
                        first_idx = idx
                        break
                if first_idx is None:
                    return None
                if first_idx > 0:
                    anchor_snap = int(chain[first_idx - 1]["snapshot_id"])
                else:
                    # Validate chain[0] and subsequent snapshots through _classify_iceberg_snapshot so
                    # fail-closed skipDeleteSnapshots/skipOverwriteSnapshots and trigger caps are never bypassed.
                    first_kind = _classify_iceberg_snapshot(
                        chain[0], skip_deletes=skip_deletes, skip_overwrites=skip_overwrites
                    )
                    if first_kind != "append":
                        return {
                            "kind": "iceberg",
                            "tableUuid": table_uuid,
                            "ref": ref,
                            "startSnapshotId": None,
                            "endSnapshotId": int(chain[0]["snapshot_id"]),
                            "appendRanges": [],
                        }
                    cap_idx = len(chain) - 1
                    if max_snaps is not None:
                        cap_idx = min(cap_idx, max_snaps - 1)
                    target_idx = 0
                    acc_bytes = _snapshot_added_bytes(chain[0])
                    for i in range(1, cap_idx + 1):
                        nxt_bytes = _snapshot_added_bytes(chain[i])
                        if max_bytes is not None and acc_bytes + nxt_bytes > max_bytes:
                            break
                        nxt_kind = _classify_iceberg_snapshot(
                            chain[i], skip_deletes=skip_deletes, skip_overwrites=skip_overwrites
                        )
                        if nxt_kind != "append":
                            # Stop initial bootstrap before the skipped snapshot so the next trigger skips it via appendRanges.
                            break
                        acc_bytes += nxt_bytes
                        target_idx = i
                    return {
                        "kind": "iceberg",
                        "tableUuid": table_uuid,
                        "ref": ref,
                        "startSnapshotId": None,
                        "endSnapshotId": int(chain[target_idx]["snapshot_id"]),
                    }

            if anchor_snap is None:
                if max_snaps is None and max_bytes is None:
                    target_snap = head
                else:
                    # Never chunk initial bootstrap across historical non-append commits.
                    last_non_append = -1
                    for idx, snap in enumerate(chain):
                        if not _is_strict_append_snapshot(snap):
                            last_non_append = idx
                    cap_idx = len(chain) - 1
                    if max_snaps is not None:
                        cap_idx = min(cap_idx, max_snaps - 1)
                    if max_bytes is not None:
                        byte_idx = 0
                        acc_bytes = _snapshot_added_bytes(chain[0])
                        for i in range(1, cap_idx + 1):
                            nxt_bytes = _snapshot_added_bytes(chain[i])
                            if acc_bytes + nxt_bytes > max_bytes:
                                break
                            acc_bytes += nxt_bytes
                            byte_idx = i
                        cap_idx = min(cap_idx, byte_idx)
                    target_idx = max(last_non_append, cap_idx)
                    target_snap = int(chain[target_idx]["snapshot_id"])
                return {
                    "kind": "iceberg",
                    "tableUuid": table_uuid,
                    "ref": ref,
                    "startSnapshotId": None,
                    "endSnapshotId": target_snap,
                }
            anchor_idx: int | None = None
            for idx, snap in enumerate(chain):
                if int(snap["snapshot_id"]) == anchor_snap:
                    anchor_idx = idx
                    break
            if anchor_idx is None:
                raise IcebergConflict(
                    f"Streaming Iceberg source snapshot {anchor_snap} is no longer in {ref!r} lineage"
                )
            pending = chain[anchor_idx + 1 :]
            if not pending:
                return None
            if max_snaps is not None:
                pending = pending[:max_snaps]
            selected: list[dict[str, Any]] = []
            acc_bytes = 0
            for snap in pending:
                snap_bytes = _snapshot_added_bytes(snap)
                if max_bytes is not None and selected and acc_bytes + snap_bytes > max_bytes:
                    break
                selected.append(snap)
                acc_bytes += snap_bytes

            append_ranges: list[list[int]] = []
            prev_snap_id = anchor_snap
            seg_start: int | None = None
            seg_end: int | None = None
            had_skipped = False
            for snap in selected:
                snap_id = int(snap["snapshot_id"])
                kind_snap = _classify_iceberg_snapshot(snap, skip_deletes=skip_deletes, skip_overwrites=skip_overwrites)
                if kind_snap == "append":
                    if seg_start is None:
                        seg_start = prev_snap_id
                    seg_end = snap_id
                else:
                    had_skipped = True
                    if seg_start is not None and seg_end is not None:
                        append_ranges.append([seg_start, seg_end])
                        seg_start = None
                        seg_end = None
                prev_snap_id = snap_id
            if seg_start is not None and seg_end is not None:
                append_ranges.append([seg_start, seg_end])

            offset_payload: dict[str, Any] = {
                "kind": "iceberg",
                "tableUuid": table_uuid,
                "ref": ref,
                "startSnapshotId": anchor_snap,
                "endSnapshotId": int(selected[-1]["snapshot_id"]),
            }
            if had_skipped:
                offset_payload["appendRanges"] = append_ranges
            return offset_payload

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

    def _build_source_frame(self, source_offset: dict[str, Any], *, verify_sizes: bool = False) -> DataFrame:
        kind = source_offset["kind"]
        if kind == "files":
            assert self._source_spec.path is not None
            base_dir = Path(self._source_spec.path)
            frames = []
            for entry in source_offset["files"]:
                file_path = base_dir / str(entry["path"])
                if verify_sizes and file_path.stat().st_size != entry["size"]:
                    raise ValueError(f"Streaming source file changed size before recovery: {entry['path']}")
                frames.append(_read_single_source_file(self._session, file_path, self._source_spec))
            return _balanced_union(frames)
        if kind == "iceberg":
            assert self._source_spec.path is not None
            start_snap = source_offset["startSnapshotId"]
            end_snap = int(source_offset["endSnapshotId"])
            ref = str(source_offset["ref"])
            if "appendRanges" in source_offset:
                ranges = source_offset["appendRanges"]
                if not ranges:
                    empty_tbl = pa.Table.from_batches([], schema=self._source_spec.schema)
                    return self._session.createDataFrame(empty_tbl)
                frames = [
                    self._session.read.iceberg_appends(
                        self._source_spec.path,
                        table_uuid=str(source_offset["tableUuid"]),
                        after_snapshot_id=int(rng[0]),
                        through_snapshot_id=int(rng[1]),
                        ref=ref,
                    )
                    for rng in ranges
                ]
                return _balanced_union(frames)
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
        branch = self._sink_branch()
        if not catalog.table_exists(parts):
            return {
                "format": "iceberg",
                "target": self._sink_target,
                "mode": "create",
                "branch": branch,
                "tableUuid": None,
                "expectedSnapshotId": None,
                "expectedSchemaId": None,
                "expectedSpecId": None,
            }
        inspection = catalog.inspect(parts)
        ref = branch or "main"
        expected_snap = (
            inspection["snapshot_id"]
            if ref == "main"
            else (inspection["refs"][ref].snapshot_id if ref in inspection["refs"] else None)
        )
        if self._merge_keys:
            mode = "merge"
        elif self._output_mode in ("append", "update"):
            mode = "append"
        else:
            mode = "overwrite"
        return {
            "format": "iceberg",
            "target": self._sink_target,
            "mode": mode,
            "branch": branch,
            "tableUuid": inspection["uuid"],
            "expectedSnapshotId": expected_snap,
            "expectedSchemaId": inspection["schema_id"],
            "expectedSpecId": inspection["spec_id"],
        }

    def _incremental_state_file(self, batch_id: int) -> Path:
        return self._checkpoint_dir / "state" / f"state_{batch_id:020d}.arrows"

    def _resolve_wm_field_type(self) -> pa.DataType | None:
        if self._watermark is None:
            return None
        if self._watermark_field_type is None:
            assert self._frame is not None
            pre_wm_schema = DataFrame(self._session, pre_watermark_plan(self._frame._plan)).schema
            self._watermark_field_type = pre_wm_schema.field(self._watermark.event_time).type
        return self._watermark_field_type

    def _run_native_incremental_state_batch(
        self,
        raw_source_frame: DataFrame,
        *,
        active_frame_plan: dict[str, Any],
        active_pre_agg_plan: dict[str, Any],
        state_path: Path,
        effective_wm_us: int | None,
    ) -> tuple[DataFrame, int | None, int | None, int, int, str]:
        assert self._stateful_agg is not None
        pre_agg = substitute_stream_source(active_pre_agg_plan, {self._source_spec.source_id: raw_source_frame._plan})
        pre_wm_concrete: dict[str, Any] | None = None
        filter_ev_in_step = False
        if self._watermark is not None:
            inline_wm = can_observe_watermark_inline(
                self._stateful_agg.pre_agg_plan,
                self._watermark.event_time,
                self._stateful_agg.pre_agg_schema,
            )
            if inline_wm:
                pre_agg = substitute_watermark(pre_agg, None, None, drop_null_event_time=False)
                filter_ev_in_step = self._stateful_agg.window_col is None
            else:
                wm_field_type = self._resolve_wm_field_type()
                pre_wm_concrete = substitute_stream_source(
                    pre_watermark_plan(active_frame_plan),
                    {self._source_spec.source_id: raw_source_frame._plan},
                )
                if self._stateful_agg.window_col is not None:
                    pre_agg = substitute_watermark(pre_agg, None, wm_field_type, drop_null_event_time=True)
                else:
                    pre_agg = substitute_watermark(pre_agg, effective_wm_us, wm_field_type, drop_null_event_time=True)
        prev_state_path = self._state_paths[-1] if self._state_paths else None
        return execute_native_streaming_state_step(
            self._session,
            self._stateful_agg,
            pre_agg,
            prev_state_path=prev_state_path,
            next_state_path=state_path,
            output_mode=self._output_mode,
            watermark=self._watermark,
            effective_watermark_us=effective_wm_us,
            pre_watermark_concrete_plan=pre_wm_concrete,
            filter_event_time_in_step=filter_ev_in_step,
        )

    def _run_native_incremental_dedup_batch(
        self,
        raw_source_frame: DataFrame,
        *,
        active_frame_plan: dict[str, Any],
        active_pre_dedup_plan: dict[str, Any],
        state_path: Path,
        effective_wm_us: int | None,
    ) -> tuple[DataFrame, int | None, int | None, int, int, str]:
        assert self._stateful_dedup is not None
        pre_dedup = substitute_stream_source(
            active_pre_dedup_plan, {self._source_spec.source_id: raw_source_frame._plan}
        )
        pre_wm_concrete: dict[str, Any] | None = None
        filter_ev_in_step = False
        if self._watermark is not None:
            inline_wm = can_observe_watermark_inline(
                self._stateful_dedup.pre_dedup_plan,
                self._watermark.event_time,
                self._stateful_dedup.pre_dedup_schema,
            )
            if inline_wm:
                pre_dedup = substitute_watermark(pre_dedup, None, None, drop_null_event_time=False)
                filter_ev_in_step = True
            else:
                wm_field_type = self._resolve_wm_field_type()
                pre_wm_concrete = substitute_stream_source(
                    pre_watermark_plan(active_frame_plan),
                    {self._source_spec.source_id: raw_source_frame._plan},
                )
                pre_dedup = substitute_watermark(pre_dedup, effective_wm_us, wm_field_type, drop_null_event_time=True)
        prev_state_path = self._state_paths[-1] if self._state_paths else None
        return execute_native_streaming_dedup_step(
            self._session,
            self._stateful_dedup,
            pre_dedup,
            prev_state_path=prev_state_path,
            next_state_path=state_path,
            output_mode=self._output_mode,
            watermark=self._watermark,
            effective_watermark_us=effective_wm_us,
            pre_watermark_concrete_plan=pre_wm_concrete,
            filter_event_time_in_step=filter_ev_in_step,
        )

    def _run_incremental_state_batch(
        self,
        raw_source_frame: DataFrame,
        *,
        effective_wm_us: int | None,
        next_wm_us: int | None,
        wm_field_type: pa.DataType | None,
    ) -> tuple[DataFrame, DataFrame, int]:
        assert self._stateful_agg is not None
        pre_agg = substitute_stream_source(
            self._stateful_agg.pre_agg_plan, {self._source_spec.source_id: raw_source_frame._plan}
        )
        if self._watermark is not None:
            if self._stateful_agg.window_col is not None:
                # For windowed aggregations, late data is filtered on window.end > effective_wm_us after bucketing.
                pre_agg = substitute_watermark(pre_agg, None, wm_field_type, drop_null_event_time=True)
            else:
                pre_agg = substitute_watermark(pre_agg, effective_wm_us, wm_field_type, drop_null_event_time=True)
        prev_state_path = self._state_paths[-1] if self._state_paths else None
        if self._stateful_agg.algebraic:
            return execute_algebraic_stateful_batch(
                self._session,
                self._stateful_agg,
                pre_agg,
                prev_state_path=prev_state_path,
                output_mode=self._output_mode,
                effective_watermark_us=effective_wm_us,
                next_watermark_us=next_wm_us,
                wm_field_type=wm_field_type,
                has_watermark=self._watermark is not None,
            )
        return execute_raw_stateful_batch(
            self._session,
            self._stateful_agg,
            pre_agg,
            prev_state_path=prev_state_path,
            output_mode=self._output_mode,
            effective_watermark_us=effective_wm_us,
            next_watermark_us=next_wm_us,
            watermark=self._watermark,
        )

    def _run_one_batch(
        self,
        *,
        available_files: set[str] | None = None,
        available_iceberg_end: int | None | _UnsetType = _UNSET,
    ) -> bool:
        with self._batch_lock:
            with self._state_lock:
                if self._stop_event.is_set() or not self._is_active or self._exception is not None:
                    return False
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
                offset_path = self._batch_file("offsets", batch_id)
                if offset_path.exists():
                    raise RuntimeError(f"Uncommitted offset log already exists for batch {batch_id}")

                commit_id = self._commit_id_for(batch_id, 0)
                target_info = self._prepare_target_info()
                offset_doc: dict[str, Any] = {
                    "batchId": batch_id,
                    "attempt": 0,
                    "commitId": commit_id,
                    "sourceOffset": source_offset,
                    "target": target_info,
                }
                assert self._frame is not None
                active_frame_plan, static_snaps = refresh_static_iceberg_plan(self._session, self._frame._plan)
                if static_snaps:
                    offset_doc["staticSnapshots"] = static_snaps

                raw_source_frame: DataFrame | None = None
                wm_field_type = self._watermark_field_type
                next_wm_us = self._watermark_us
                verified_state_path: Path | None = None
                precomputed_emit: DataFrame | None = None

                if self._uses_incremental_state:
                    raw_source_frame = self._build_source_frame(source_offset)
                    state_path = self._incremental_state_file(batch_id)
                    if self._stateful_dedup is not None:
                        active_pre_dedup, _ = refresh_static_iceberg_plan(
                            self._session,
                            self._stateful_dedup.pre_dedup_plan,
                            pinned_snapshots=static_snaps if static_snaps else None,
                        )
                        (
                            emit_frame,
                            max_ev_us,
                            next_wm_us,
                            pre_agg_rows,
                            state_rows,
                            state_sha,
                        ) = self._run_native_incremental_dedup_batch(
                            raw_source_frame,
                            active_frame_plan=active_frame_plan,
                            active_pre_dedup_plan=active_pre_dedup,
                            state_path=state_path,
                            effective_wm_us=self._watermark_us,
                        )
                        state_kind = "dedup"
                    else:
                        assert self._stateful_agg is not None
                        active_pre_agg, _ = refresh_static_iceberg_plan(
                            self._session,
                            self._stateful_agg.pre_agg_plan,
                            pinned_snapshots=static_snaps if static_snaps else None,
                        )
                        (
                            emit_frame,
                            max_ev_us,
                            next_wm_us,
                            pre_agg_rows,
                            state_rows,
                            state_sha,
                        ) = self._run_native_incremental_state_batch(
                            raw_source_frame,
                            active_frame_plan=active_frame_plan,
                            active_pre_agg_plan=active_pre_agg,
                            state_path=state_path,
                            effective_wm_us=self._watermark_us,
                        )
                        state_kind = "algebraic" if self._stateful_agg.algebraic else "raw"
                    if self._watermark is not None:
                        offset_doc["watermarkUs"] = self._watermark_us
                        offset_doc["nextWatermarkUs"] = next_wm_us
                        offset_doc["maxEventTimeUs"] = max_ev_us
                    offset_doc["state"] = {
                        "file": state_path.name,
                        "rows": state_rows,
                        "sha256": state_sha,
                        "compacted": True,
                        "kind": state_kind,
                    }
                    offset_doc["numInputRows"] = pre_agg_rows
                    verified_state_path = state_path
                    precomputed_emit = emit_frame
                else:
                    if self._watermark is not None:
                        raw_source_frame = self._build_source_frame(source_offset)
                        pre_wm = substitute_stream_source(
                            pre_watermark_plan(active_frame_plan),
                            {self._source_spec.source_id: raw_source_frame._plan},
                        )
                        max_ev_us, wm_field_type = compute_max_event_time_us(
                            self._session, pre_wm, self._watermark.event_time
                        )
                        self._watermark_field_type = wm_field_type
                        if max_ev_us is not None:
                            cand_wm = max_ev_us - self._watermark.delay_us
                            next_wm_us = cand_wm if self._watermark_us is None else max(self._watermark_us, cand_wm)
                        offset_doc["watermarkUs"] = self._watermark_us
                        offset_doc["nextWatermarkUs"] = next_wm_us
                        offset_doc["maxEventTimeUs"] = max_ev_us
                    if self._output_mode == "complete":
                        raw_frame = (
                            raw_source_frame
                            if raw_source_frame is not None
                            else self._build_source_frame(source_offset)
                        )
                        complete_state_kind: str | None = None
                        incoming_frame = raw_frame
                        if self._watermark is not None:
                            if self._stateful_agg is not None and self._stateful_agg.window_col is not None:
                                active_pre_agg, _ = refresh_static_iceberg_plan(
                                    self._session,
                                    self._stateful_agg.pre_agg_plan,
                                    pinned_snapshots=static_snaps if static_snaps else None,
                                )
                                pre_agg = substitute_stream_source(
                                    active_pre_agg, {self._source_spec.source_id: raw_frame._plan}
                                )
                                pre_agg = substitute_watermark(pre_agg, None, wm_field_type, drop_null_event_time=True)
                                pre_agg = filter_windowed_pre_agg(
                                    pre_agg, self._stateful_agg, self._watermark_us, has_watermark=True
                                )
                                incoming_frame = DataFrame(self._session, pre_agg)
                                complete_state_kind = "windowedPreAgg"
                            else:
                                pre_wm_node = substitute_stream_source(
                                    pre_watermark_plan(active_frame_plan),
                                    {self._source_spec.source_id: raw_frame._plan},
                                )
                                wm_wrapped: dict[str, Any] = {
                                    "op": "withWatermark",
                                    "input": pre_wm_node,
                                    "eventTime": self._watermark.event_time,
                                    "delayThresholdUs": self._watermark.delay_us,
                                }
                                post_wm = substitute_watermark(
                                    wm_wrapped, self._watermark_us, wm_field_type, drop_null_event_time=True
                                )
                                incoming_frame = DataFrame(self._session, post_wm)
                                complete_state_kind = "postWatermark"
                        compact = len(self._state_paths) >= _STATE_COMPACT_THRESHOLD
                        state_path = self._state_file(batch_id, compacted=compact)
                        if compact:
                            combined = _balanced_union(
                                [*(self._session.read.arrow(p) for p in self._state_paths), incoming_frame]
                            )
                            total_rows, state_sha = _write_arrow_state_file(state_path, combined)
                            state_meta: dict[str, Any] = {
                                "file": state_path.name,
                                "rows": total_rows,
                                "sha256": state_sha,
                                "compacted": True,
                            }
                            if complete_state_kind is not None:
                                state_meta["completeStateKind"] = complete_state_kind
                            offset_doc["state"] = state_meta
                            offset_doc["numInputRows"] = total_rows
                        else:
                            input_rows, state_sha = _write_arrow_state_file(state_path, incoming_frame)
                            state_meta = {
                                "file": state_path.name,
                                "rows": input_rows,
                                "sha256": state_sha,
                                "compacted": False,
                            }
                            if complete_state_kind is not None:
                                state_meta["completeStateKind"] = complete_state_kind
                            offset_doc["state"] = state_meta
                            offset_doc["numInputRows"] = input_rows
                        verified_state_path = state_path

                # Write-ahead offset log is durably committed before any sink write runs.
                _replace_json(offset_path, _signed_document(offset_doc))
                self._execute_and_commit_offset(
                    batch_id,
                    offset_doc,
                    start_ts=start_ts,
                    recovering=False,
                    verified_state_path=verified_state_path,
                    precomputed_emit=precomputed_emit,
                    raw_source_frame=raw_source_frame,
                    active_frame_plan=active_frame_plan,
                )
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
        verified_state_path: Path | None = None,
        precomputed_emit: DataFrame | None = None,
        raw_source_frame: DataFrame | None = None,
        active_frame_plan: dict[str, Any] | None = None,
    ) -> None:
        assert self._frame is not None
        source_offset = cast(dict[str, Any], offset_doc["sourceOffset"])
        commit_id = str(offset_doc["commitId"])
        state_dir = self._checkpoint_dir / "state"
        raw_static_snaps = offset_doc.get("staticSnapshots")
        pinned_static_snaps: dict[str, int | None] | None = (
            {str(k): (None if v is None else int(v)) for k, v in raw_static_snaps.items()}
            if isinstance(raw_static_snaps, Mapping)
            else ({} if recovering else None)
        )
        if active_frame_plan is None:
            active_frame_plan, _ = refresh_static_iceberg_plan(
                self._session, self._frame._plan, pinned_snapshots=pinned_static_snaps
            )

        effective_wm_us = cast(int | None, offset_doc.get("watermarkUs"))
        wm_field_type = self._resolve_wm_field_type()

        if self._uses_incremental_state:
            current_state_path = self._verify_offset_state(
                batch_id, offset_doc, state_dir, verified_state_path=verified_state_path
            )
            assert current_state_path is not None
            state_info = cast(dict[str, Any], offset_doc["state"])
            if precomputed_emit is not None:
                batch_result_frame = precomputed_emit
                num_input_rows = int(offset_doc.get("numInputRows", 0))
                verified_state_path = current_state_path
            else:
                src = (
                    raw_source_frame
                    if raw_source_frame is not None
                    else self._build_source_frame(source_offset, verify_sizes=recovering)
                )
                # Write recovery's recomputed state to a disposable scratch path so the already-verified
                # committed state_N.arrows and offsets/N.json SHA-256 are never overwritten in place.
                recovery_state_path = Path(self._session._temp.name) / f"stream-rec-state-{uuid4().hex}.arrows"
                try:
                    if self._stateful_dedup is not None:
                        active_pre_dedup, _ = refresh_static_iceberg_plan(
                            self._session,
                            self._stateful_dedup.pre_dedup_plan,
                            pinned_snapshots=pinned_static_snaps,
                        )
                        (
                            batch_result_frame,
                            _rec_max_ev,
                            _rec_next_wm,
                            num_input_rows,
                            state_rows,
                            _state_sha,
                        ) = self._run_native_incremental_dedup_batch(
                            src,
                            active_frame_plan=active_frame_plan,
                            active_pre_dedup_plan=active_pre_dedup,
                            state_path=recovery_state_path,
                            effective_wm_us=effective_wm_us,
                        )
                    else:
                        assert self._stateful_agg is not None
                        active_pre_agg, _ = refresh_static_iceberg_plan(
                            self._session,
                            self._stateful_agg.pre_agg_plan,
                            pinned_snapshots=pinned_static_snaps,
                        )
                        (
                            batch_result_frame,
                            _rec_max_ev,
                            _rec_next_wm,
                            num_input_rows,
                            state_rows,
                            _state_sha,
                        ) = self._run_native_incremental_state_batch(
                            src,
                            active_frame_plan=active_frame_plan,
                            active_pre_agg_plan=active_pre_agg,
                            state_path=recovery_state_path,
                            effective_wm_us=effective_wm_us,
                        )
                finally:
                    recovery_state_path.unlink(missing_ok=True)
                if state_rows != state_info["rows"] or num_input_rows != offset_doc.get("numInputRows"):
                    raise ValueError(
                        f"Streaming recovery state mismatch at batch {batch_id}: "
                        f"expected state_rows={state_info['rows']} input_rows={offset_doc.get('numInputRows')}, "
                        f"got state_rows={state_rows} input_rows={num_input_rows}"
                    )
                verified_state_path = current_state_path
        elif self._output_mode == "complete":
            current_state_path = self._verify_offset_state(
                batch_id, offset_doc, state_dir, verified_state_path=verified_state_path
            )
            assert current_state_path is not None
            verified_state_path = current_state_path
            state_info = cast(dict[str, Any], offset_doc["state"])
            if state_info.get("compacted") is True:
                all_paths = [current_state_path]
            else:
                all_paths = [*self._state_paths, current_state_path]
            batch_source_frame = _balanced_union([self._session.read.arrow(p) for p in all_paths])
            num_input_rows = int(state_info["rows"])
            complete_kind = state_info.get("completeStateKind")
            if complete_kind == "windowedPreAgg" and self._stateful_agg is not None:
                agg_df = DataFrame(
                    self._session,
                    {
                        "op": "aggregate",
                        "input": batch_source_frame._plan,
                        "keys": list(self._stateful_agg.keys),
                        "metrics": list(self._stateful_agg.metrics),
                    },
                )
                batch_result_frame = _apply_post_agg_ops(agg_df, self._stateful_agg.post_agg_ops)
            elif complete_kind == "postWatermark":
                concrete_plan = replace_watermark(active_frame_plan, batch_source_frame._plan)
                batch_result_frame = DataFrame(self._session, concrete_plan)
            else:
                concrete_plan = substitute_stream_source(
                    active_frame_plan, {self._source_spec.source_id: batch_source_frame._plan}
                )
                if self._watermark is not None:
                    concrete_plan = substitute_watermark(concrete_plan, None, wm_field_type, drop_null_event_time=False)
                batch_result_frame = DataFrame(self._session, concrete_plan)
        else:
            batch_source_frame = (
                raw_source_frame
                if raw_source_frame is not None
                else self._build_source_frame(source_offset, verify_sizes=recovering)
            )
            num_input_rows = -1
            concrete_plan = substitute_stream_source(
                active_frame_plan, {self._source_spec.source_id: batch_source_frame._plan}
            )
            if self._watermark is not None:
                concrete_plan = substitute_watermark(
                    concrete_plan, effective_wm_us, wm_field_type, drop_null_event_time=True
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
            verified_state_path=verified_state_path,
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
                # Drop previous view reference before staging the replacement to halve peak staged bytes.
                self._session._views.pop(self._name, None)
                materialized = self._session.createDataFrame(self._memory_table)
                self._session._register_view(self._name, materialized)
            return rows, {"kind": "memory", "view": self._name, "totalRows": self._memory_table.num_rows}

        if self._sink_format == "iceberg":
            from .spark.sql._partition import _partition_fields

            catalog, parts = _resolve_iceberg_table(self._session, self._sink_target)
            write_mode = str(target_info["mode"])
            expected_uuid = target_info.get("tableUuid")
            expected_snap = target_info.get("expectedSnapshotId")
            expected_schema_id = cast(int | None, target_info.get("expectedSchemaId"))
            expected_spec_id = cast(int | None, target_info.get("expectedSpecId"))
            branch = cast(str | None, target_info.get("branch")) or self._sink_branch()
            if recovering:
                self._verify_iceberg_target_unchanged(target_info)
            if write_mode == "merge":
                staged_frame, staged_rows = stage_and_count(
                    self._session, result_frame, non_null_columns=self._merge_keys
                )
                if staged_rows == 0:
                    return 0, {
                        "kind": "iceberg",
                        "mode": "merge",
                        "tableUuid": expected_uuid,
                        "snapshotId": expected_snap,
                        "skippedEmpty": True,
                    }
                merge_clause = build_merge_clause(self._merge_keys, staged_frame.schema)
                receipt = catalog._row_mutation(
                    staged_frame,
                    parts,
                    mode="sqlMerge",
                    merge_clause=merge_clause,
                    target_alias="__t",
                    source_alias="__s",
                    commit_id=commit_id,
                    expected_snapshot_id=expected_snap,
                    expected_table_uuid=expected_uuid,
                    require_expected_snapshot=True,
                    expected_schema_id=expected_schema_id,
                    expected_spec_id=expected_spec_id,
                    branch=branch,
                )
                return receipt.rows, {
                    "kind": "iceberg",
                    "mode": "merge",
                    "tableUuid": receipt.table_uuid,
                    "snapshotId": receipt.snapshot_id,
                    "status": receipt.status,
                }
            write_frame = result_frame
            if self._merge_keys:
                write_frame, _ = stage_and_count(self._session, result_frame, non_null_columns=self._merge_keys)
            initial_partition = (
                _partition_fields(tuple((c, "identity") for c in self._partition_by))
                if self._partition_by and write_mode == "create"
                else None
            )
            fmt_ver = _parse_positive_int(
                self._options.get("format-version", self._options.get("formatversion", 2)), "format-version"
            )
            receipt = catalog._write(
                write_frame,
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
            rows = _write_sink_file(
                result_frame,
                part_path,
                self._sink_format,
                self._options,
                default_csv_header=self._default_csv_header,
            )
            zero_byte_unsafe = self._sink_format == "json" or (
                self._sink_format == "csv"
                and not _parse_bool(self._options.get("header", self._default_csv_header), "header")
            )
            if rows == 0 and (zero_byte_unsafe or (self._output_mode in ("append", "update") and batch_id > 0)):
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
        verified_state_path: Path | None = None,
    ) -> None:
        verified_path = self._verify_offset_state(
            batch_id, offset_doc, state_dir, verified_state_path=verified_state_path
        )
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
        self._apply_committed_offset(batch_id, offset_doc, state_dir, verified_state_path=verified_path)
        self._last_committed_batch = batch_id
        progress: dict[str, Any] = {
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
        if self._watermark is not None:
            progress["eventTime"] = {
                "max": _format_utc_us(cast(int | None, offset_doc.get("maxEventTimeUs"))),
                "watermark": _format_utc_us(cast(int | None, offset_doc.get("nextWatermarkUs"))),
            }
        with self._state_lock:
            self._progress.append(progress)

    def processAllAvailable(self) -> None:
        """Synchronously drain all data currently available for this query."""
        if self._exception is not None:
            raise self._exception
        if not self.isActive:
            return
        try:
            available_files, available_iceberg_end = self._capture_available_bounds()
            while self.isActive and not self._stop_event.is_set():
                ran = self._run_one_batch(
                    available_files=available_files,
                    available_iceberg_end=available_iceberg_end,
                )
                if not ran or self._source_spec.format == "rate":
                    break
        except BaseException as exc:
            translated = self._translate_exc(exc)
            with self._state_lock:
                self._exception = translated
                self._status_message = f"Terminated with exception: {translated}"
            self._stop_event.set()
            thread = self._thread
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=30.0)
            raise translated from (exc if translated is not exc else None)
        if self._exception is not None:
            raise self._exception

    def awaitTermination(self, timeout: float | None = None) -> bool | None:
        """Wait until this query terminates, re-raising any failure encountered."""
        if timeout is not None:
            if (
                isinstance(timeout, bool)
                or not isinstance(timeout, (int, float))
                or not math.isfinite(timeout)
                or timeout < 0
            ):
                raise ValueError("timeout must be a finite nonnegative number or None")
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
        if thread is threading.current_thread():
            return
        if thread is not None:
            thread.join(timeout=30.0)
            if thread.is_alive():
                return
        self._terminated_event.wait(timeout=5.0)
        if thread is None or not thread.is_alive():
            self._release_checkpoint_lock()


class StreamingQueryManager:
    """Tracks active and recently terminated streaming queries for one session."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._active: dict[str, StreamingQuery] = {}
        self._terminated: deque[StreamingQuery] = deque(maxlen=64)
        self._any_terminated = threading.Condition(self._lock)

    def _register(self, query: StreamingQuery) -> None:
        with self._lock:
            self._active[query.runId] = query

    def _mark_terminated(self, query: StreamingQuery) -> None:
        with self._any_terminated:
            self._active.pop(query.runId, None)
            self._terminated.append(query)
            self._any_terminated.notify_all()

    @property
    def active(self) -> list[StreamingQuery]:
        with self._lock:
            return list(self._active.values())

    def get(self, id: str) -> StreamingQuery | None:
        with self._lock:
            for query in self._active.values():
                if query.id == id:
                    return query
            return None

    def awaitAnyTermination(self, timeout: float | None = None) -> bool | None:
        if timeout is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout < 0
        ):
            raise ValueError("timeout must be a finite nonnegative number or None")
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
