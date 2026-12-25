"""Run the native schema-only and bounded partition actions."""

from __future__ import annotations

import json
from base64 import b64encode
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import TypedDict
from uuid import uuid4

import pyarrow as pa

from ._staging import check_deadline, write_arrow_stage
from ._transport import BatchStream, QueryError


class _PartitionRequestCore(TypedDict):
    version: int
    queryId: str
    action: str
    sql: str
    options: dict[str, int]


class _PartitionRequest(_PartitionRequestCore, total=False):
    inputSchema: str
    includeRequiredColumns: bool
    sources: dict[str, str]


_REQUIRED_ORDINALS = b"repark.partition.required_ordinals"
_LEGACY_REQUIRED_ORDINALS = b"qengine.partition.required_ordinals"


def _request(action: str, sql: str, schema: pa.Schema, timeout_ms: int) -> tuple[_PartitionRequest, float]:
    if type(timeout_ms) is not int or not 1 <= timeout_ms <= 2**31 - 1:
        raise ValueError("timeout_ms must be a positive 32-bit integer")
    if not isinstance(sql, str) or not sql.strip():
        raise ValueError("sql must be a nonempty query string")
    if not isinstance(schema, pa.Schema):
        raise TypeError("Partition input requires a pyarrow.Schema")
    return {
        "version": 3,
        "queryId": str(uuid4()),
        "action": action,
        "sql": sql,
        "options": {"timeoutMilliseconds": timeout_ms},
    }, monotonic() + timeout_ms / 1000


def _open_stream(request: _PartitionRequest, deadline: float) -> BatchStream:
    check_deadline(deadline, request["queryId"])
    request["options"]["timeoutMilliseconds"] = max(1, ceil((deadline - monotonic()) * 1000))
    return BatchStream(request, deadline=deadline)


def analyze_partition(sql: str, schema: pa.Schema, *, timeout_ms: int) -> pa.Schema:
    """Bind against an Arrow schema and verify that the host returns a complete schema-only stream."""
    return _analyze(sql, schema, timeout_ms, include_required=False)[0]


def analyze_partition_columns(sql: str, schema: pa.Schema, *, timeout_ms: int) -> tuple[pa.Schema, tuple[int, ...]]:
    """Return a typed output schema and the required input column ordinals in input order."""
    return _analyze(sql, schema, timeout_ms, include_required=True)


def _analyze(
    sql: str, schema: pa.Schema, timeout_ms: int, *, include_required: bool
) -> tuple[pa.Schema, tuple[int, ...]]:
    request, deadline = _request("analyzePartition", sql, schema, timeout_ms)
    request["inputSchema"] = b64encode(schema.serialize()).decode("ascii")
    if include_required:
        request["includeRequiredColumns"] = True
    with _open_stream(request, deadline) as stream:
        if next(stream, None) is not None:
            raise QueryError("invalid_response", "Partition analysis returned an unexpected batch.", stream.query_id)
        output = stream.schema
    if not include_required:
        return output, ()
    metadata = dict(output.metadata or {})
    try:
        key = _REQUIRED_ORDINALS if _REQUIRED_ORDINALS in metadata else _LEGACY_REQUIRED_ORDINALS
        result = json.loads(metadata.pop(key))
        ordinals = result["ordinals"]
        previous = result["previous"]
        if (
            not isinstance(ordinals, list)
            or any(type(index) is not int or not 0 <= index < len(schema) for index in ordinals)
            or ordinals != sorted(set(ordinals))
            or previous is not None
            and not isinstance(previous, str)
        ):
            raise ValueError("Invalid analysis column ordinals")
        if previous is not None:
            metadata[key] = previous.encode("utf-8")
    except (KeyError, ValueError, TypeError) as error:
        raise QueryError(
            "invalid_response", "Partition analysis omitted valid required columns.", stream.query_id
        ) from error
    return output.with_metadata(metadata or None), tuple(ordinals)


@contextmanager
def execute_partition(
    sql: str, schema: pa.Schema, batches: Iterable[pa.RecordBatch], *, max_stage_bytes: int, timeout_ms: int
) -> Iterator[tuple[BatchStream, int]]:
    """Stage one task attempt and stream native results until completion or context exit."""
    request, deadline = _request("executePartition", sql, schema, timeout_ms)
    if type(max_stage_bytes) is not int or not 1 <= max_stage_bytes <= 2**63 - 1:
        raise ValueError("max_stage_bytes must be a positive 64-bit integer")
    with _partition_stage(request, schema, batches, max_stage_bytes, deadline) as (path, staged_bytes):
        request["sources"] = {"input": str(path)}
        with _open_stream(request, deadline) as stream:
            yield stream, staged_bytes


@contextmanager
def _partition_stage(
    request: _PartitionRequest,
    schema: pa.Schema,
    batches: Iterable[pa.RecordBatch],
    max_stage_bytes: int,
    deadline: float,
) -> Iterator[tuple[Path, int]]:
    try:
        scratch = TemporaryDirectory(prefix="repark-partition-")
    except OSError as error:
        raise QueryError("io_error", "Could not create Arrow partition staging.", request["queryId"]) from error
    with scratch as directory:
        path = Path(directory).resolve() / "input.arrows"
        try:
            size = write_arrow_stage(
                path, schema, batches, max_bytes=max_stage_bytes, deadline=deadline, query_id=request["queryId"]
            )
        except OSError as error:
            raise QueryError("io_error", "Could not write Arrow partition staging.", request["queryId"]) from error
        yield path, size
