"""Write batch iterators to Arrow IPC with an optional byte limit and deadline."""

from __future__ import annotations

import io
from collections.abc import Iterable
from pathlib import Path
from time import monotonic

import pyarrow as pa

from ._transport import QueryError


def check_deadline(deadline: float | None, query_id: str | None = None) -> None:
    if deadline is not None and monotonic() >= deadline:
        raise QueryError("deadline_exceeded", "Query exceeded its deadline.", query_id)


class _StageSink:
    def __init__(self, output: io.FileIO, max_bytes: int | None, deadline: float | None, query_id: str | None) -> None:
        self.output = output
        self.max_bytes = max_bytes
        self.deadline = deadline
        self.query_id = query_id
        self.size = 0

    @property
    def closed(self) -> bool:
        return self.output.closed

    def writable(self) -> bool:
        return True

    def write(self, data: bytes | bytearray | memoryview) -> int:
        check_deadline(self.deadline, self.query_id)
        if self.max_bytes is not None and self.size + len(data) > self.max_bytes:
            raise QueryError(
                "resource_limit",
                f"Arrow IPC staging exceeded its {self.max_bytes}-byte limit.",
                self.query_id,
            )
        remaining = memoryview(data)
        while remaining:
            check_deadline(self.deadline, self.query_id)
            count = self.output.write(remaining)
            if not count:
                raise OSError("Arrow IPC stage write made no progress.")
            self.size += count
            remaining = remaining[count:]
        return len(data)


def write_arrow_stage(
    path: Path,
    schema: pa.Schema,
    batches: Iterable[pa.RecordBatch],
    *,
    max_bytes: int | None = None,
    deadline: float | None = None,
    query_id: str | None = None,
) -> int:
    """Return the size of a complete IPC stream. Remove incomplete files on error."""
    if max_bytes is not None and (type(max_bytes) is not int or not 1 <= max_bytes <= 2**63 - 1):
        raise ValueError("max_bytes must be a positive 64-bit integer")
    if not isinstance(schema, pa.Schema):
        raise TypeError("An Arrow stage requires a pyarrow.Schema")
    if not schema.names or len(set(schema.names)) != len(schema.names):
        raise ValueError("Input tables require at least one field and unique field names")
    check_deadline(deadline, query_id)
    output = path.open("xb", buffering=0)
    try:
        with output:
            sink = _StageSink(output, max_bytes, deadline, query_id)
            writer = pa.ipc.new_stream(sink, schema)
            iterator = iter(batches)
            while True:
                check_deadline(deadline, query_id)
                try:
                    batch = next(iterator)
                except StopIteration:
                    break
                check_deadline(deadline, query_id)
                if not isinstance(batch, pa.RecordBatch):
                    raise TypeError("An Arrow stage requires pyarrow.RecordBatch input")
                if not batch.schema.equals(schema):
                    raise ValueError("Arrow batch schema differs from the declared input schema")
                writer.write_batch(batch)
            writer.close()
            check_deadline(deadline, query_id)
            return sink.size
    except BaseException:
        path.unlink(missing_ok=True)
        raise
