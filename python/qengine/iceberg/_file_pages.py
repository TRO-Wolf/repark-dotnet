"""One pinned inventory stream. Each Arrow batch is one bounded page."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Any, cast
from uuid import UUID

import pyarrow as pa

from .. import _transport
from ._types import IcebergFileInfo

_SCHEMA = pa.schema(
    [
        pa.field("file_path", pa.string(), nullable=False),
        pa.field("file_size_in_bytes", pa.int64(), nullable=False),
        pa.field("record_count", pa.int64(), nullable=False),
        pa.field("spec_id", pa.int32(), nullable=False),
        pa.field("content", pa.int32(), nullable=False),
        pa.field("file_format", pa.string(), nullable=False),
    ]
)


class IcebergFilePages(Iterator[tuple[IcebergFileInfo, ...]]):
    """Closeable pages of live data and delete files for a single local, REST or Glue table revision.

    Opening the stream resolves the snapshot. Exhaustion checks the host's terminal
    status. Use a context manager when stopping early or processing can raise.
    """

    def __init__(self, request: Mapping[str, Any], *, env: Mapping[str, str] | None = None) -> None:
        self._page_size: int = request["pageSize"]
        self._max_bytes: int = request["maxPageBytes"]
        if type(self._page_size) is not int or not 1 <= self._page_size <= 65_536:
            raise ValueError("page_size must be an integer between 1 and 65536")
        if type(self._max_bytes) is not int or not 256 <= self._max_bytes <= 16 << 20:
            raise ValueError("max_page_bytes must be an integer between 256 and 16777216")
        self._stream = _transport.BatchStream(request, env=env) if env is not None else _transport.BatchStream(request)
        self._closed = False
        try:
            schema = self._stream.schema
            if not schema.equals(_SCHEMA, check_metadata=False):
                raise ValueError("Unexpected inventory columns")
            metadata = schema.metadata or {}
            self._table_uuid = str(UUID(metadata[b"iceberg.table_uuid"].decode("ascii")))
            snapshot = metadata[b"iceberg.snapshot_id"].decode("ascii")
            self._snapshot_id = None if snapshot == "none" else int(snapshot)
            if self._snapshot_id is not None and not 0 < self._snapshot_id < 2**63:
                raise ValueError("Invalid snapshot ID")
            if request["snapshotId"] is not None and self._snapshot_id != request["snapshotId"]:
                raise ValueError("Inventory snapshot differs from the requested snapshot")
            self._metadata_sha256 = metadata[b"iceberg.metadata_sha256"].decode("ascii").lower()
            if len(self._metadata_sha256) != 64 or len(bytes.fromhex(self._metadata_sha256)) != 32:
                raise ValueError("Invalid metadata digest")
        except (ValueError, KeyError, TypeError) as error:
            self.close()
            raise _transport.QueryError(
                "invalid_response", "Invalid Iceberg inventory header", self._stream.query_id
            ) from error

    @property
    def table_uuid(self) -> str:
        return self._table_uuid

    @property
    def snapshot_id(self) -> int | None:
        return self._snapshot_id

    @property
    def metadata_sha256(self) -> str:
        return self._metadata_sha256

    def __next__(self) -> tuple[IcebergFileInfo, ...]:
        if self._closed:
            raise StopIteration
        try:
            batch = next(self._stream)
            if (
                self._snapshot_id is None
                or not 0 < batch.num_rows <= self._page_size
                or batch.nbytes > self._max_bytes
                or any(column.null_count for column in batch.columns)
            ):
                raise _transport.QueryError("invalid_response", "Invalid Iceberg file page", self._stream.query_id)
            return tuple(cast(list[IcebergFileInfo], batch.to_pylist()))
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        """Release the host and any unread pages. Safe to call after exhaustion."""
        if not self._closed:
            self._closed = True
            self._stream.close()

    def __enter__(self) -> IcebergFilePages:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
