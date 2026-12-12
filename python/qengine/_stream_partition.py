"""Opt-in, backpressured partition execution over Arrow IPC pipes."""

from __future__ import annotations

import io
import json
import struct
import subprocess
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from threading import Event, Thread, Timer
from time import monotonic
from typing import NoReturn, cast

import pyarrow as pa

from . import _transport
from ._partition import _request
from ._transport import QueryError

_MAX_REQUEST_BYTES = 4 * 1024 * 1024
_MAX_DIAGNOSTIC_BYTES = 64 * 1024
_EOS = b"\xff\xff\xff\xff\x00\x00\x00\x00"
_INPUT_END = object()


def _remaining(deadline: float, query_id: str) -> float:
    seconds = deadline - monotonic()
    if seconds <= 0:
        raise QueryError("deadline_exceeded", "Partition stream exceeded its deadline.", query_id)
    return seconds


def _require_capability(command: list[str], deadline: float, query_id: str) -> None:
    try:
        result = subprocess.run(
            [*command, "--identity"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=_remaining(deadline, query_id),
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise QueryError("deadline_exceeded", "Partition stream exceeded its deadline.", query_id) from error
    try:
        identity = json.loads(result.stdout)
        if (
            not result.returncode
            and identity.get("protocol") == 3
            and "executePartitionStream" in identity.get("capabilities", ())
        ):
            return
    except (ValueError, TypeError, AttributeError):
        pass
    raise QueryError("unsupported_host", "Native host does not advertise duplex partition execution.", query_id)


class _PartitionStream:
    """Keeps one producer, one result batch in flight, and a bounded stderr tail."""

    def __init__(self, process: subprocess.Popen[bytes], query_id: str, deadline: float) -> None:
        assert process.stdin is not None and process.stdout is not None and process.stderr is not None
        self._process = process
        self._stdin, self._stdout, self._stderr = process.stdin, process.stdout, process.stderr
        self.query_id = query_id
        self._deadline = deadline
        self._closed = Event()
        self._expired = Event()
        self._sent_eos = Event()
        self._errors = bytearray()
        self._input_error: Exception | None = None
        self._reader: pa.RecordBatchReader | None = None
        self._producer: Thread | None = None
        self._diagnostics = Thread(target=self._drain_errors, daemon=True, name="qengine-partition-stderr")
        self._watchdog = Timer(max(0, deadline - monotonic()), self._expire)
        self._watchdog.daemon = True

    def start(
        self, payload: bytes, input_schema: pa.Schema, batches: Iterable[pa.RecordBatch], max_batch_bytes: int
    ) -> None:
        self._diagnostics.start()
        self._watchdog.start()
        self._producer = Thread(
            target=self._write_input,
            args=(payload, input_schema, batches, max_batch_bytes),
            daemon=True,
            name="qengine-partition-input",
        )
        self._producer.start()
        self._output = _transport._IpcOutput(cast(io.BufferedIOBase, self._stdout))
        try:
            self._reader = pa.ipc.open_stream(self._output)
        except (OSError, pa.ArrowException) as error:
            self._fail_read(error)
        self.schema = self._reader.schema
        _remaining(self._deadline, self.query_id)

    def _kill(self) -> None:
        if self._process.poll() is None:
            self._process.kill()

    def _expire(self) -> None:
        self._expired.set()
        self._kill()

    def _drain_errors(self) -> None:
        with self._stderr as pipe:
            while chunk := pipe.read(8192):
                self._errors.extend(chunk)
                del self._errors[:-_MAX_DIAGNOSTIC_BYTES]

    def _write_input(
        self, payload: bytes, schema: pa.Schema, batches: Iterable[pa.RecordBatch], max_batch_bytes: int
    ) -> None:
        try:
            with self._stdin as pipe:
                pipe.write(struct.pack("<I", len(payload)))
                pipe.write(payload)
                # PyArrow's stream writer defers writing the schema until its
                # first batch. Send the standalone IPC messages directly so
                # binding completes even when the input iterator is waiting.
                schema_message = schema.serialize()
                if len(schema_message) > max_batch_bytes:
                    raise QueryError("resource_limit", "Arrow schema exceeds max_batch_bytes.", self.query_id)
                pipe.write(schema_message)
                pipe.flush()
                packets = iter(batches)
                while not self._closed.is_set() and not self._expired.is_set():
                    batch = next(packets, _INPUT_END)
                    if batch is _INPUT_END:
                        pipe.write(_EOS)
                        pipe.flush()
                        self._sent_eos.set()
                        return
                    if not isinstance(batch, pa.RecordBatch) or not batch.schema.equals(schema, check_metadata=True):
                        raise QueryError(
                            "invalid_query", "Input batch schema differs from the partition schema.", self.query_id
                        )
                    if pa.ipc.get_record_batch_size(batch) > max_batch_bytes:
                        raise QueryError("resource_limit", "Arrow batch exceeds max_batch_bytes.", self.query_id)
                    pipe.write(batch.serialize())
                    pipe.flush()
        except BrokenPipeError:
            # The exit status and native diagnostic identify why the host quit.
            pass
        except Exception as error:
            self._input_error = error
            self._kill()

    def __iter__(self) -> _PartitionStream:
        return self

    def __next__(self) -> pa.RecordBatch:
        if self._closed.is_set():
            raise StopIteration
        reader = self._reader
        assert reader is not None
        try:
            _remaining(self._deadline, self.query_id)
            try:
                batch = reader.read_next_batch()
            except StopIteration:
                trailing = self._stdout.read(1)
                if trailing:
                    raise QueryError(
                        "invalid_response", "Trailing bytes follow the Arrow result end marker.", self.query_id
                    )
                self._check_exit()
                if self._output.eof or not self._sent_eos.is_set():
                    raise QueryError("invalid_response", "Missing Arrow end marker.", self.query_id)
                self.close()
                raise
            _remaining(self._deadline, self.query_id)
            return batch
        except (OSError, pa.ArrowException) as error:
            self._fail_read(error)
        except BaseException:
            self.close()
            raise

    def _check_exit(self) -> None:
        status = self._process.wait()
        self._diagnostics.join()
        if self._expired.is_set():
            raise QueryError("deadline_exceeded", "Partition stream exceeded its deadline.", self.query_id)
        _remaining(self._deadline, self.query_id)
        if self._input_error is not None:
            raise self._input_error
        if status:
            raise _transport._engine_error(bytes(self._errors), status, self.query_id)

    def _fail_read(self, error: BaseException) -> NoReturn:
        try:
            self._stdout.close()
            self._check_exit()
            raise QueryError("invalid_response", "Invalid Arrow result stream.", self.query_id) from error
        finally:
            self.close()

    def close(self) -> None:
        if self._closed.is_set():
            return
        self._closed.set()
        self._watchdog.cancel()
        self._kill()
        self._process.wait()
        if self._producer is not None:
            # Killing the host releases pipe I/O. User code blocked inside
            # next() is outside the process and cannot be interrupted here.
            self._producer.join(timeout=0.2)
        with suppress(BrokenPipeError):
            self._stdin.close()
        if self._reader is not None:
            self._reader.close()
        self._stdout.close()
        if self._diagnostics.ident is not None:
            self._diagnostics.join()
        self._stderr.close()


@contextmanager
def stream_partition(
    sql: str,
    schema: pa.Schema,
    batches: Iterable[pa.RecordBatch],
    *,
    timeout_ms: int,
    max_batch_bytes: int = 64 * 1024 * 1024,
) -> Iterator[_PartitionStream]:
    """Stream one input partition without staging the entire partition on disk."""
    request, deadline = _request("executePartitionStream", sql, schema, timeout_ms)
    query_id = request["queryId"]
    if type(max_batch_bytes) is not int or not 1 <= max_batch_bytes <= 2**31 - 1:
        raise ValueError("max_batch_bytes must be a positive 32-bit integer")
    payload = json.dumps(request, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(payload) > _MAX_REQUEST_BYTES:
        raise QueryError("resource_limit", "Partition stream request exceeds 4 MiB.", query_id)
    command = _transport._host_command()
    _require_capability(command, deadline, query_id)
    _remaining(deadline, query_id)
    process = subprocess.Popen(
        [*command, "--stream-partition"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    stream = _PartitionStream(process, query_id, deadline)
    try:
        stream.start(payload, schema, batches, max_batch_bytes)
        yield stream
    finally:
        stream.close()
