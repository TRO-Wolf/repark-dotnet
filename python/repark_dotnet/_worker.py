"""One private native worker per session, with exclusive use until the response ends."""

from __future__ import annotations

import io
import json
import os
import struct
import subprocess
import sys
from collections.abc import Mapping
from contextlib import AbstractContextManager, suppress
from threading import Event, Lock, Timer
from time import monotonic
from typing import NoReturn, cast

from ._transport import QueryError

_HEADER = struct.Struct("<i")
_MAX_CHUNK = 64 << 10
_MAX_REQUEST = 4 << 20


def _dispose(process: subprocess.Popen[bytes], *, idle: bool = False) -> None:
    if idle and process.stdin is not None:
        # At a request boundary, EOF tells the native loop to exit normally.
        with suppress(OSError, subprocess.TimeoutExpired):
            process.stdin.close()
            process.wait(timeout=1)
    # A request may be blocked on either pipe. Interrupt before closing Python's
    # buffered streams, which can otherwise wait forever for a competing reader.
    if process.poll() is None:
        process.kill()
    process.wait()
    for pipe in (process.stdin, process.stdout):
        if pipe is not None:
            with suppress(OSError):
                pipe.close()


class WorkerSlot:
    """Cache at most one process. An overlapping action uses the one-shot protocol."""

    def __init__(self, *, automatic: bool, env: Mapping[str, str] | None = None) -> None:
        self.automatic = automatic
        self._env = dict(env) if env is not None else None
        self._lock = Lock()
        self._pid = os.getpid()
        self._process: subprocess.Popen[bytes] | None = None
        self._command: list[str] = []
        self._busy = False
        self._closed = False

    @property
    def env(self) -> dict[str, str] | None:
        return dict(self._env) if self._env is not None else None

    def start(self, command: list[str], payload: bytes, query_id: str, deadline: float | None) -> WorkerResponse | None:
        if self._pid != os.getpid():
            raise RuntimeError("Create a new QEngine session after fork")
        if len(payload) > _MAX_REQUEST:
            raise QueryError("invalid_query", "Request exceeds 4 MiB.", query_id)
        with self._lock:
            if self._closed:
                raise RuntimeError("This QEngine session is closed")
            if self._busy:
                return None
            if self._process is not None and (self._command != command or self._process.poll() is not None):
                _dispose(self._process)
                self._process = None
            if self._process is None:
                # Query errors travel in bounded response frames, never on stderr.
                self._process = subprocess.Popen(
                    [*command, "--worker"],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    env=self._env,
                )
                # A frame plus its header just exceeds the usual 64 KiB pipe.
                # Permit a bounded amount of read-ahead on Linux. Restricted
                # containers and other platforms retain their normal pipe size.
                if sys.platform == "linux" and self._process.stdout is not None:
                    import fcntl

                    with suppress(OSError):
                        fcntl.fcntl(self._process.stdout, fcntl.F_SETPIPE_SZ, 4 * _MAX_CHUNK)
                self._command = command
            response = WorkerResponse(self, self._process, query_id, deadline)
            self._busy = True
        try:
            response.send(payload)
            return response
        except BaseException:
            response.close()
            raise

    def release(self, reusable: bool) -> None:
        with self._lock:
            self._busy = False
            if self._process is not None and (self._closed or not reusable):
                _dispose(self._process)
                self._process = None

    def close(self) -> None:
        if self._pid != os.getpid():
            return
        with self._lock:
            self._closed = True
            if self._process is None:
                return
            if self._busy:
                # The reader owns the pipe handles until release().
                self._process.kill()
                self._process.wait()
            else:
                _dispose(self._process, idle=True)
                self._process = None

    def __del__(self) -> None:
        self.close()


class WorkerResponse(AbstractContextManager["WorkerResponse"]):
    """Expose only the payload of one framed response to PyArrow.

    A positive length introduces a payload chunk. Zero precedes a success UUID.
    A negative length introduces a terminal JSON error, even after partial IPC.
    """

    def __init__(
        self, slot: WorkerSlot, process: subprocess.Popen[bytes], query_id: str, deadline: float | None
    ) -> None:
        self.closed = False
        self._slot = slot
        self.process = process
        self._query_id = query_id
        self._deadline = deadline
        self._timer: Timer | None = None
        self._expired = Event()
        self._remaining = 0
        self._done = False
        self._verified = False
        self.error: QueryError | None = None
        assert process.stdout is not None
        self._pipe = cast(io.BufferedReader, process.stdout)

    def readable(self) -> bool:
        return True

    def _expire(self) -> None:
        self._expired.set()
        self.process.kill()

    def check_deadline(self) -> None:
        if self._expired.is_set() or (self._deadline is not None and monotonic() >= self._deadline):
            self._fail("deadline_exceeded", "Query exceeded its deadline.")

    def send(self, payload: bytes) -> None:
        if self._deadline is not None:
            self.check_deadline()
            timer = Timer(max(0, self._deadline - monotonic()), self._expire)
            timer.daemon = True
            timer.start()
            self._timer = timer
        pipe = self.process.stdin
        assert pipe is not None
        try:
            pipe.write(_HEADER.pack(len(payload)))
            pipe.write(payload)
            pipe.flush()
        except OSError:
            self._lost()

    def _fail(self, code: str, message: str) -> NoReturn:
        self.error = QueryError(code, message, self._query_id)
        raise self.error

    def _lost(self) -> NoReturn:
        self.check_deadline()
        self._fail("host_failed", "Native worker stopped before completing the query.")

    def _exact(self, count: int) -> bytes:
        try:
            data = self._pipe.read(count)
        except OSError:
            self._lost()
        if len(data) != count:
            self._lost()
        return data

    def _next_chunk(self) -> bool:
        size = _HEADER.unpack(self._exact(_HEADER.size))[0]
        if abs(size) > _MAX_CHUNK:
            self._fail("invalid_response", "Worker response frame exceeds 64 KiB.")
        if size > 0:
            self._remaining = size
            return True
        if size < 0:
            try:
                detail = json.loads(self._exact(-size))
            except (ValueError, RecursionError):
                self._fail("invalid_response", "Malformed worker error frame.")
            if (
                not isinstance(detail, dict)
                or detail.get("queryId") != self._query_id
                or not isinstance(detail.get("code"), str)
                or not isinstance(detail.get("message"), str)
            ):
                self._fail("invalid_response", "Invalid worker error or query ID.")
            self.check_deadline()
            self._verified = True
            self._fail(detail["code"], detail["message"])
        if self._exact(36) != self._query_id.encode("ascii"):
            self._fail("invalid_response", "Worker response has the wrong query ID.")
        self.check_deadline()
        self._done = True
        return False

    def read(self, size: int) -> bytes | memoryview:
        """Read one sized IPC range for PyArrow, which accepts buffer-protocol objects."""
        if self.closed:
            raise ValueError("I/O operation on closed worker response")
        if size < 0:
            raise ValueError("Worker IPC reads must be sized")
        if not size or self._done or (not self._remaining and not self._next_chunk()):
            return b""
        if size <= self._remaining:
            self._remaining -= size
            return self._exact(size)

        # Arrow can hold a reference after the next batch or session close.
        # Give it a fresh allocation and fill across frames without converting
        # to bytes (which would copy the entire message body a second time).
        view = memoryview(bytearray(size))
        offset = 0
        while offset < size:
            if not self._remaining and not self._next_chunk():
                break
            count = min(self._remaining, size - offset)
            try:
                n = self._pipe.readinto(view[offset : offset + count])
            except OSError:
                self._lost()
            if not n:
                self._lost()
            offset += n
            self._remaining -= n
        return view[:offset].toreadonly()

    def finish_arrow(self) -> None:
        # PyArrow also accepts plain EOF. Require IPC EOS *and* the matching
        # worker acknowledgement before making this process available again.
        if self._done or self._remaining or self._next_chunk():
            self._fail("invalid_response", "Missing Arrow end marker or trailing result bytes.")
        self._verified = True

    def text(self) -> str:
        data = bytearray()
        while self._next_chunk():
            data.extend(self._exact(self._remaining))
            self._remaining = 0
        try:
            text = data.decode("utf-8").rstrip()
        except UnicodeDecodeError:
            self._fail("invalid_response", "Worker returned invalid UTF-8.")
        self._verified = True
        return text

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if self._slot._pid != os.getpid():
            return
        if self._timer is not None:
            # Cancel alone cannot stop a callback that has already begun. Wait
            # before handing the worker to another query with a new deadline.
            self._timer.cancel()
            self._timer.join()
        self._slot.release(self._verified and not self._expired.is_set())
        # A traceback held here would keep the completed stream and its session alive.
        self.error = None

    def __exit__(self, *_: object) -> None:
        self.close()
