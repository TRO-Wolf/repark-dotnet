"""Observe disposable native staging and loopback Moto uploads without changing the client."""

from __future__ import annotations

import ctypes
import logging
import os
import struct
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Lock, Thread
from wsgiref.types import StartResponse, WSGIEnvironment

_EVENT = struct.Struct("iIII")
_CREATE = 0x100
_IS_DIRECTORY = 0x40000000
_OVERFLOW = 0x4000


class StagingObserver:
    """Count native publication workspaces, including ones deleted before a write returns.

    The offline runner is Linux-only. A private TMPDIR makes each observed
    iceberg-publication-* directory one REST staging attempt, including failures.
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self._count = 0
        self._fd = -1

    def __enter__(self) -> StagingObserver:
        self.root.mkdir(mode=0o700)
        libc = ctypes.CDLL(None, use_errno=True)
        libc.inotify_init1.argtypes = [ctypes.c_int]
        libc.inotify_init1.restype = ctypes.c_int
        libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        libc.inotify_add_watch.restype = ctypes.c_int
        self._fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self._fd < 0:
            raise OSError(ctypes.get_errno(), "Cannot observe native staging")
        if libc.inotify_add_watch(self._fd, os.fsencode(self.root), _CREATE) < 0:
            os.close(self._fd)
            self._fd = -1
            raise OSError(ctypes.get_errno(), "Cannot watch native staging directory")
        return self

    @property
    def attempts(self) -> int:
        while True:
            try:
                events = os.read(self._fd, 64 << 10)
            except BlockingIOError:
                return self._count
            offset = 0
            while offset < len(events):
                _, mask, _, length = _EVENT.unpack_from(events, offset)
                offset += _EVENT.size
                name = events[offset : offset + length].rstrip(b"\0")
                offset += length
                if mask & _OVERFLOW:
                    raise RuntimeError("Native staging observation overflowed")
                if mask & _CREATE and mask & _IS_DIRECTORY and name.startswith(b"iceberg-publication-"):
                    self._count += 1

    def __exit__(self, *_: object) -> None:
        os.close(self._fd)
        self._fd = -1


@dataclass
class UploadAttempts:
    data: int = 0
    manifests: int = 0
    deny_next_manifest: bool = False
    denied_manifests: int = 0
    observe: Callable[[str, str, int], None] | None = None
    barrier: Callable[[str, int], bool] | None = None

    @property
    def total(self) -> int:
        return self.data + self.manifests


@contextmanager
def moto_s3() -> Iterator[tuple[str, UploadAttempts]]:
    """Serve the real Moto S3 app and count attempted data/manifest PUT requests.

    Fixture-authored *.metadata.json objects are excluded. Counting HTTP
    requests, rather than resulting keys, also detects repeated uploads.
    """
    # Keep Moto server extras optional for scripts that use only staging observers.
    from moto.moto_server.werkzeug_app import MotoRequestHandler
    from moto.server import create_backend_app
    from werkzeug.serving import make_server

    app = create_backend_app("s3")
    uploads = UploadAttempts()
    lock = Lock()

    def count_upload(environ: WSGIEnvironment, start_response: StartResponse) -> Iterable[bytes]:
        observe = uploads.observe
        path = environ["PATH_INFO"]
        if observe and path.endswith((".parquet", ".avro")):
            if environ.get("REQUEST_METHOD") == "GET":

                def measure(status: str, headers: list[tuple[str, str]], *args: object) -> Callable[[bytes], object]:
                    observe("GET", path, int(dict(headers)["Content-Length"]))
                    return start_response(status, headers)

                return app(environ, measure)
            if environ.get("REQUEST_METHOD") == "PUT":
                observe("PUT", path, int(environ["CONTENT_LENGTH"]))
        if environ.get("REQUEST_METHOD") == "PUT":
            with lock:
                if path.endswith(".parquet"):
                    uploads.data += 1
                elif path.endswith(".avro"):
                    uploads.manifests += 1
                    if uploads.deny_next_manifest:
                        uploads.deny_next_manifest = False
                        uploads.denied_manifests += 1
                        start_response("403 Forbidden", [("Content-Type", "application/xml")])
                        return [b"<Error><Code>AccessDenied</Code></Error>"]
                index, barrier = uploads.total, uploads.barrier
            if barrier is not None and path.endswith((".parquet", ".avro")):
                if barrier("before", index):
                    start_response("503 Service Unavailable", [])
                    return []
                # Buffer only the tiny fixture response, after Moto has made the version visible.
                # Delay headers too, so the native writer cannot proceed to the next request.
                captured: list[tuple[str, list[tuple[str, str]]]] = []

                def hold(status: str, headers: list[tuple[str, str]], *args: object) -> Callable[[bytes], None]:
                    captured.append((status, headers))
                    return lambda _: None

                body = list(app(environ, hold))
                barrier("after", index)
                start_response(*captured[0])
                return body
        return app(environ, start_response)

    # Keep the same HTTP server and request handling as ThreadedMotoServer.
    # The optional manifest rejection affects only this loopback fixture.
    http = make_server("127.0.0.1", 0, count_upload, threaded=True, request_handler=MotoRequestHandler)
    logger = logging.getLogger("werkzeug")
    level = logger.level
    logger.setLevel(logging.ERROR)
    thread = Thread(target=http.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{http.server_port}", uploads
    finally:
        logger.setLevel(level)
        http.shutdown()
        thread.join(timeout=5)
        http.server_close()
        assert not thread.is_alive(), "Moto S3 fixture did not stop"
