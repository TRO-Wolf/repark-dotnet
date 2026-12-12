"""Bounded control frames and exact-length binary transfers on an authenticated TLS socket."""

from __future__ import annotations

import hashlib
import json
import math
import re
import select
import socket
import ssl
import struct
from collections.abc import Callable, Mapping
from time import monotonic
from typing import BinaryIO

from ._job_checkpoint import JobError, encoded

CHUNK = 64 * 1024
MAX_HEADER = 64 * 1024
SHA256 = re.compile(r"[0-9a-f]{64}\Z")


def remaining(deadline: float, check: Callable[[], object]) -> float:
    check()
    seconds = deadline - monotonic()
    if seconds <= 0:
        raise JobError("deadline_exceeded", "Remote setup, transfer or execution exceeded its deadline")
    return seconds


def wait_io(sock: socket.socket, reading: bool, seconds: float) -> bool:
    poll = select.poll()
    poll.register(sock, select.POLLIN if reading else select.POLLOUT)
    return bool(poll.poll(max(1, math.ceil(seconds * 1000))))


class Wire:
    def __init__(self, sock: ssl.SSLSocket, deadline: float, check: Callable[[], object]) -> None:
        self.sock = sock
        self.sock.setblocking(False)
        self.deadline = deadline
        self.check = check

    def remaining(self) -> float:
        return remaining(self.deadline, self.check)

    def _wait(self, reading: bool) -> None:
        timeout = min(0.2, self.remaining())
        wait_io(self.sock, reading, timeout)

    def receive(self, size: int) -> bytes:
        while True:
            self.remaining()
            try:
                data = self.sock.recv(size)
                if not data:
                    raise ConnectionError("Remote connection ended during transfer")
                return data
            except ssl.SSLWantReadError:
                self._wait(True)
            except ssl.SSLWantWriteError:
                self._wait(False)

    def send(self, data: bytes) -> None:
        view = memoryview(data)
        while view:
            self.remaining()
            try:
                count = self.sock.send(view)
                if count == 0:
                    raise ConnectionError("Remote connection closed during send")
                view = view[count:]
            except ssl.SSLWantReadError:
                self._wait(True)
            except ssl.SSLWantWriteError:
                self._wait(False)

    def _exact(self, length: int) -> bytearray:
        buffer = bytearray()
        while len(buffer) < length:
            buffer.extend(self.receive(length - len(buffer)))
        return buffer

    def header(self) -> dict[str, object]:
        (length,) = struct.unpack("!I", self._exact(4))
        if not 0 < length <= MAX_HEADER:
            raise JobError("invalid_request", "Control frame length is outside the protocol limit")
        try:
            message = json.loads(self._exact(length))
        except (ValueError, UnicodeError, RecursionError) as error:
            raise JobError("invalid_request", "Invalid reducer control JSON") from error
        if not isinstance(message, dict):
            raise JobError("invalid_request", "Expected a reducer control object")
        return message

    def send_header(self, message: Mapping[str, object]) -> None:
        data = encoded(message)
        if len(data) > MAX_HEADER:
            raise JobError("invalid_request", "Reducer control frame is too large")
        self.send(struct.pack("!I", len(data)) + data)

    def receive_file(self, stream: BinaryIO, size: int, expected_hash: str) -> None:
        digest = hashlib.sha256()
        remaining = size
        while remaining:
            chunk = self.receive(min(CHUNK, remaining))
            stream.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
        if digest.hexdigest() != expected_hash:
            raise JobError("integrity_error", "Transferred Arrow IPC checksum differs")

    def send_file(self, stream: BinaryIO, size: int) -> None:
        remaining = size
        while remaining:
            chunk = stream.read(min(CHUNK, remaining))
            if not chunk:
                raise JobError("integrity_error", "Source ended before its declared transfer length")
            self.send(chunk)
            remaining -= len(chunk)
        if stream.read(1):
            raise JobError("integrity_error", "Source exceeds its declared transfer length")

    def check_client(self) -> None:
        self.remaining()
        # There are no further client messages after the declared upload. A closed
        # client should release native execution and its scratch directory promptly.
        try:
            extra = self.sock.recv(1)
        except (ssl.SSLWantReadError, ssl.SSLWantWriteError):
            return
        if extra:
            raise JobError("invalid_request", "Unexpected data after the input stream")
        raise ConnectionError("Coordinator disconnected")
