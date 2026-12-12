"""Interruptible TLS client connection setup for a single absolute reducer deadline."""

from __future__ import annotations

import errno
import socket
import ssl
from collections.abc import Callable, Sequence
from threading import BoundedSemaphore, Event, Thread
from time import monotonic

from ._job_checkpoint import JobError
from ._remote_wire import remaining, wait_io

_SocketAddress = tuple[str, int] | tuple[str, int, int, int] | tuple[int, bytes]
_Address = tuple[int, int, int, str, _SocketAddress]


# System NSS resolver calls cannot be interrupted safely in Python. A cancelled
# lookup keeps its slot until the resolver returns. There is no pending queue.
_RESOLVER_SLOTS = BoundedSemaphore(4)


def addresses(host: str, port: int, deadline: float, check: Callable[[], object]) -> Sequence[_Address]:
    remaining(deadline, check)
    for family, target in ((socket.AF_INET, (host, port)), (socket.AF_INET6, (host, port, 0, 0))):
        try:
            socket.inet_pton(family, host)
            return [(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", target)]
        except OSError:
            pass

    if not _RESOLVER_SLOTS.acquire(blocking=False):
        raise JobError("remote_unavailable", "Worker DNS resolver capacity is occupied", retryable=True)
    done = Event()
    result: list[Sequence[_Address] | Exception] = []

    def lookup() -> None:
        try:
            result.append(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP))
        except Exception as exc:
            result.append(exc)
        finally:
            _RESOLVER_SLOTS.release()
            done.set()

    try:
        Thread(target=lookup, name="qengine-dns", daemon=True).start()
    except RuntimeError as exc:
        _RESOLVER_SLOTS.release()
        raise JobError("remote_unavailable", "Cannot start worker DNS lookup", retryable=True) from exc
    while not done.wait(min(0.05, remaining(deadline, check))):
        pass
    remaining(deadline, check)
    resolved = result[0]
    if isinstance(resolved, Exception):
        raise resolved
    return resolved


def connect_tcp(host: str, port: int, deadline: float, check: Callable[[], object]) -> socket.socket:
    error = OSError(errno.EHOSTUNREACH, "Worker address has no TCP endpoints")
    for family, kind, protocol, _, address in addresses(host, port, deadline, check):
        remaining(deadline, check)
        try:
            sock = socket.socket(family, kind, protocol)
        except OSError as exc:
            error = exc
            continue
        connected = False
        try:
            sock.setblocking(False)
            status = sock.connect_ex(address)
            if status in (errno.EINPROGRESS, errno.EWOULDBLOCK, errno.EALREADY, errno.EINTR):
                # Limit an individual address without restarting the attempt clock.
                address_deadline = min(deadline, monotonic() + 5)
                while True:
                    timeout = min(0.05, remaining(deadline, check), max(0, address_deadline - monotonic()))
                    if timeout == 0:
                        status = errno.ETIMEDOUT
                        break
                    if wait_io(sock, False, timeout):
                        status = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                        break
            if status not in (0, errno.EISCONN):
                error = OSError(status, f"Cannot connect to worker endpoint {address}")
                continue
            connected = True
            return sock
        except OSError as exc:
            error = exc
        finally:
            if not connected:
                sock.close()
    remaining(deadline, check)
    raise error


def handshake(sock: ssl.SSLSocket, deadline: float, check: Callable[[], object]) -> None:
    # Slow or silent peers are given at most five seconds of the remaining budget.
    phase_deadline = min(deadline, monotonic() + 5)
    while True:
        timeout = min(0.05, remaining(deadline, check), max(0, phase_deadline - monotonic()))
        if timeout == 0:
            remaining(deadline, check)
            raise TimeoutError("Worker TLS handshake timed out")
        try:
            sock.do_handshake()
            return
        except ssl.SSLWantReadError:
            wait_io(sock, True, timeout)
        except ssl.SSLWantWriteError:
            wait_io(sock, False, timeout)
