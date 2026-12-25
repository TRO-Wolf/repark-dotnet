"""Connection-level timeout and cancellation without external DNS or off-host test traffic."""

from __future__ import annotations

import errno
import socket
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock, Timer
from time import monotonic
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, NoReturn

import pytest
from repark_dotnet import _remote_connect, _remote_wire
from repark_dotnet.jobs import JobError

if TYPE_CHECKING:
    from tests.conftest import ServiceFactory


def test_stalled_dns_is_bounded_by_one_deadline_and_has_no_unbounded_backlog(
    reducer_services: ServiceFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool, _ = reducer_services()
    numeric = pool.endpoints[0]
    target = ("delayed.test", numeric[1], numeric[2])
    started, release = Event(), Event()
    count = 0
    lock = Lock()

    def stalled(*args: Any, **kwargs: Any) -> NoReturn:
        nonlocal count
        with lock:
            count += 1
            if count == 4:
                started.set()
        assert release.wait(4)
        raise socket.gaierror(socket.EAI_AGAIN, "intentionally delayed resolver")

    def connect() -> tuple[str, float]:
        before = monotonic()
        with pytest.raises(JobError) as failure:
            with pool._connection(target, 0.2, lambda: None):
                pytest.fail("Unresolved endpoint connected")
        return failure.value.code, monotonic() - before

    monkeypatch.setattr(_remote_connect.socket, "getaddrinfo", stalled)
    try:
        with ThreadPoolExecutor(4) as submitters:
            attempts = [submitters.submit(connect) for _ in range(4)]
            assert started.wait(1)
            for f in attempts:
                code, elapsed = f.result(timeout=1)
                assert code == "deadline_exceeded" and elapsed < 0.8
        for _ in range(20):
            assert connect()[0] == "remote_unavailable"
        assert count == 4
        # Numeric addresses continue to work while all NSS lookups are outstanding.
        assert pool.ready()[0]["worker"]
    finally:
        release.set()


@pytest.mark.parametrize("phase", ["dns", "handshake"])
def test_connection_setup_observes_cancellation(
    phase: str, reducer_services: ServiceFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool, _ = reducer_services()
    cancel, release = Event(), Event()

    def check() -> None:
        if cancel.is_set():
            raise JobError("cancelled", "Test cancellation")

    def stalled(*_: object, **kwargs: Any) -> NoReturn:
        assert release.wait(4)
        raise socket.gaierror(socket.EAI_AGAIN, "delayed resolver")

    # The idle listening socket completes TCP but sends no TLS handshake records.
    with socket.socket() as idle:
        idle.bind(("127.0.0.1", 0))
        idle.listen()
        host, port = idle.getsockname()
        if phase == "dns":
            monkeypatch.setattr(_remote_connect.socket, "getaddrinfo", stalled)
            host = "delayed.test"
        timer = Timer(0.1, cancel.set)
        timer.start()
        try:
            start = monotonic()
            with pytest.raises(JobError) as failure:
                with pool._connection((host, port, "worker1.test"), 3, check):
                    pytest.fail("Incomplete connection established")
            assert failure.value.code == "cancelled" and monotonic() - start < 0.8
        finally:
            release.set()
            timer.cancel()
            timer.join()


def test_tls_handshake_obeys_total_timeout(reducer_services: ServiceFactory) -> None:
    pool, _ = reducer_services()
    with socket.socket() as idle:
        idle.bind(("127.0.0.1", 0))
        idle.listen()
        start = monotonic()
        with pytest.raises(JobError) as failure:
            with pool._connection((*idle.getsockname(), "worker1.test"), 0.1, lambda: None):
                pytest.fail("Stalled handshake completed")
        assert failure.value.code == "deadline_exceeded" and monotonic() - start < 0.8


def test_address_fallback_consumes_one_monotonic_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = [0.0]
    attempts = []
    targets = [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", i)) for i in (1, 2, 3)]

    class Pending:
        def __init__(self, *_: object) -> None:
            self.closed = False
            attempts.append(self)

        def setblocking(self, _: object) -> None:
            pass

        def connect_ex(self, address: tuple[str, int]) -> int:
            return errno.EINPROGRESS

        def close(self) -> None:
            self.closed = True

    def wait(sock: socket.socket, reading: bool, seconds: float) -> bool:
        clock[0] += seconds
        return False

    monkeypatch.setattr(_remote_connect, "addresses", lambda *args: targets)
    monkeypatch.setattr(_remote_connect, "socket", SimpleNamespace(socket=Pending))
    monkeypatch.setattr(_remote_connect, "wait_io", wait)
    monkeypatch.setattr(_remote_connect, "monotonic", lambda: clock[0])
    monkeypatch.setattr(_remote_wire, "monotonic", lambda: clock[0])
    with pytest.raises(JobError) as failure:
        _remote_connect.connect_tcp("unused", 7443, 6.0, lambda: None)
    assert failure.value.code == "deadline_exceeded"
    assert clock[0] == pytest.approx(6.0) and len(attempts) == 2 and all(sock.closed for sock in attempts)
