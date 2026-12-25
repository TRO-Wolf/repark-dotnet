"""Test-only local PKI and independently bound reducer workers for shuffle integration."""

from __future__ import annotations

import hashlib
import shutil
import ssl
import subprocess
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from threading import Thread
from typing import Protocol

import pytest
from repark_dotnet.remote import ReducerServer, RemoteReducerPool, WorkerLimits

RemoteWorkers = tuple[RemoteReducerPool, list[ReducerServer]]


class ServiceFactory(Protocol):
    def __call__(self, count: int = 1, limits: WorkerLimits | None = None) -> RemoteWorkers: ...


@pytest.fixture(scope="session")
def reducer_pki(tmp_path_factory: pytest.TempPathFactory) -> Path:
    if not shutil.which("openssl"):
        pytest.skip("Local mTLS fixtures require OpenSSL")
    root = tmp_path_factory.mktemp("reducer-pki")

    def openssl(*args: str | Path) -> None:
        subprocess.run(["openssl", *map(str, args)], cwd=root, check=True, capture_output=True)

    for authority in ("ca", "other"):
        openssl(
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-keyout",
            f"{authority}.key",
            "-out",
            f"{authority}.pem",
            "-days",
            "2",
            "-subj",
            f"/CN={authority}",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        )
    for name, purpose, authority in (
        ("worker1.test", "serverAuth", "ca"),
        ("worker2.test", "serverAuth", "ca"),
        ("coordinator", "clientAuth", "ca"),
        ("peer", "clientAuth", "ca"),
        ("stranger", "clientAuth", "other"),
    ):
        (root / "leaf.ext").write_text(
            f"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
            f"extendedKeyUsage={purpose}\nsubjectAltName=DNS:{name}\n"
            "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid,issuer\n"
        )
        openssl(
            "req",
            "-new",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-keyout",
            f"{name}.key",
            "-out",
            f"{name}.csr",
            "-subj",
            f"/CN={name}",
        )
        openssl(
            "x509",
            "-req",
            "-in",
            f"{name}.csr",
            "-CA",
            f"{authority}.pem",
            "-CAkey",
            f"{authority}.key",
            "-CAcreateserial",
            "-out",
            f"{name}.pem",
            "-days",
            "2",
            "-extfile",
            "leaf.ext",
        )
    return root


@pytest.fixture
def reducer_services(tmp_path: Path, reducer_pki: Path) -> Iterator[ServiceFactory]:
    from repark_dotnet.remote import ReducerServer, RemoteReducerPool

    with ExitStack() as cleanup:

        def start(count: int = 1, limits: WorkerLimits | None = None) -> RemoteWorkers:
            root = reducer_pki
            der = ssl.PEM_cert_to_DER_cert((root / "coordinator.pem").read_text())
            servers = []
            endpoints = []
            for i in range(count):
                name = f"worker{i + 1}.test"
                server = ReducerServer(
                    ("127.0.0.1", 0),
                    ca=root / "ca.pem",
                    cert=root / f"{name}.pem",
                    key=root / f"{name}.key",
                    coordinator_sha256=[hashlib.sha256(der).hexdigest()],
                    scratch=tmp_path / f"scratch-{name}",
                    limits=limits,
                )
                thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
                thread.start()
                cleanup.callback(server.server_close)
                cleanup.callback(thread.join)
                cleanup.callback(server.shutdown)
                servers.append(server)
                endpoints.append((*server.server_address, name))
            pool = RemoteReducerPool(
                endpoints,
                ca=root / "ca.pem",
                cert=root / "coordinator.pem",
                key=root / "coordinator.key",
                timeout_seconds=10,
            )
            return pool, servers

        yield start


@pytest.fixture
def remote_workers(reducer_services: ServiceFactory) -> RemoteWorkers:
    return reducer_services(count=2)
