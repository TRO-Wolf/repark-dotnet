"""Mutually authenticated, bounded remote reducers for RePark hash shuffle jobs."""

from __future__ import annotations

import argparse
import errno
import hashlib
import logging
import math
import os
import socket
import socketserver
import ssl
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from threading import BoundedSemaphore, Lock
from time import monotonic, sleep
from typing import TypedDict, TypeGuard, cast
from uuid import uuid4

import pyarrow as pa

from . import _transport, jobs
from ._job_checkpoint import JobError, arrow_rows, attempt_dir, digest, owned_uuid, reap_abandoned
from ._remote_connect import connect_tcp, handshake
from ._remote_wire import SHA256, Wire

_Path = str | os.PathLike[str]
_Endpoint = tuple[str, int, str]


class _WorkerIdentity(TypedDict):
    engine: jobs._EngineIdentity
    binarySha256: str
    buildSha256: str


class _FileInfo(TypedDict):
    bytes: int
    rows: int
    sha256: str


class _ReadyWorker(_WorkerIdentity):
    worker: str
    workerHost: str
    servicePid: int
    operations: list[str]


class _TransferTiming(TypedDict):
    bucket: int
    attempt_index: int
    worker: str
    operation: str
    uploaded_arrow_bytes: int
    downloaded_arrow_bytes: int
    connect_seconds: float
    upload_ready_seconds: float
    upload_seconds: float
    result_wait_seconds: float
    download_seconds: float
    output_fsync_seconds: float
    output_validation_seconds: float


def _integer(value: object, name: str, minimum: int = 1, maximum: int = 2**63 - 1) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise JobError("invalid_request", f"{name} must be an integer between {minimum} and {maximum}")
    return value


def _timeout(value: float) -> float:
    if type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= 86400:
        raise ValueError("timeout_seconds must be positive and at most 86400")
    return value


def _file_info(message: object, limit: int) -> tuple[int, int, str]:
    if not isinstance(message, dict) or set(message) != {"bytes", "rows", "sha256"}:
        raise JobError("invalid_request", "Expected Arrow byte length, row count and SHA-256")
    size = _integer(message["bytes"], "bytes")
    rows = _integer(message["rows"], "rows", minimum=0)
    if size > limit:
        raise JobError("resource_limit", f"Arrow transfer length exceeds the {limit}-byte cap")
    sha = message["sha256"]
    if not isinstance(sha, str) or not SHA256.fullmatch(sha):
        raise JobError("invalid_request", "Expected lowercase SHA-256")
    return size, rows, sha


def _output_budget(input_bytes: int, cap: int, transfer_cap: int) -> int:
    available = transfer_cap - input_bytes
    if available <= 0:
        raise JobError("resource_limit", "Combined input bytes exhaust the transfer limit before the result")
    return min(cap, available)


def _verify_rows(path: Path, expected_rows: int, check: Callable[[], object]) -> None:
    try:
        rows = arrow_rows(path, check)
    except pa.ArrowException as exc:
        raise JobError("invalid_output", "Transfer contains invalid Arrow IPC data") from exc
    if rows != expected_rows:
        raise JobError("integrity_error", "Transferred Arrow row count differs")


def _valid_name(name: object) -> TypeGuard[str]:
    return isinstance(name, str) and 0 < len(name) <= 1024 and all(ord(c) >= 32 for c in name)


def _check_keys(keys: object) -> list[str]:
    if (
        not isinstance(keys, list)
        or not 1 <= len(keys) <= 256
        or not all(_valid_name(key) for key in keys)
        or len(set(keys)) != len(keys)
    ):
        raise JobError("invalid_request", "Supply one to 256 unique named keys")
    return keys


def _plan(groups: object, measures: object) -> dict[str, object]:
    groups = _check_keys(groups)
    if not isinstance(measures, list) or len(measures) > 256:
        raise JobError("invalid_request", "A reducer supports up to 256 named aggregates")
    names = set(groups)
    for m in measures:
        if not isinstance(m, dict):
            raise JobError("invalid_request", "Expected a named aggregate over source columns or COUNT(*)")
        fn = m.get("fn")
        fields = set(m)
        ordered = fn in ("min_by", "max_by")
        if (
            fn not in ("count", "merge_count", "sum", "avg", "min", "max", "min_by", "max_by")
            or fields not in ({"fn", "name"}, {"fn", "name", "column"}, {"fn", "name", "column", "orderBy"})
            or not _valid_name(m["name"])
            or m["name"] in names
            or ("column" in m and not _valid_name(m["column"]))
            or ("column" not in m and fn != "count")
            or ordered != ("orderBy" in m)
            or (ordered and not _valid_name(m["orderBy"]))
        ):
            raise JobError("invalid_request", "Expected a named aggregate over source columns or COUNT(*)")
        names.add(m["name"])
    return {"op": "aggregate", "input": {"op": "scan", "name": "input"}, "keys": groups, "metrics": measures}


def _join_plan(keys: object, how: object) -> dict[str, object]:
    keys = _check_keys(keys)
    if how not in ("inner", "left"):
        raise JobError("invalid_request", "Remote equijoins support inner or left")
    return {
        "op": "join",
        "keys": keys,
        "how": how,
        "left": {"op": "scan", "name": "left_input"},
        "right": {"op": "scan", "name": "right_input"},
    }


def _identity() -> tuple[list[str], _WorkerIdentity]:
    command = _transport._host_command()
    build = jobs._engine_build(command, lambda: None)
    if "identity" not in build:
        raise JobError("engine_identity", "Remote reducers require the standard RePark.Cli host")
    return command, {
        "engine": build["identity"],
        "binarySha256": digest(Path(command[-1])),
        "buildSha256": build["sha256"],
    }


def _probe_native_reducer(command: list[str], scratch: Path) -> None:
    """Exercise the actual execution path before accepting any socket connections."""
    key = "東京 / été"
    amount = pa.decimal128(28, 7)
    table = pa.table(
        {
            "region": pa.array([key, key, None]),
            "amount": pa.array([Decimal("123456789012345678901.0000001"), Decimal("-0.0000002"), None], type=amount),
        }
    )
    metrics = [{"fn": "sum", "column": "amount", "name": "total"}, {"fn": "count", "name": "n"}]
    expected = {key: (Decimal("123456789012345678900.9999999"), 2), None: (None, 1)}
    try:
        with attempt_dir(scratch, str(uuid4())) as (stage, lease):
            path = stage / "input.arrows"
            with pa.ipc.new_stream(str(path), table.schema) as writer:
                writer.write_table(table)
            native = {
                "version": 3,
                "queryId": str(uuid4()),
                "action": "execute",
                "plan": _plan(["region"], metrics),
                "sources": {"input": str(path)},
                "options": {"batchSize": 2, "timeoutMilliseconds": 30000, "spillDirectory": str(stage)},
            }
            jobs._execute(command, native, stage, lease, lambda: None, 30, 65536)
            output = stage / "result.arrows"
            _verify_rows(output, 2, lambda: None)
            with pa.ipc.open_stream(output) as reader:
                result = reader.read_all()
            schema = pa.schema(
                [
                    pa.field("region", pa.string()),
                    pa.field("total", pa.decimal128(38, 7)),
                    pa.field("n", pa.int64(), nullable=False),
                ]
            )
            if (
                not result.schema.equals(schema)
                or {r["region"]: (r["total"], r["n"]) for r in result.to_pylist()} != expected
            ):
                raise ValueError("Native UTF-8 grouping or exact decimal sum differs from the expected result")
    except (JobError, OSError, ValueError, pa.ArrowException) as exc:
        raise JobError("worker_startup", f"Native grouped-reducer startup probe failed: {exc}") from exc


def _context(ca: _Path, cert: _Path, key: _Path, *, server: bool) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.verify_mode = ssl.CERT_REQUIRED
    if not server:
        context.hostname_checks_common_name = False
    context.load_verify_locations(cafile=ca)
    context.load_cert_chain(cert, key)
    return context


@dataclass(frozen=True)
class WorkerLimits:
    max_input_bytes: int = 1024**3
    max_output_bytes: int = 1024**3
    max_memory_bytes: int = 256 * 1024**2
    max_spill_bytes: int = 1024**3
    max_state_rows: int = 1_000_000
    max_batch_size: int = 65536
    max_concurrency: int = 4
    timeout_seconds: float = 120
    max_transfer_bytes: int = 3 * 1024**3
    max_scratch_bytes: int = 16 * 1024**3

    def __post_init__(self) -> None:
        _timeout(self.timeout_seconds)
        for name, value in vars(self).items():
            if name != "timeout_seconds":
                maximum = 2**31 - 1 if name in ("max_batch_size", "max_state_rows") else 2**63 - 1
                _integer(value, name, maximum=maximum)

    def options(self, requested: object) -> tuple[dict[str, int], bool]:
        caps = {
            "batchSize": self.max_batch_size,
            "maxStateRows": self.max_state_rows,
            "maxMemoryBytes": self.max_memory_bytes,
            "maxSpillBytes": self.max_spill_bytes,
            "timeoutMilliseconds": max(1, int(self.timeout_seconds * 1000)),
            "maxOutputBytes": self.max_output_bytes,
        }
        if not isinstance(requested, dict) or requested.keys() - (caps.keys() | {"spill"}):
            raise JobError("invalid_request", "Unknown remote reducer option")
        if type(requested.get("spill", False)) is not bool:
            raise JobError("invalid_request", "spill must be boolean")
        effective = {k: min(limit, _integer(requested.get(k, limit), k)) for k, limit in caps.items()}
        return effective, requested.get("spill", False)


class ReducerServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    """Linux/POSIX worker. Admission bounds handshakes, transfers and execution together."""

    allow_reuse_address = True
    daemon_threads = False

    def __init__(
        self,
        address: tuple[str, int],
        *,
        ca: _Path,
        cert: _Path,
        key: _Path,
        coordinator_sha256: Iterable[str],
        scratch: _Path,
        limits: WorkerLimits | None = None,
    ) -> None:
        self.limits = limits or WorkerLimits()
        self.slots = BoundedSemaphore(self.limits.max_concurrency)
        self._scratch_lock = Lock()
        self._scratch_reserved = 0
        self.context = _context(ca, cert, key, server=True)
        self.pins = frozenset(coordinator_sha256)
        if not self.pins or not all(isinstance(pin, str) and SHA256.fullmatch(pin) for pin in self.pins):
            raise ValueError("Supply approved coordinator certificate fingerprints as lowercase SHA-256")
        self.command, self.identity = _identity()
        self.location = {
            "workerHost": socket.gethostname(),
            "servicePid": os.getpid(),
            "operations": ["reduce", "join"],
        }
        self.scratch = Path(scratch).resolve()
        self.scratch.mkdir(parents=True, exist_ok=True, mode=0o700)
        # A previous service may have just died. Its guardian retains the lease
        # while reaping the native process. Treat remaining bytes as occupied.
        deadline = monotonic() + 5
        while True:
            reap_abandoned(self.scratch)
            if not any(owned_uuid(p.name, ".attempt-") and p.is_dir() for p in self.scratch.glob(".attempt-*")):
                break
            if monotonic() >= deadline:
                raise JobError("worker_startup", "Scratch has live prior attempts; use a dedicated worker directory")
            sleep(0.05)
        _probe_native_reducer(self.command, self.scratch)
        super().__init__(address, _Handler)

    @contextmanager
    def reserve_scratch(self, size: int) -> Iterator[None]:
        maximum = self.limits.max_scratch_bytes
        if size > maximum:
            raise JobError(
                "resource_limit", f"Input bytes plus output and spill budgets exceed {maximum} scratch bytes"
            )
        with self._scratch_lock:
            if self._scratch_reserved + size > maximum:
                raise JobError("worker_busy", "Concurrent attempts hold the worker scratch budget", retryable=True)
            self._scratch_reserved += size
        try:
            yield
        finally:
            with self._scratch_lock:
                self._scratch_reserved -= size

    def process_request(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: tuple[str, int]
    ) -> None:
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: tuple[str, int]
    ) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


class _Handler(socketserver.BaseRequestHandler):
    request: socket.socket
    server: ReducerServer

    def handle(self) -> None:
        server = self.server
        deadline = monotonic() + server.limits.timeout_seconds
        self.request.settimeout(min(5, server.limits.timeout_seconds))
        try:
            with server.context.wrap_socket(self.request, server_side=True) as sock:
                wire = Wire(sock, deadline, lambda: None)
                self.sending_result = False
                try:
                    if hashlib.sha256(cast(bytes, sock.getpeercert(binary_form=True))).hexdigest() not in server.pins:
                        raise JobError("unauthorized", "Coordinator certificate is outside the worker allowlist")
                    wire.send_header({"status": "connected", **server.identity})
                    request = wire.header()
                    if type(request.get("version")) is not int or request["version"] != 1:
                        raise JobError("invalid_request", "Expected remote reducer protocol version 1")
                    if request == {"version": 1, "action": "ready"}:
                        wire.send_header({"status": "ready", **server.identity, **server.location})
                        return
                    self._execute(request, wire)
                except JobError as exc:
                    if not self.sending_result:
                        if exc.code == "deadline_exceeded":
                            # The attempt has already released its files and native process.
                            # Allow one short best-effort terminal status on the socket.
                            wire.deadline = max(wire.deadline, monotonic() + 0.1)
                        wire.send_header(
                            {
                                "status": "error",
                                "code": exc.code,
                                "message": str(exc)[:1024],
                                "retryable": exc.retryable,
                            }
                        )
                except (pa.ArrowException, ValueError) as exc:
                    if not self.sending_result:
                        wire.send_header({"status": "error", "code": "invalid_input", "message": str(exc)[:1024]})
                except OSError as exc:
                    if self.sending_result or isinstance(exc, (ConnectionError, ssl.SSLError)):
                        raise
                    code = "resource_limit" if exc.errno in (errno.ENOSPC, errno.EDQUOT) else "worker_io"
                    wire.send_header({"status": "error", "code": code, "message": "Worker filesystem operation failed"})
        except (OSError, JobError):
            logging.getLogger("repark_dotnet.remote").debug("Worker connection ended", exc_info=True)

    def _execute(self, request: Mapping[str, object], wire: Wire) -> None:
        server = self.server
        names: tuple[str, ...]
        common = {"version", "action", "build", "options"}
        if request.get("action") == "reduce" and set(request) == common | {"groups", "measures", "input"}:
            plan = _plan(request["groups"], request["measures"])
            names = ("input",)
        elif request.get("action") == "join" and set(request) == common | {"keys", "how", "left_input", "right_input"}:
            plan = _join_plan(request["keys"], request["how"])
            names = ("left_input", "right_input")
        else:
            raise JobError("invalid_request", "Expected a grouped reducer, two-input equijoin or readiness request")
        if request["build"] != server.identity:
            raise JobError("engine_identity", "Coordinator and worker engine builds differ")
        options, spill = server.limits.options(request["options"])
        wire.deadline = min(wire.deadline, monotonic() + options["timeoutMilliseconds"] / 1000)
        output_cap = options.pop("maxOutputBytes")
        files = {name: _file_info(request[name], server.limits.max_input_bytes) for name in names}
        total = sum(size for size, _, _ in files.values())
        output_cap = _output_budget(total, output_cap, server.limits.max_transfer_bytes)
        reservation = total + output_cap + (options["maxSpillBytes"] if spill else 0)
        reap_abandoned(server.scratch)
        with server.reserve_scratch(reservation), attempt_dir(server.scratch, str(uuid4())) as (stage, lease):
            sources = {}
            for name, (size, rows, sha) in files.items():
                # A join client waits for the left stream to pass integrity checks before sending the right.
                header: dict[str, object] = {"status": "upload", **server.identity}
                if request["action"] == "join":
                    header["side"] = name
                wire.send_header(header)
                path = stage / f"{name}.arrows"
                with path.open("xb") as destination:
                    wire.receive_file(destination, size, sha)
                _verify_rows(path, rows, wire.check_client)
                sources[name] = str(path)
            if spill:
                scratch = stage / "spill"
                scratch.mkdir(mode=0o700)
            native_options = {**options, "spillDirectory": str(scratch)} if spill else options
            timeout = min(wire.remaining(), options["timeoutMilliseconds"] / 1000)
            native = {
                "version": 3,
                "queryId": str(uuid4()),
                "action": "execute",
                "options": native_options,
                "sources": sources,
                "plan": plan,
            }
            jobs._execute(server.command, native, stage, lease, wire.check_client, timeout, output_cap)
            output = stage / "result.arrows"
            result: _FileInfo = {
                "bytes": output.stat().st_size,
                "rows": arrow_rows(output, wire.check_client),
                "sha256": digest(output, wire.check_client),
            }
            self.sending_result = True
            wire.send_header({"status": "result", **result})
            with output.open("rb") as source:
                wire.send_file(source, result["bytes"])


class RemoteReducerPool:
    """Select a trusted worker by bucket and retry number.

    An optional transfer observer receives coordinator timings for each successful
    operation, including overlapping calls from reducer threads.
    """

    def __init__(
        self,
        endpoints: Iterable[tuple[str, int] | _Endpoint],
        *,
        ca: _Path,
        cert: _Path,
        key: _Path,
        timeout_seconds: float = 180,
        max_input_bytes: int = 1024**3,
        max_output_bytes: int = 1024**3,
        max_transfer_bytes: int = 3 * 1024**3,
        transfer_observer: Callable[[_TransferTiming], None] | None = None,
    ) -> None:
        self.endpoints = []
        for endpoint in endpoints:
            if len(endpoint) not in (2, 3):
                raise ValueError("An endpoint is (host, port) or (host, port, TLS server name)")
            host, port = endpoint[0], endpoint[1]
            name = endpoint[2] if len(endpoint) == 3 else host
            if not all(isinstance(x, str) and x for x in (name, host)):
                raise ValueError("Worker address and TLS server name must be nonempty")
            _integer(port, "port", maximum=65535)
            self.endpoints.append((host, port, name))
        if not self.endpoints:
            raise ValueError("Supply at least one remote worker")
        self.timeout_seconds = _timeout(timeout_seconds)
        self.max_input_bytes = _integer(max_input_bytes, "max_input_bytes")
        self.max_output_bytes = _integer(max_output_bytes, "max_output_bytes")
        self.max_transfer_bytes = _integer(max_transfer_bytes, "max_transfer_bytes")
        self.transfer_observer = transfer_observer
        self.context = _context(ca, cert, key, server=False)
        _, self.identity = _identity()

    @contextmanager
    def _connection(self, endpoint: _Endpoint, timeout: float, check: Callable[[], object]) -> Iterator[Wire]:
        host, port, name = endpoint
        check()
        deadline = monotonic() + timeout
        try:
            with connect_tcp(host, port, deadline, check) as raw:
                with self.context.wrap_socket(raw, server_hostname=name, do_handshake_on_connect=False) as sock:
                    handshake(sock, deadline, check)
                    wire = Wire(sock, deadline, check)
                    self._verify(self._response(wire, "connected"))
                    yield wire
        except ssl.SSLCertVerificationError as exc:
            raise JobError("unauthorized", f"Worker certificate verification failed: {exc}") from exc
        except ssl.SSLError as exc:
            if exc.reason in (
                "TLSV1_ALERT_UNKNOWN_CA",
                "SSLV3_ALERT_BAD_CERTIFICATE",
                "TLSV13_ALERT_CERTIFICATE_REQUIRED",
                "SSLV3_ALERT_CERTIFICATE_EXPIRED",
            ):
                raise JobError("unauthorized", "Worker rejected coordinator certificate") from exc
            raise JobError(
                "remote_unavailable", f"Worker TLS connection interrupted: {name}:{port}", retryable=True
            ) from exc
        except (ConnectionError, TimeoutError, socket.gaierror) as exc:
            raise JobError(
                "remote_unavailable", f"Worker connection interrupted: {name}:{port}", retryable=True
            ) from exc
        except OSError as exc:
            # Local filesystem errors must reach the coordinator with their original cause.
            if exc.errno not in (errno.ENETUNREACH, errno.EHOSTUNREACH):
                raise
            raise JobError("remote_unavailable", f"Worker unavailable: {name}:{port}", retryable=True) from exc

    @staticmethod
    def _response(wire: Wire, status: str) -> dict[str, object]:
        response = wire.header()
        if response.get("status") == "error":
            raise JobError(
                str(response.get("code", "remote_error")),
                str(response.get("message", "")),
                retryable=response.get("retryable") is True,
            )
        if response.get("status") != status:
            raise JobError("invalid_response", "Unexpected worker protocol status")
        return response

    def _verify(self, response: Mapping[str, object]) -> None:
        if any(response.get(k) != expected for k, expected in self.identity.items()):
            raise JobError("engine_identity", "Coordinator and worker engine builds differ")

    @staticmethod
    def _label(endpoint: _Endpoint) -> str:
        host, port, name = endpoint
        return f"{name}@{host}:{port}"

    def ready(self) -> list[_ReadyWorker]:
        """Verify mutual TLS and native build equality for every configured endpoint."""
        results: list[_ReadyWorker] = []
        for endpoint in self.endpoints:
            with self._connection(endpoint, self.timeout_seconds, lambda: None) as wire:
                wire.send_header({"version": 1, "action": "ready"})
                response = self._response(wire, "ready")
                self._verify(response)
                results.append(
                    {
                        "worker": self._label(endpoint),
                        "workerHost": cast(str, response["workerHost"]),
                        "servicePid": cast(int, response["servicePid"]),
                        "operations": cast(list[str], response.get("operations", ["reduce"])),
                        **self.identity,
                    }
                )
        return results

    def reduce(
        self,
        bucket: int,
        source: _Path,
        output: _Path,
        *,
        groups: list[str],
        measures: list[dict[str, str]],
        options: Mapping[str, object],
        check: Callable[[], None],
        expected_sha256: str,
        expected_rows: int,
        attempt: int = 0,
    ) -> str:
        """Write one verified result to an exclusive coordinator staging path."""
        _plan(groups, measures)
        inputs = {"input": (source, expected_sha256, expected_rows)}
        task = {"action": "reduce", "groups": groups, "measures": measures}
        return self._execute(bucket, attempt, inputs, output, task, options, check)

    def join(
        self,
        bucket: int,
        left_source: _Path,
        right_source: _Path,
        output: _Path,
        *,
        keys: list[str],
        how: str,
        options: Mapping[str, object],
        check: Callable[[], None],
        expected_left_sha256: str,
        expected_left_rows: int,
        expected_right_sha256: str,
        expected_right_rows: int,
        attempt: int = 0,
    ) -> str:
        """Execute one inner/left equijoin over independently verified left and right shuffle buckets."""
        _join_plan(keys, how)
        inputs = {
            "left_input": (left_source, expected_left_sha256, expected_left_rows),
            "right_input": (right_source, expected_right_sha256, expected_right_rows),
        }
        return self._execute(
            bucket, attempt, inputs, output, {"action": "join", "keys": keys, "how": how}, options, check
        )

    def _execute(
        self,
        bucket: int,
        attempt: int,
        inputs: Mapping[str, tuple[_Path, str, int]],
        output: _Path,
        task: Mapping[str, object],
        options: Mapping[str, object],
        check: Callable[[], None],
    ) -> str:
        endpoint = self.endpoints[(bucket + attempt) % len(self.endpoints)]
        output = Path(output)
        files: dict[str, _FileInfo] = {}
        for name, (source, sha, rows) in inputs.items():
            try:
                size = Path(source).stat().st_size
            except FileNotFoundError as exc:
                raise JobError("input_changed", f"Missing coordinator bucket for {name}") from exc
            info: _FileInfo = {"bytes": size, "sha256": sha, "rows": rows}
            _file_info(info, self.max_input_bytes)
            files[name] = info
        cap = min(
            self.max_output_bytes, _integer(options.get("maxOutputBytes", self.max_output_bytes), "maxOutputBytes")
        )
        cap = _output_budget(sum(f["bytes"] for f in files.values()), cap, self.max_transfer_bytes)
        request = {"version": 1, "build": self.identity, **task, **files, "options": {**options, "maxOutputBytes": cap}}
        deadline = self.timeout_seconds
        if "timeoutMilliseconds" in options:
            deadline = min(deadline, _integer(options["timeoutMilliseconds"], "timeoutMilliseconds") / 1000)
        observer = self.transfer_observer
        upload_ready_seconds = upload_seconds = 0.0
        started = monotonic() if observer is not None else 0.0
        with self._connection(endpoint, deadline, check) as wire:
            if observer is not None:
                connect_seconds = monotonic() - started
            wire.send_header(request)
            for name, (source, _, _) in inputs.items():
                started = monotonic() if observer is not None else 0.0
                accepted = self._response(wire, "upload")
                self._verify(accepted)
                if task["action"] == "join" and accepted.get("side") != name:
                    raise JobError("invalid_response", "Worker requested join buckets in an unexpected order")
                if observer is not None:
                    ready_at = monotonic()
                    upload_ready_seconds += ready_at - started
                try:
                    stream = Path(source).open("rb")
                except FileNotFoundError as exc:
                    raise JobError("input_changed", f"Coordinator bucket {name} disappeared before upload") from exc
                with stream:
                    wire.send_file(stream, files[name]["bytes"])
                if observer is not None:
                    upload_seconds += monotonic() - ready_at
            started = monotonic() if observer is not None else 0.0
            response = self._response(wire, "result")
            if observer is not None:
                result_wait_seconds = monotonic() - started
            result_info = {k: v for k, v in response.items() if k != "status"}
            size, rows, sha = _file_info(result_info, cap)
            created = False
            try:
                with output.open("xb") as destination:
                    created = True
                    started = monotonic() if observer is not None else 0.0
                    wire.receive_file(destination, size, sha)
                    if observer is not None:
                        received_at = monotonic()
                        download_seconds = received_at - started
                    destination.flush()
                    os.fsync(destination.fileno())
                    if observer is not None:
                        output_fsync_seconds = monotonic() - received_at
                started = monotonic() if observer is not None else 0.0
                _verify_rows(output, rows, wire.remaining)
                if observer is not None:
                    output_validation_seconds = monotonic() - started
            except BaseException:
                if created:
                    output.unlink(missing_ok=True)
                raise
        worker = self._label(endpoint)
        if observer is not None:
            observer(
                {
                    "bucket": bucket,
                    "attempt_index": attempt,
                    "worker": worker,
                    "operation": cast(str, task["action"]),
                    "uploaded_arrow_bytes": sum(file["bytes"] for file in files.values()),
                    "downloaded_arrow_bytes": size,
                    "connect_seconds": connect_seconds,
                    "upload_ready_seconds": upload_ready_seconds,
                    "upload_seconds": upload_seconds,
                    "result_wait_seconds": result_wait_seconds,
                    "download_seconds": download_seconds,
                    "output_fsync_seconds": output_fsync_seconds,
                    "output_validation_seconds": output_validation_seconds,
                }
            )
        return worker


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run a mutually authenticated RePark grouped shuffle reducer")
    parser.add_argument("--listen", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=7443)
    for option in ("ca", "cert", "key", "scratch"):
        parser.add_argument("--" + option, required=True)
    parser.add_argument("--coordinator-sha256", action="append", required=True)
    for name, value in vars(WorkerLimits()).items():
        parser.add_argument("--" + name.replace("_", "-"), type=type(value), default=value)
    args = parser.parse_args(argv)
    limits = WorkerLimits(**{key: getattr(args, key) for key in vars(WorkerLimits())})
    with ReducerServer(
        (args.listen, args.port),
        ca=args.ca,
        cert=args.cert,
        key=args.key,
        coordinator_sha256=args.coordinator_sha256,
        scratch=args.scratch,
        limits=limits,
    ) as server:
        print(
            f"RePark reducer listening on {cast(str, server.server_address[0])}:{server.server_address[1]}", flush=True
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
