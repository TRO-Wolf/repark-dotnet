"""Versioned local protocol. Execute returns one Arrow IPC stream."""

from __future__ import annotations

import io
import json
import logging
import os
import shutil
import subprocess
import tempfile
from collections.abc import Mapping
from contextlib import ExitStack
from pathlib import Path
from threading import Event, RLock, Timer
from time import monotonic
from typing import TYPE_CHECKING, Any, NoReturn, cast

import pyarrow as pa

from . import diagnostics as _diagnostics
from ._env import env_get as _env_get

if TYPE_CHECKING:
    from _typeshed import WriteableBuffer

    from ._worker import WorkerResponse, WorkerSlot
    from .session import Session


_PACKAGE = Path(__file__).resolve().parent
_BUNDLED = _PACKAGE / "_bin" / ("RePark.Cli.exe" if os.name == "nt" else "RePark.Cli")
_CHECKOUT = _PACKAGE.parent.parent / "src/RePark.Cli/bin/Release/net11.0/RePark.Cli.dll"


class QueryError(RuntimeError):
    """A failed query or an invalid response from the local host."""

    def __init__(self, code: str, message: str, query_id: str | None = None) -> None:
        self.code = code
        self.query_id = query_id
        super().__init__(message)


class _IpcOutput(io.RawIOBase):
    """Detect pipe EOF at an Arrow frame boundary, where PyArrow also permits a missing end marker."""

    def __init__(self, pipe: io.BufferedIOBase) -> None:
        self.pipe = pipe
        self.eof = False

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes | None:
        data = self.pipe.read(size)
        if size and not data:
            self.eof = True
        return data

    def readinto(self, buffer: WriteableBuffer) -> int | None:
        size = self.pipe.readinto(buffer)
        if buffer and size == 0:
            self.eof = True
        return size


def _host_command() -> list[str]:
    override = _env_get("REPARK_CLI")
    if override:
        candidate = Path(override).expanduser()
        if not candidate.is_file():
            found = shutil.which(override)
            if not found:
                raise FileNotFoundError(f"Cannot find REPARK_CLI host {override!r}")
            candidate = Path(found)
    elif _BUNDLED.is_file():
        candidate = _BUNDLED
    elif found := shutil.which("repark-dotnet"):
        candidate = Path(found)
    else:
        candidate = _CHECKOUT
        if not candidate.is_file():
            raise FileNotFoundError(
                "RePark host unavailable. Build RePark.Cli in Release or set REPARK_CLI to its executable or DLL."
            )
    # Package and checkout paths already descend from the resolved package
    # directory. Rewalking every parent symlink adds filesystem calls to every
    # warm query; external commands still need their paths normalized.
    resolved = str(candidate) if candidate in (_BUNDLED, _CHECKOUT) else str(candidate.resolve())
    if candidate.suffix.lower() != ".dll":
        return [resolved]
    dotnet_name = "dotnet.exe" if os.name == "nt" else "dotnet"
    local_sdk = _PACKAGE.parent.parent / ".tools" / "dotnet" / dotnet_name
    dotnet = str(local_sdk) if local_sdk.is_file() else shutil.which(dotnet_name)
    if not dotnet:
        raise FileNotFoundError("A .NET 11 runtime on PATH is required for the RePark CLI DLL")
    return [dotnet, resolved]


def _engine_error(stderr: bytes, status: int, query_id: str) -> QueryError:
    diagnostic = stderr.decode("utf-8", errors="replace").strip()
    try:
        error = json.loads(diagnostic.splitlines()[-1])
        if isinstance(error.get("code"), str) and isinstance(error.get("message"), str):
            return QueryError(error["code"], error["message"], query_id)
    except (IndexError, ValueError, AttributeError):
        pass
    return QueryError("host_failed", diagnostic or f"RePark host exited with status {status}", query_id)


def _observe(query_id: str, action: str, start: float, status: str) -> None:
    logging.getLogger("repark_dotnet.query").info(
        "RePark query finished",
        extra={
            "query_id": query_id,
            "query_action": action,
            "query_status": status,
            "elapsed_ms": round((monotonic() - start) * 1000, 3),
        },
    )


@_diagnostics._phase("python.request.encode")
def _request_bytes(request: Mapping[str, Any], cleanup: ExitStack) -> bytes:
    options = request.get("options", {})
    if request["action"] != "explain" and options.get("spillDirectory") is not None:
        # The parent owns this private directory even when a worker must be killed.
        owned = cleanup.enter_context(
            tempfile.TemporaryDirectory(prefix="repark-action-", dir=options["spillDirectory"])
        )
        request = {**request, "options": {**options, "spillDirectory": owned}}
    return json.dumps(request, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _start_worker(
    worker: WorkerSlot | None, command: list[str], payload: bytes, query_id: str, deadline: float | None
) -> WorkerResponse | None:
    if worker is None:
        return None
    if worker.automatic:
        # A third-party executable or an older CLI may wait for stdin EOF.
        # Only the package and its corresponding checkout share this protocol.
        if _env_get("REPARK_CLI") or command[-1] not in (str(_BUNDLED), str(_CHECKOUT)):
            return None
    return worker.start(command, payload, query_id, deadline)


@_diagnostics._phase("python.transport.text_result")
def text_result(
    request: Mapping[str, Any],
    *,
    worker: WorkerSlot | None = None,
    env: Mapping[str, str] | None = None,
) -> str:
    start = monotonic()
    query_id = request["queryId"]
    status = "failed"
    capture = _diagnostics._CURRENT.get()
    merge = (request["action"] == "icebergRowMutation" and request.get("mode") == "sqlMerge") or (
        request["action"] == "sqlStatement" and request.get("statementKind") == "MERGE"
    )
    capture = capture if merge else None
    native_capture = capture is not None and worker is None and len(capture._requests) < capture._max_requests
    try:
        with ExitStack() as cleanup:
            ms = request["options"].get("timeoutMilliseconds")
            command = _host_command()
            if native_capture and command[-1] in (str(_BUNDLED), str(_CHECKOUT)):
                command = [*command, "--merge-phase-profile"]
            payload = _request_bytes({**request, "mergePhaseProfile": 1} if native_capture else request, cleanup)
            use_worker = worker if (env is None or worker is None or worker.env == env) else None
            response = _start_worker(use_worker, command, payload, query_id, start + ms / 1000 if ms else None)
            if response is not None:
                with response:
                    value = response.text()
                status = "ok"
                return value
            transport_start = monotonic() if capture is not None else 0.0
            effective_env = dict(env) if env is not None else (worker.env if worker is not None else None)
            if effective_env is not None:
                result = subprocess.run(
                    command,
                    input=payload,
                    capture_output=True,
                    timeout=ms / 1000 if ms else None,
                    env=effective_env,
                )
            else:
                result = subprocess.run(
                    command,
                    input=payload,
                    capture_output=True,
                    timeout=ms / 1000 if ms else None,
                )
            if capture is not None:
                try:
                    capture._host(result.stderr, query_id, (monotonic() - transport_start) * 1000)
                except Exception:
                    # Diagnostic delivery has no authority over mutation results.
                    pass
        if result.returncode:
            error = _engine_error(result.stderr, result.returncode, query_id)
            status = error.code
            raise error
        status = "ok"
        return _decode_text(result.stdout)
    except QueryError as error:
        status = error.code
        raise
    except subprocess.TimeoutExpired as exc:
        status = "deadline_exceeded"
        raise QueryError(status, "Query exceeded its deadline.", query_id) from exc
    finally:
        _observe(query_id, request["action"], start, status)


@_diagnostics._phase("python.response.utf8_decode")
def _decode_text(value: bytes) -> str:
    return value.decode("utf-8").rstrip()


def profile(
    request: Mapping[str, Any],
    *,
    worker: WorkerSlot | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    if env is not None:
        return json.loads(text_result(request, worker=worker, env=env))
    return json.loads(text_result(request, worker=worker))


class BatchStream:
    """Iterator with a schema. A context manager releases an unfinished query early."""

    _owner: Session

    def __init__(
        self,
        request: Mapping[str, Any],
        *,
        deadline: float | None = None,
        worker: WorkerSlot | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self._response: WorkerResponse | None = None
        self._errors: io.BufferedRandom | None = None
        self._reader: pa.RecordBatchReader | None = None
        self._reader_lock = RLock()
        self._process: subprocess.Popen[bytes] | None = None
        self._closed = False
        self._cleanup = ExitStack()
        self._started = monotonic()
        self.query_id = request["queryId"]
        self._action = request["action"]
        self._deadline = deadline
        self._status = "host_failed"
        self._expired = Event()
        try:
            command = _host_command()
            payload = _request_bytes(request, self._cleanup)
            self._check_deadline()
            ms = request["options"].get("timeoutMilliseconds")
            expires = deadline if deadline is not None else (self._started + ms / 1000 if ms else None)
            use_worker = worker if (env is None or worker is None or worker.env == env) else None
            self._response = _start_worker(use_worker, command, payload, self.query_id, expires)
            if self._response is not None:
                self._process = self._response.process
                self._reader = pa.ipc.open_stream(self._response)
            else:
                effective_env = dict(env) if env is not None else (worker.env if worker is not None else None)
                self._open_once(command, payload, ms, effective_env)
            assert self._reader is not None
            self.schema = self._reader.schema
            self._status = "cancelled"
            self._check_deadline()
        except QueryError as error:
            self._status = error.code
            self.close()
            raise
        except (pa.ArrowException, OSError) as error:
            if self._process is not None:
                self._fail_read(error)
            self.close()
            raise
        except BaseException:
            self.close()
            raise

    def _open_once(
        self, command: list[str], payload: bytes, ms: int | None, env: Mapping[str, str] | None = None
    ) -> None:
        # A one-shot host can fill a second OS pipe while writing stdout.
        self._errors = tempfile.TemporaryFile()
        if env is not None:
            self._process = subprocess.Popen(
                command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self._errors, env=env
            )
        else:
            self._process = subprocess.Popen(
                command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self._errors
            )
        wait_seconds = (
            max(0, self._deadline - monotonic()) if self._deadline is not None else (ms / 1000 if ms else None)
        )
        if wait_seconds is not None:
            # Keep the watchdog independent of the stream's lifetime. It can
            # interrupt native reads and a worker blocked on a full stdout pipe.
            def expire(process: subprocess.Popen[bytes], expired: Event) -> None:
                if process.poll() is None:
                    expired.set()
                    process.kill()

            timer = Timer(wait_seconds, expire, args=(self._process, self._expired))
            timer.daemon = True
            timer.start()
            self._cleanup.callback(timer.cancel)
        assert self._process.stdin is not None and self._process.stdout is not None
        with self._process.stdin as control:
            control.write(payload)
        self._output = _IpcOutput(cast(io.BufferedIOBase, self._process.stdout))
        self._reader = pa.ipc.open_stream(self._output)

    def _diagnostic(self) -> bytes:
        assert self._errors is not None
        end = self._errors.seek(0, os.SEEK_END)
        self._errors.seek(max(0, end - 65536))
        return self._errors.read()

    def _fail_read(self, error: BaseException) -> NoReturn:
        process = self._process
        assert process is not None and process.stdout is not None
        if self._response is not None:
            try:
                failure = self._response.error or QueryError(
                    "invalid_response", f"Invalid Arrow result stream: {error}", self.query_id
                )
                self._status = failure.code
                raise failure from error
            finally:
                self.close()
        process.stdout.close()
        try:
            status = process.wait(timeout=5)
            if status:
                raise self._error(status) from error
            self._status = "invalid_response"
            raise QueryError(self._status, f"Invalid Arrow result stream: {error}", self.query_id) from error
        except subprocess.TimeoutExpired:
            self._status = "invalid_response"
            raise QueryError(self._status, f"Unreadable Arrow result stream: {error}", self.query_id) from error
        finally:
            self.close()

    def _error(self, status: int) -> QueryError:
        if self._expired.is_set():
            error = QueryError("deadline_exceeded", "Query exceeded its deadline.", self.query_id)
        else:
            error = _engine_error(self._diagnostic(), status, self.query_id)
        self._status = error.code
        return error

    def _check_deadline(self) -> None:
        if self._response is not None:
            self._response.check_deadline()
        if self._deadline is not None and monotonic() >= self._deadline:
            self._status = "deadline_exceeded"
            raise QueryError(self._status, "Query exceeded its deadline.", self.query_id)

    def __iter__(self) -> BatchStream:
        return self

    def __next__(self) -> pa.RecordBatch:
        with self._reader_lock:
            return self._read_batch()

    def _read_batch(self) -> pa.RecordBatch:
        if self._closed:
            raise StopIteration
        reader, process = self._reader, self._process
        assert reader is not None and process is not None and process.stdout is not None
        try:
            self._check_deadline()
            batch = reader.read_next_batch()
            self._check_deadline()
            return batch
        except StopIteration:
            try:
                if self._response is not None:
                    self._response.finish_arrow()
                else:
                    trailing = process.stdout.read(1)
                    process.stdout.close()
                    status = process.wait()
                    if status:
                        raise self._error(status)
                    if self._output.eof or trailing:
                        raise QueryError(
                            "invalid_response", "Missing Arrow end marker or trailing result bytes.", self.query_id
                        )
                self._check_deadline()
                self._status = "ok"
            except QueryError as error:
                self._status = error.code
                raise
            finally:
                self.close()
            raise
        except QueryError as error:
            self._status = error.code
            self.close()
            raise
        except (OSError, pa.ArrowException) as error:
            self._fail_read(error)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        process = self._process
        try:
            if self._response is not None:
                self._response.close()
            elif process is not None:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                if process.stdout is not None:
                    process.stdout.close()
                if process.stdin is not None:
                    process.stdin.close()
        finally:
            try:
                # Stop the writer first, then wait for an in-flight PyArrow read
                # to unwind before releasing its native reader.
                with self._reader_lock:
                    if self._reader is not None:
                        self._reader.close()
            finally:
                if self._errors is not None:
                    self._errors.close()
                self._cleanup.close()
                if self._status == "cancelled" and self._expired.is_set():
                    self._status = "deadline_exceeded"
                _observe(self.query_id, self._action, self._started, self._status)

    def __enter__(self) -> BatchStream:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __del__(self) -> None:
        if hasattr(self, "_closed"):
            self.close()
