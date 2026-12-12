"""Restartable, partition-local SQL jobs on a shared POSIX filesystem."""

from __future__ import annotations

import errno
import hashlib
import io
import json
import math
import os
import platform
import select
import selectors
import signal
import socket
import stat
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from time import monotonic
from typing import TYPE_CHECKING, BinaryIO, Iterable, TypedDict, TypeVar, cast
from uuid import uuid4

import pyarrow as pa

from . import _transport
from ._job_checkpoint import (
    JobError,
    PartitionResult,
    arrow_rows,
    attempt_dir,
    digest,
    durable_mkdir,
    encoded,
    fixed_json,
    lock_dir,
    owned_uuid,
    publish,
    reap_abandoned,
    sync_dir,
    verify_result,
)

if TYPE_CHECKING:
    from _typeshed import ReadableBuffer, WriteableBuffer
    from typing_extensions import Unpack


_T = TypeVar("_T")
_SourceStamp = tuple[int, int, int, int, int]


class _InputEntry(TypedDict):
    id: str
    path: str
    format: str
    bytes: int


class _InputRecord(_InputEntry):
    sha256: str


class _EngineIdentityCore(TypedDict):
    engineVersion: str
    framework: str
    runtimeVersion: str
    runtimeBuild: str
    architecture: str
    protocol: int


class _EngineIdentity(_EngineIdentityCore, total=False):
    capabilities: list[str]


class _BuildHash(TypedDict):
    sha256: str


class _EngineBuild(_BuildHash, total=False):
    identity: _EngineIdentity


class _PartitionCommit(TypedDict):
    version: int
    job: str
    partition: str
    attempt: str
    rows: int
    bytes: int
    sha256: str


class _RunOptions(TypedDict, total=False):
    max_workers: int
    max_attempts: int
    cancel: Event | None
    batch_size: int
    max_state_rows: int
    max_memory_bytes: int
    max_spill_bytes: int
    spill: bool
    timeout_seconds: float | None
    max_output_bytes: int | None


@dataclass(frozen=True)
class Partition:
    """One immutable input file exposed to its SQL worker as table input."""

    id: str
    path: Path | str
    format: str


@dataclass(frozen=True)
class JobResult:
    checkpoint: Path
    fingerprint: str
    partitions: tuple[PartitionResult, ...]


def _source_stamp(path: Path) -> _SourceStamp:
    st = path.stat()
    if not stat.S_ISREG(st.st_mode):
        raise ValueError(f"Partition input must be a regular file: {path}")
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _verify_source(path: Path, expected: _SourceStamp, partition: str) -> None:
    try:
        unchanged = _source_stamp(path) == expected
    except OSError as exc:
        raise JobError("input_changed", f"Partition input became unavailable: {path}", partition=partition) from exc
    if not unchanged:
        raise JobError("input_changed", f"Partition input changed: {path}", partition=partition)


def _engine_build(command: Sequence[str], check: Callable[[], object]) -> _EngineBuild:
    entry = Path(command[-1]).resolve(strict=True)
    files = [entry]
    if entry.suffix.lower() == ".dll" or (entry.parent / "QEngine.dll").is_file():
        files.extend(p for p in sorted(entry.parent.glob("*.dll")) if p != entry)
        files.extend(sorted(entry.parent.glob("QEngine.Cli.*.json")))
        os_name = {"Linux": "linux", "Darwin": "osx"}.get(platform.system())
        arch = {"x86_64": "x64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine())
        if os_name and arch:
            files.extend(
                p for p in sorted((entry.parent / f"runtimes/{os_name}-{arch}/native").glob("*")) if p.is_file()
            )
    build: _EngineBuild = {"sha256": hashlib.sha256(encoded([(p.name, digest(p, check)) for p in files])).hexdigest()}
    if entry.name in ("QEngine.Cli", "QEngine.Cli.dll", "QEngine.Cli.exe"):
        check()
        try:
            host = subprocess.run(
                [*command, "--identity"], stdin=subprocess.DEVNULL, capture_output=True, check=True, timeout=10
            )
            identity = json.loads(host.stdout)
            required = ("engineVersion", "framework", "runtimeVersion", "runtimeBuild", "architecture", "protocol")
            build["identity"] = cast(_EngineIdentity, {key: identity[key] for key in required})
            if "capabilities" in identity:
                capabilities = identity["capabilities"]
                if not isinstance(capabilities, list) or not all(isinstance(name, str) for name in capabilities):
                    raise ValueError("Invalid host capabilities")
                build["identity"]["capabilities"] = capabilities
        except (OSError, subprocess.SubprocessError, KeyError, ValueError, TypeError) as exc:
            raise JobError("engine_identity", "Cannot verify the native QEngine runtime identity") from exc
    return build


def _positive(value: object, name: str, maximum: int = 2**63 - 1) -> int:
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"{name} must be an integer in [1, {maximum}]")
    return value


def _kill_group(process: subprocess.Popen[bytes]) -> None:
    # Keep the group leader unreaped until the final signal so its id cannot be reused.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def _stop(process: subprocess.Popen[bytes], owner: socket.socket, lifetime: BinaryIO) -> None:
    try:
        # EOF asks a healthy guardian to terminate and reap its worker.
        try:
            owner.shutdown(socket.SHUT_WR)
        except OSError as exc:
            if exc.errno != errno.ENOTCONN:
                raise
        poll = select.poll()
        poll.register(owner, select.POLLIN)
        poll.poll(1000)
    finally:
        _kill_group(process)
        process.wait()
        # Only the guardian and native process inherit the writer. Their exit
        # closes it, even if the native child was orphaned when its guardian died.
        lifetime.read(1)


def _execute(
    command: Sequence[str],
    request: Mapping[str, object],
    stage: Path,
    lease: int,
    check: Callable[[], object],
    timeout: float | None,
    output_limit: int | None,
    *,
    report_pid: Path | None = None,
) -> None:
    started = monotonic()
    with (
        tempfile.TemporaryFile() as control,
        tempfile.TemporaryFile() as errors,
        (stage / "result.arrows").open("xb") as out,
    ):
        control.write(encoded(request))
        control.seek(0)
        peer, owner = socket.socketpair()
        read_end, write_end = os.pipe()
        with peer, owner, os.fdopen(read_end, "rb") as lifetime, os.fdopen(write_end, "wb") as token:
            guardian = Path(__file__).with_name("_job_worker.py")
            argv = [sys.executable, "-I", "-S", str(guardian), str(peer.fileno()), str(lease), str(write_end)]
            if report_pid is not None:
                argv += ["--report-pid", str(report_pid)]
            argv += command
            try:
                destination = out if output_limit is None else subprocess.PIPE
                process = subprocess.Popen(
                    argv,
                    stdin=control,
                    stdout=destination,
                    stderr=errors,
                    pass_fds=(lease, peer.fileno(), write_end),
                    start_new_session=True,
                )
            except OSError as exc:
                raise JobError("worker_start", str(exc), retryable=exc.errno in (errno.EAGAIN, errno.EINTR)) from exc
            peer.close()
            token.close()
            try:
                with selectors.DefaultSelector() as selector:
                    # The native child never inherits the guardian's socket. A dead
                    # guardian therefore wakes us even if its child still holds stdout.
                    selector.register(owner, selectors.EVENT_READ)
                    if process.stdout is not None:
                        selector.register(process.stdout, selectors.EVENT_READ)
                    size = 0
                    while selector.get_map():
                        check()
                        if timeout is not None and monotonic() - started >= timeout:
                            raise JobError("deadline_exceeded", "Partition execution exceeded its deadline")
                        for key, _ in selector.select(timeout=0.1):
                            if key.fileobj is owner:
                                _kill_group(process)
                                selector.unregister(owner)
                                continue
                            assert output_limit is not None  # Only a bounded output uses a pipe.
                            chunk = os.read(key.fd, min(64 * 1024, output_limit - size + 1))
                            if not chunk:
                                selector.unregister(key.fileobj)
                                continue
                            if len(chunk) > output_limit - size:
                                raise JobError(
                                    "resource_limit", f"Partition result exceeds max_output_bytes ({output_limit})"
                                )
                            out.write(chunk)
                            size += len(chunk)
            finally:
                if process.stdout is not None:
                    process.stdout.close()
                _stop(process, owner, lifetime)
        check()
        if process.returncode:
            end = errors.seek(0, os.SEEK_END)
            errors.seek(max(0, end - 65536))
            failure = _transport._engine_error(errors.read(), process.returncode, cast(str, request["queryId"]))
            # The host classifies invalid input, numeric errors, resource limits and
            # filesystem errors. Only unexplained process loss is replayed automatically.
            transient = failure.code == "worker_start_transient" or (
                failure.code == "host_failed" and (process.returncode < 0 or process.returncode == 75)
            )
            raise JobError(failure.code, str(failure), retryable=transient)
        out.flush()
        os.fsync(out.fileno())


def _inputs(
    partitions: Iterable[Partition], check: Callable[[], None]
) -> tuple[list[_InputRecord], list[_SourceStamp]]:
    records: list[_InputRecord] = []
    stamps: list[_SourceStamp] = []
    seen: set[str] = set()
    for p in partitions:
        check()
        if not isinstance(p, Partition) or not isinstance(p.id, str) or not p.id or p.id in seen:
            raise ValueError("Each Partition needs a unique nonempty string id")
        if p.format not in ("ipc", "parquet"):
            raise ValueError("Partition format must be 'ipc' or 'parquet'")
        path = Path(p.path).expanduser().resolve(strict=True)
        before = _source_stamp(path)
        sha = digest(path, check)
        if _source_stamp(path) != before:
            raise JobError("input_changed", f"Input changed during fingerprinting: {path}", partition=p.id)
        seen.add(p.id)
        records.append({"id": p.id, "path": str(path), "format": p.format, "bytes": before[2], "sha256": sha})
        stamps.append(before)
    if not records:
        raise ValueError("Supply at least one partition")
    return records, stamps


def _parallel(
    count: int, max_workers: int, run: Callable[[int], _T], stop: Event, check: Callable[[], None]
) -> list[_T]:
    results: list[_T | None] = [None] * count
    indices = iter(range(count))
    pool = ThreadPoolExecutor(max_workers=min(max_workers, count), thread_name_prefix="qengine-job")
    active: dict[Future[_T], int] = {}
    try:

        def submit() -> None:
            index = next(indices, None)
            if index is not None:
                active[pool.submit(run, index)] = index

        for _ in range(min(max_workers, count)):
            submit()
        while active:
            check()
            done, _ = wait(active, timeout=0.1, return_when=FIRST_COMPLETED)
            for future in done:
                results[active.pop(future)] = future.result()
                submit()
    except BaseException:
        stop.set()
        raise
    finally:
        pool.shutdown(wait=True, cancel_futures=True)
    return cast(list[_T], results)  # Each submitted index has completed.


def run_partitions(
    sql: str,
    partitions: Iterable[Partition],
    checkpoint: Path | str,
    *,
    max_workers: int = 4,
    max_attempts: int = 3,
    cancel: Event | None = None,
    batch_size: int = 8192,
    max_state_rows: int = 1_000_000,
    max_memory_bytes: int = 256 * 1024**2,
    max_spill_bytes: int = 1024**3,
    spill: bool = False,
    timeout_seconds: float | None = None,
    max_output_bytes: int | None = None,
) -> JobResult:
    """Run SQL separately on each input, reusing validated committed partitions on restart.

    max_workers and max_attempts apply per coordinator invocation. Set cancel to a
    threading.Event to stop active workers and preserve already committed partitions.
    """
    if not isinstance(sql, str) or not sql.strip():
        raise ValueError("sql must be nonempty")
    _positive(max_workers, "max_workers", 2**31 - 1)
    _positive(max_attempts, "max_attempts", 2**31 - 1)
    if max_output_bytes is not None:
        _positive(max_output_bytes, "max_output_bytes")
    if type(spill) is not bool:
        raise ValueError("spill must be a boolean")
    options = {
        "batchSize": _positive(batch_size, "batch_size", 2**31 - 1),
        "maxStateRows": _positive(max_state_rows, "max_state_rows", 2**31 - 1),
        "maxMemoryBytes": _positive(max_memory_bytes, "max_memory_bytes"),
        "maxSpillBytes": _positive(max_spill_bytes, "max_spill_bytes"),
    }
    if timeout_seconds is not None:
        if type(timeout_seconds) not in (int, float) or not 0 < timeout_seconds <= (2**31 - 1) / 1000:
            raise ValueError("timeout_seconds must be positive and fit in a signed 32-bit millisecond count")
        options["timeoutMilliseconds"] = math.ceil(timeout_seconds * 1000)
    stop = Event()

    def check() -> None:
        if stop.is_set() or (cancel is not None and cancel.is_set()):
            raise JobError("cancelled", "Partition job cancelled")

    check()
    command = _transport._host_command()
    records, stamps = _inputs(partitions, check)
    spec = {
        "version": 1,
        "protocol": 3,
        "engine": _engine_build(command, check),
        "sql": sql,
        "options": options,
        "spill": spill,
        "inputs": records,
    }
    if max_output_bytes is not None:
        spec["maxOutputBytes"] = max_output_bytes
    fingerprint = hashlib.sha256(encoded(spec)).hexdigest()
    root = Path(checkpoint).expanduser().resolve()
    durable_mkdir(root)
    with lock_dir(root):
        if not (root / "job.json").exists():
            if any(not owned_uuid(p.name, ".qengine-pending-") for p in root.iterdir()):
                raise JobError("checkpoint_mismatch", "A new checkpoint requires a dedicated empty directory")
        fixed_json(root / "job.json", spec)
        for index in range(len(records)):
            (root / f"part-{index:08d}").mkdir(mode=0o700, exist_ok=True)
        sync_dir(root)

    def run(index: int) -> PartitionResult:
        p = records[index]
        folder = root / f"part-{index:08d}"
        reap_abandoned(folder)
        for number in range(max_attempts):
            check()
            winner = verify_result(folder, fingerprint, p["id"], check)
            if winner is not None:
                return winner
            attempt = str(uuid4())
            try:
                with attempt_dir(folder, attempt) as (stage, lease):
                    _verify_source(Path(p["path"]), stamps[index], p["id"])
                    with tempfile.TemporaryDirectory(dir=stage) as scratch:
                        config = {**options, "spillDirectory": scratch} if spill else options
                        request = {
                            "version": 3,
                            "queryId": attempt,
                            "action": "execute",
                            "sql": sql,
                            "sources": {"input": {"format": p["format"], "path": p["path"]}},
                            "options": config,
                        }
                        _execute(command, request, stage, lease, check, timeout_seconds, max_output_bytes)
                    _verify_source(Path(p["path"]), stamps[index], p["id"])
                    path = stage / "result.arrows"
                    try:
                        count = arrow_rows(path, check)
                    except pa.ArrowException as exc:
                        raise JobError("invalid_output", str(exc)) from exc
                    meta: _PartitionCommit = {
                        "version": 1,
                        "job": fingerprint,
                        "partition": p["id"],
                        "attempt": attempt,
                        "rows": count,
                        "bytes": path.stat().st_size,
                        "sha256": digest(path, check),
                    }
                    check()
                    if publish(folder, stage, meta):
                        return PartitionResult(
                            p["id"], folder / "winner/result.arrows", attempt, count, meta["bytes"], meta["sha256"]
                        )
                    competing = verify_result(folder, fingerprint, p["id"], check)
                    if competing is None:
                        raise JobError("checkpoint_corrupt", "A competing commit disappeared")
                    return competing
            except JobError as exc:
                if not exc.retryable or number + 1 == max_attempts:
                    raise JobError(
                        exc.code,
                        f"Partition {p['id']!r}, attempt {attempt}: {exc}",
                        partition=p["id"],
                        attempt=attempt,
                        retryable=exc.retryable,
                    ) from exc
                check()
                stop.wait(min(0.1 * (2 ** min(number, 5)), 2))
        raise AssertionError("A validated positive attempt bound must produce a result or raise")

    results = _parallel(len(records), max_workers, run, stop, check)
    if cancel is not None and cancel.is_set():
        raise JobError("cancelled", "Partition job cancelled")
    for source, stamp in zip(records, stamps):
        _verify_source(Path(source["path"]), stamp, source["id"])
    complete = {
        "version": 1,
        "job": fingerprint,
        "partitions": [{"id": r.partition, "attempt": r.attempt, "sha256": r.sha256} for r in results],
    }
    with lock_dir(root):
        fixed_json(root / "complete.json", complete)
    return JobResult(root, fingerprint, tuple(results))


@dataclass(frozen=True)
class QueryJobResult:
    checkpoint: Path
    mapped: JobResult
    exchange: PartitionResult
    result: PartitionResult


class _CheckedInput(io.RawIOBase):
    def __init__(self, source: io.BufferedReader) -> None:
        self.source = source
        self.digest = hashlib.sha256()

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: WriteableBuffer) -> int | None:
        size = self.source.readinto(buffer)
        self.digest.update(memoryview(buffer)[:size])
        return size


class _LimitedOutput(io.RawIOBase):
    def __init__(self, target: io.BufferedWriter, limit: int | None) -> None:
        self.target = target
        self.limit = limit
        self.size = 0

    def writable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.size

    def write(self, data: ReadableBuffer) -> int | None:
        if self.limit is not None and len(memoryview(data)) > self.limit - self.size:
            raise JobError("resource_limit", f"Exchange exceeds max_output_bytes ({self.limit})")
        size = self.target.write(data)
        self.size += size
        return size


def _exchange(folder: Path, mapped: JobResult, check: Callable[[], None], output_limit: int | None) -> PartitionResult:
    return _exchange_parts(folder, mapped.fingerprint, mapped.partitions, check, output_limit)


def _exchange_parts(
    folder: Path,
    fingerprint: str,
    parts: Sequence[PartitionResult],
    check: Callable[[], None],
    output_limit: int | None,
) -> PartitionResult:
    identity = hashlib.sha256(
        encoded({"version": 1, "job": fingerprint, "parts": [(p.partition, p.sha256) for p in parts]})
    ).hexdigest()
    folder.mkdir(exist_ok=True)
    sync_dir(folder.parent)
    reap_abandoned(folder)
    winner = verify_result(folder, identity, "exchange", check)
    if winner is not None:
        return winner
    attempt = str(uuid4())
    with attempt_dir(folder, attempt) as (stage, _):
        target = stage / "result.arrows"
        rows = 0
        with target.open("xb") as output:
            with pa.ipc.open_stream(parts[0].path) as first:
                schema = first.schema
            with _LimitedOutput(output, output_limit) as limited, pa.ipc.new_stream(limited, schema) as writer:
                for part in parts:
                    check()
                    with part.path.open("rb") as source, _CheckedInput(source) as checked:
                        with pa.ipc.open_stream(checked) as reader:
                            if not reader.schema.equals(schema, check_metadata=False):
                                raise JobError(
                                    "schema_mismatch",
                                    f"Partition {part.partition!r} differs from the first map output schema",
                                )
                            for batch in reader:
                                check()
                                writer.write_batch(batch)
                                rows += batch.num_rows
                        if checked.digest.hexdigest() != part.sha256 or source.tell() != part.bytes:
                            raise JobError(
                                "checkpoint_corrupt", f"Map output changed during exchange: {part.partition!r}"
                            )
            output.flush()
            os.fsync(output.fileno())
        meta: _PartitionCommit = {
            "version": 1,
            "job": identity,
            "partition": "exchange",
            "attempt": attempt,
            "rows": rows,
            "bytes": target.stat().st_size,
            "sha256": digest(target, check),
        }
        check()
        if publish(folder, stage, meta):
            return PartitionResult(
                "exchange", folder / "winner/result.arrows", attempt, rows, meta["bytes"], meta["sha256"]
            )
        winner = verify_result(folder, identity, "exchange", check)
        if winner is None:
            raise JobError("checkpoint_corrupt", "A competing exchange commit disappeared")
        return winner


def run_query_job(
    map_sql: str,
    partitions: Iterable[Partition],
    checkpoint: Path | str,
    *,
    reduce_sql: str,
    **run_options: Unpack[_RunOptions],
) -> QueryJobResult:
    """Execute partition-local SQL, then one global SQL query over the ordered map outputs."""
    if not isinstance(reduce_sql, str) or not reduce_sql.strip():
        raise ValueError("reduce_sql must be nonempty")
    root = Path(checkpoint).expanduser().resolve()
    durable_mkdir(root)
    with lock_dir(root):
        if not (root / "pipeline.json").exists() and any(
            not owned_uuid(p.name, ".qengine-pending-") for p in root.iterdir()
        ):
            raise JobError("checkpoint_mismatch", "A new query checkpoint requires a dedicated empty directory")
        fixed_json(root / "pipeline.json", {"version": 1, "map": map_sql, "reduce": reduce_sql})
    mapped = run_partitions(map_sql, partitions, root / "map", **run_options)
    cancelled = run_options.get("cancel")

    def check() -> None:
        if cancelled is not None and cancelled.is_set():
            raise JobError("cancelled", "Query job cancelled")

    check()
    exchange = _exchange(root / "exchange", mapped, check, run_options.get("max_output_bytes"))
    reduce_options = run_options.copy()
    reduce_options["max_workers"] = 1
    reduced = run_partitions(reduce_sql, [Partition("reduce", exchange.path, "ipc")], root / "reduce", **reduce_options)
    result = reduced.partitions[0]
    check()
    with lock_dir(root):
        fixed_json(
            root / "complete.json",
            {
                "version": 1,
                "map": mapped.fingerprint,
                "exchange": exchange.sha256,
                "reduce": reduced.fingerprint,
                "attempt": result.attempt,
                "sha256": result.sha256,
            },
        )
    return QueryJobResult(root, mapped, exchange, result)
