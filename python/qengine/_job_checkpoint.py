"""Durable POSIX checkpoint operations for partition-local jobs."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

import pyarrow as pa

from ._fs import sync_directory as sync_dir


class JobError(RuntimeError):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        partition: str | None = None,
        attempt: str | None = None,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.code, self.partition, self.attempt, self.retryable = code, partition, attempt, retryable


@dataclass(frozen=True)
class PartitionResult:
    partition: str
    path: Path
    attempt: str
    rows: int
    bytes: int
    sha256: str


def encoded(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(path: Path, check: Callable[[], object] = lambda: None) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            check()
            h.update(chunk)
    return h.hexdigest()


def durable_mkdir(path: Path) -> None:
    """Persist every newly created entry and recover a prior visible-but-unsynced mkdir."""
    missing = []
    current = path
    while not current.exists():
        missing.append(current)
        current = current.parent
    if not current.is_dir():
        raise NotADirectoryError(current)
    sync_dir(current.parent)
    for child in reversed(missing):
        child.mkdir(mode=0o700, exist_ok=True)
        sync_dir(child.parent)


@contextmanager
def lock_dir(directory: Path) -> Iterator[None]:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def private_json(path: Path, value: object) -> None:
    with path.open("xb") as stream:
        stream.write(encoded(value))
        stream.flush()
        os.fsync(stream.fileno())


def owned_uuid(name: str, prefix: str) -> bool:
    try:
        suffix = name.removeprefix(prefix)
        return name.startswith(prefix) and str(UUID(suffix)) == suffix
    except ValueError:
        return False


def fixed_json(path: Path, value: object) -> None:
    """Caller holds the parent's lock. Publish or verify an immutable document."""
    for orphan in path.parent.glob(".qengine-pending-*"):
        if owned_uuid(orphan.name, ".qengine-pending-") and orphan.is_file():
            orphan.unlink()
    if path.exists():
        if path.read_bytes() != encoded(value):
            raise JobError("checkpoint_mismatch", f"Checkpoint document differs: {path.name}")
        sync_dir(path.parent)
        return
    scratch = path.parent / f".qengine-pending-{uuid4()}"
    try:
        private_json(scratch, value)
        os.replace(scratch, path)
        sync_dir(path.parent)
    finally:
        scratch.unlink(missing_ok=True)


def arrow_rows(path: Path, check: Callable[[], object]) -> int:
    with path.open("rb") as stream:
        size = path.stat().st_size
        if size < 8:
            raise JobError("invalid_output", "The worker returned an incomplete Arrow stream")
        stream.seek(-8, os.SEEK_END)
        if stream.read(8) != b"\xff\xff\xff\xff\x00\x00\x00\x00":
            raise JobError("invalid_output", "The worker output is missing the Arrow end marker")
        stream.seek(0)
        rows = 0
        with pa.ipc.open_stream(stream) as reader:
            for batch in reader:
                check()
                rows += batch.num_rows
        if stream.tell() != size:
            raise JobError("invalid_output", "The worker output contains trailing bytes")
        return rows


def verify_result(directory: Path, job_id: str, partition: str, check: Callable[[], object]) -> PartitionResult | None:
    winner = directory / "winner"
    if not winner.exists():
        return None
    try:
        meta = json.loads((winner / "commit.json").read_bytes())
        path = winner / "result.arrows"
        if (
            meta["version"] != 1
            or meta["partition"] != partition
            or meta["job"] != job_id
            or str(UUID(meta["attempt"])) != meta["attempt"]
            or type(meta["rows"]) is not int
            or meta["rows"] < 0
            or meta["bytes"] != path.stat().st_size
            or digest(path, check) != meta["sha256"]
            or arrow_rows(path, check) != meta["rows"]
        ):
            raise ValueError("inconsistent commit metadata or result checksum")
        result = PartitionResult(partition, path, meta["attempt"], meta["rows"], meta["bytes"], meta["sha256"])
    except (ValueError, TypeError, KeyError, OSError, pa.ArrowException) as exc:
        raise JobError(
            "checkpoint_corrupt", f"Invalid committed output for partition {partition!r}: {exc}", partition=partition
        ) from exc
    # A previous coordinator may have observed an fsync failure after rename.
    sync_dir(directory)
    return result


def reap_abandoned(directory: Path) -> None:
    """An active coordinator or native worker holds its attempt's lease."""
    with lock_dir(directory):
        for path in directory.glob(".attempt-*"):
            if not owned_uuid(path.name, ".attempt-") or not path.is_dir() or path.is_symlink():
                continue
            lease = path / "lease"
            stream = None
            try:
                stream = lease.open("r+b") if lease.exists() else None
                if stream:
                    try:
                        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        continue
                shutil.rmtree(path)
            finally:
                if stream:
                    stream.close()


@contextmanager
def attempt_dir(directory: Path, attempt: str) -> Iterator[tuple[Path, int]]:
    path = directory / f".attempt-{attempt}"
    with lock_dir(directory):
        path.mkdir(mode=0o700)
        lease = (path / "lease").open("xb")
        fcntl.flock(lease, fcntl.LOCK_EX)
    try:
        yield path, lease.fileno()
    finally:
        with lock_dir(directory):
            if path.exists():
                shutil.rmtree(path)
            lease.close()


def publish(directory: Path, stage: Path, meta: object) -> bool:
    private_json(stage / "commit.json", meta)
    sync_dir(stage)
    # A winner is a nonempty directory. POSIX rename commits its metadata and
    # data together and cannot replace a competing nonempty winning directory.
    with lock_dir(directory):
        try:
            os.rename(stage, directory / "winner")
        except OSError as exc:
            if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                raise
            return False
        sync_dir(directory)
        return True
