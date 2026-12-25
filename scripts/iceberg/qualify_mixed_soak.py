"""Opt-in, bounded local Iceberg endurance soak; short runs are smoke evidence only.

Run through offline.sh, optionally under scripts/ci/watch_resources.py. For
qualification choose --qualify-two-hours; --duration-seconds is useful for smoke
checks. Every epoch owns a new disposable catalog; neither credentials nor a
provider endpoint are accepted. Resource supervision may terminate this process:
SIGINT/SIGTERM stop children, remove owned fixtures, and leave failed evidence.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, replace
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from types import FrameType
from typing import Any, TextIO
from uuid import uuid4

import pyarrow as pa
from mixed_readers import ReaderPins, start_coordinator, wait_for_registration
from recovery_observers import StagingObserver
from recovery_soak import _SoakEpoch, execute
from repark_dotnet import Session
from repark_dotnet.iceberg import CompactionReceipt, NativeCatalog, WriteReceipt

QUALIFICATION_SECONDS = 2 * 60 * 60
FAULTS = (("lost_ack", 71), ("before_cursor", 72), ("after_cursor", 73))


class SoakInterrupted(BaseException):
    """Escape syscall retry loops that legitimately swallow InterruptedError."""


class EpochTimeout(RuntimeError):
    """Escape transport OSError reconciliation when the entire epoch expires."""


_pending: ContextVar[list[BaseException] | None] = ContextVar("pending_soak_interrupt", default=None)


def _interrupt(error: BaseException) -> None:
    pending = _pending.get()
    if pending is None:
        raise error
    if not pending:
        pending.append(error)


@contextmanager
def _defer_interrupts() -> Iterator[None]:
    """Finish recording or reaping children before raising the first pending signal.

    A signal can arrive inside Popen after fork but before the handle is
    returned. Keep the child signal mask unchanged and defer only our own
    handlers. Normal work and the writer wait remain interruptible.
    """
    pending: list[BaseException] = []
    token = _pending.set(pending)
    try:
        yield
    finally:
        _pending.reset(token)
    if pending:
        _interrupt(pending[0])


@contextmanager
def epoch_deadline(seconds: float) -> Iterator[None]:
    """Bound an epoch including local native calls, independent of child deadlines."""

    def expired(signum: int, frame: FrameType | None) -> None:
        _interrupt(EpochTimeout(f"Mixed soak epoch exceeded {seconds} seconds"))

    prior = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, prior)


def save(path: Path, document: dict[str, Any], stream: TextIO) -> None:
    """Write the exclusively reserved inode; never overwrite a replacement file.

    The resource supervisor owns its independent atomic report. This progress
    report is fsynced in place so a later file at this path cannot be clobbered.
    Readers should inspect terminal evidence after process completion.
    """
    owned = os.fstat(stream.fileno())

    def verify() -> None:
        current = path.stat(follow_symlinks=False)
        if (current.st_dev, current.st_ino) != (owned.st_dev, owned.st_ino):
            raise FileExistsError("Evidence path was replaced; refusing to overwrite it")

    verify()
    stream.seek(0)
    json.dump(document, stream, indent=2, allow_nan=False)
    stream.write("\n")
    stream.truncate()
    stream.flush()
    os.fsync(stream.fileno())
    verify()


def check_rows(actual: list[int], allowed: tuple[Counter[int], ...]) -> None:
    if Counter(actual) not in allowed:
        raise RuntimeError("Reader observed missing, duplicate, or torn row effects")


def read_rows(session: Session, snapshot: int | None = None) -> list[int]:
    return session.read.iceberg("local.lab.sink", snapshot_id=snapshot, reader="native").toArrow()["id"].to_pylist()


def reader(root: Path, index: int) -> None:
    """Independent native hosts repeatedly check pinned and current complete states."""
    options = json.loads((root / "reader.json").read_text(encoding="utf-8"))
    pinned: int = options["pinned"]
    before: list[int] = options["before"]
    after: list[int] = options["after"]
    scans = active = 0
    with Session() as session:
        session.register_catalog("local", NativeCatalog.local(root))
        while not (root / "stop").exists():
            overlap = (root / "active").exists()
            check_rows(read_rows(session, pinned), (Counter(before),))
            check_rows(read_rows(session), (Counter(before), Counter(after)))
            scans += 1
            active += int(overlap)
            (root / f"ready-{index}").touch()
    print(json.dumps({"scans": scans, "active_scans": active}))


def stop_readers(root: Path, children: list[subprocess.Popen[str]], timeout: float) -> list[dict[str, int]]:
    (root / "stop").touch()
    results: list[dict[str, int]] = []
    errors: list[str] = []
    deadline = time.monotonic() + min(timeout, 3.0)
    for child in children:
        try:
            stdout, stderr = child.communicate(timeout=max(0.01, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            kill_group(child)
            stdout, stderr = child.communicate()
            errors.append("Reader did not stop within its deadline")
        if child.returncode:
            errors.append(f"Reader exited {child.returncode}: {stderr[-2000:]}")
        else:
            try:
                results.append(json.loads(stdout))
            except json.JSONDecodeError:
                errors.append("Reader did not return valid JSON evidence")
        kill_group(child)
    if errors:
        raise RuntimeError("; ".join(errors))
    return results


def kill_group(child: subprocess.Popen[str]) -> None:
    """Also stop native hosts if their Python owner was interrupted or killed."""
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def fault_child(root: Path, fault: str, options: _SoakEpoch, timeout: float) -> tuple[int, str]:
    child: subprocess.Popen[str] | None = None
    try:
        with _defer_interrupts():
            child = subprocess.Popen(
                [
                    sys.executable,
                    str(Path(__file__).with_name("recovery_soak.py")),
                    "--child",
                    str(root),
                    fault,
                    json.dumps(options),
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
                env={**os.environ, "TMPDIR": str(root / "staging")},
            )
        _, stderr = child.communicate(timeout=timeout)
        return child.returncode, stderr
    finally:
        if child is not None:
            with _defer_interrupts(), child:
                kill_group(child)
                child.wait()


def epoch(
    root: Path,
    number: int,
    rows: int,
    readers: int,
    timeout: float,
    register_readers: bool = False,
    interrupt_reader_coordinator: bool = False,
) -> dict[str, Any]:
    started = time.monotonic()
    catalog = NativeCatalog.local(root, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    schema = pa.schema([("id", pa.int64())])
    source = catalog.create_table("lab.source", schema=schema)
    sink = catalog.create_table("lab.sink", schema=schema)
    offset = number * 1_000_000
    batches = [[offset + i for i in range(part * rows, (part + 1) * rows)] * 2 for part in range(3)]

    def append(table: str, values: list[int]) -> WriteReceipt:
        with Session() as session:
            session.register_catalog("local", catalog)
            base = catalog.inspect(table)["snapshot_id"]
            receipt = session.createDataFrame({"id": values}).write.iceberg(
                "local." + table, mode="append", expected_snapshot_id=base, commit_id=uuid4()
            )
        if (
            receipt.status != "committed"
            or receipt.snapshot_id is None
            or receipt.snapshot_id == base
            or receipt.rows != len(values)
            or catalog.reconcile(table, receipt.commit_id) != replace(receipt, status="replayed")
        ):
            raise RuntimeError("Append receipt or durable reconciliation mismatch")
        return receipt

    after = append("lab.source", [-1]).snapshot_id
    through = append("lab.source", batches[2] + [-1]).snapshot_id
    append("lab.sink", batches[0])
    pinned = append("lab.sink", batches[1]).snapshot_id
    assert after is not None and through is not None and pinned is not None
    pins: ReaderPins | None = None
    coordinator: subprocess.Popen[str] | None = None
    evidence: dict[str, Any] = {}
    before = batches[0] + batches[1]
    complete = before + batches[2]
    (root / "reader.json").write_text(
        json.dumps({"pinned": pinned, "before": before, "after": complete}), encoding="utf-8"
    )
    options: _SoakEpoch = {
        "checkpoint": str(root / "checkpoint"),
        "stream_id": str(uuid4()),
        "source_uuid": source.table_uuid,
        "target_uuid": sink.table_uuid,
        "after_snapshot_id": after,
        "through_snapshot_id": through,
        "expected_snapshot_id": pinned,
        "transform_revision": "mixed-soak-v1",
    }
    children: list[subprocess.Popen[str]] = []
    reader_results: list[dict[str, int]] = []
    fault, exit_code = FAULTS[number % len(FAULTS)]
    try:
        if interrupt_reader_coordinator:
            with _defer_interrupts():
                coordinator = start_coordinator(root, sink.table_uuid, pinned, readers)
            checksum = wait_for_registration(root, coordinator, timeout)
        elif register_readers:
            pins = ReaderPins.register(root, sink.table_uuid, pinned, readers)
        for index in range(readers):
            with _defer_interrupts():
                children.append(
                    subprocess.Popen(
                        [sys.executable, __file__, "_reader", str(root), str(index)],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        start_new_session=True,
                        env={**os.environ, "TMPDIR": str(root / "staging")},
                    )
                )
        deadline = time.monotonic() + timeout
        while not all((root / f"ready-{index}").exists() for index in range(readers)):
            if any(child.poll() is not None for child in children):
                raise RuntimeError("Active reader failed before becoming ready")
            if time.monotonic() >= deadline:
                raise TimeoutError("Readers did not become ready")
            time.sleep(0.01)
        if coordinator is not None:
            if any(child.poll() is not None for child in children):
                raise RuntimeError("Reader exited before coordinator interruption")
            with _defer_interrupts():
                kill_group(coordinator)
                with coordinator:
                    status = coordinator.wait(timeout=timeout)
                coordinator = None
            if status != -signal.SIGKILL:
                raise RuntimeError("Unexpected reader coordinator exit")
            evidence["reader_coordinator_exit"] = status
        # Count progress only after the reader coordinator has been reaped.
        (root / "active").touch()
        actual_exit, stderr = fault_child(root, fault, options, timeout)
        if actual_exit != exit_code:
            raise RuntimeError(f"Fault {fault} exited {actual_exit}, expected {exit_code}: {stderr[-2000:]}")
        if interrupt_reader_coordinator:
            pins = ReaderPins.recover(root, sink.table_uuid, pinned, readers, checksum)
        if pins is not None:
            committed = pins.reopen_after_crash()
        receipt = execute(root, options)
        replay = execute(root, options)
        if (
            receipt != replay
            or receipt.status != "replayed"
            or receipt.rows != len(batches[2])
            or receipt.snapshot_id == pinned
            or receipt.table_uuid != sink.table_uuid
        ):
            raise RuntimeError("Recovery/replay receipt mismatch")
        durable = catalog.reconcile("lab.sink", receipt.commit_id)
        if (
            not isinstance(durable, WriteReceipt)
            or durable.snapshot_id != receipt.snapshot_id
            or durable.rows != receipt.rows
        ):
            raise RuntimeError("Recovery receipt was not durable")
        progress = json.loads((root / "checkpoint" / "progress.json").read_text(encoding="utf-8"))["progress"]
        if progress != {"source": through, "target": receipt.snapshot_id, "commit": receipt.commit_id}:
            raise RuntimeError("Recovered checkpoint did not advance source and target together")
        if pins is not None:
            recovered = pins.after_recovery(committed, receipt.snapshot_id)
        base = catalog.inspect("lab.sink")
        maintenance = catalog.compact(
            "lab.sink",
            expected_table_uuid=sink.table_uuid,
            expected_snapshot_id=receipt.snapshot_id,
            expected_schema_id=base["schema_id"],
            commit_id=uuid4(),
            small_file_bytes=32 << 20,
            max_input_bytes=32 << 20,
            max_decoded_bytes=32 << 20,
            max_output_bytes=32 << 20,
            max_rows=len(complete),
            max_input_files=3,
        )
        if (
            not isinstance(maintenance, CompactionReceipt)
            or maintenance.status != "committed"
            or maintenance.rows != len(complete)
            or maintenance.input_files != 3
            or maintenance.output_files != 1
            or maintenance.snapshot_id == receipt.snapshot_id
            or catalog.reconcile("lab.sink", maintenance.commit_id) != replace(maintenance, status="replayed")
        ):
            raise RuntimeError("Compaction receipt mismatch")
        with Session() as session:
            session.register_catalog("local", NativeCatalog.local(root))
            check_rows(read_rows(session), (Counter(complete),))
            check_rows(read_rows(session, pinned), (Counter(before),))
        if len(catalog.snapshots("lab.sink")) != 4 or len(catalog.files("lab.sink")) != 1:
            raise RuntimeError("Unexpected progress, duplicate commit, or file inventory")
        if pins is not None:
            compacted = pins.after_compaction(maintenance.snapshot_id)
    finally:
        with _defer_interrupts():
            try:
                if coordinator is not None:
                    with coordinator:
                        kill_group(coordinator)
            finally:
                reader_results = stop_readers(root, children, timeout)
    if len(reader_results) != readers or any(result["active_scans"] < 1 for result in reader_results):
        raise RuntimeError("A reader made no progress during active write/recovery/maintenance")
    if pins is not None:
        evidence["reader_pins"] = pins.release(committed, recovered, compacted)
    return {
        **evidence,
        "epoch": number,
        "fault": fault,
        "expected_crash_exit": exit_code,
        "writer_exit": actual_exit,
        "reader_progress": reader_results,
        "rows": len(complete),
        "reader_scans": sum(result["scans"] for result in reader_results),
        "active_reader_scans": sum(result["active_scans"] for result in reader_results),
        "recovery_receipt": asdict(receipt),
        "maintenance_receipt": asdict(maintenance),
        "checkpoint_progress": progress,
        "seconds": time.monotonic() - started,
        "scratch_bytes": sum(path.stat().st_size for path in root.rglob("*") if path.is_file()),
    }


def classify(status: str, elapsed: float, epochs: int, crashes: dict[str, int]) -> str:
    if (
        status == "passed"
        and elapsed >= QUALIFICATION_SECONDS
        and epochs >= 3
        and all(crashes.get(f, 0) for f, _ in FAULTS)
    ):
        return "two_hour_qualification"
    return "smoke_not_qualification"


def run(args: argparse.Namespace, output: TextIO) -> int:
    started = time.monotonic()
    report: dict[str, Any] = {
        "status": "running",
        "classification": "smoke_not_qualification",
        "repark_version": version("repark-dotnet"),
        "process_group": os.getpgrp(),
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "requested_seconds": args.duration_seconds,
        "elapsed_seconds": 0.0,
        "epochs": 0,
        "crashes": {},
        "reader_scans": 0,
        "active_reader_scans": 0,
        "peak_epoch_scratch_bytes": 0,
        "max_epoch_seconds": 0.0,
        "cleanup_complete": False,
        "rows_per_write": args.rows_per_write,
        "readers": args.readers,
        "rest_staging_attempts": 0,
        "epoch_timeout_seconds": args.epoch_timeout,
    }
    if args.register_readers:
        report["registered_reader_epochs"] = 0
    if args.interrupt_reader_coordinator:
        report["reader_coordinator_interruptions"] = 0
    work: Path | None = None

    def interrupt(signum: int, frame: FrameType | None) -> None:
        _interrupt(SoakInterrupted(f"Mixed soak received signal {signum}"))

    prior = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        save(args.report, report, output)
        while report["epochs"] == 0 or time.monotonic() - started < args.duration_seconds:
            with TemporaryDirectory(prefix="iceberg-mixed-", dir=args.work_root) as folder:
                work = Path(folder)
                with StagingObserver(work / "staging") as observer:
                    with epoch_deadline(args.epoch_timeout):
                        result = epoch(
                            work,
                            report["epochs"],
                            args.rows_per_write,
                            args.readers,
                            args.child_timeout,
                            args.register_readers,
                            args.interrupt_reader_coordinator,
                        )
                    report["rest_staging_attempts"] += observer.attempts
                if report["rest_staging_attempts"]:
                    raise RuntimeError("Local soak unexpectedly attempted REST publication")
            if work.exists():
                raise RuntimeError("Owned epoch fixture was not removed")
            report["epochs"] += 1
            fault = result["fault"]
            report["crashes"][fault] = report["crashes"].get(fault, 0) + 1
            for key in ("reader_scans", "active_reader_scans"):
                report[key] += result[key]
            report["peak_epoch_scratch_bytes"] = max(report["peak_epoch_scratch_bytes"], result["scratch_bytes"])
            report["max_epoch_seconds"] = max(report["max_epoch_seconds"], result["seconds"])
            report["last_epoch"] = result  # Evidence stays bounded as epoch count grows.
            report["elapsed_seconds"] = time.monotonic() - started
            record = {
                "epoch": report["epochs"],
                "seconds": report["elapsed_seconds"],
                "fault": fault,
                "writer_exit": result["writer_exit"],
                "reader_progress": result["reader_progress"],
            }
            if args.register_readers:
                record["reader_pins"] = result["reader_pins"]
                report["registered_reader_epochs"] += 1
            if args.interrupt_reader_coordinator:
                record["reader_coordinator_exit"] = result["reader_coordinator_exit"]
                report["reader_coordinator_interruptions"] += 1
            save(args.report, report, output)
            print(json.dumps(record), flush=True)
        report["status"] = "passed"
    except (KeyboardInterrupt, InterruptedError, SoakInterrupted) as exc:
        report.update(status="interrupted", error={"type": type(exc).__name__, "message": str(exc)})
    except Exception as exc:
        report.update(status="failed", error={"type": type(exc).__name__, "message": str(exc)})
    finally:
        for sig, handler in prior.items():
            signal.signal(sig, handler)
        report["elapsed_seconds"] = time.monotonic() - started
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        report["cleanup_complete"] = work is None or not work.exists()
        report["classification"] = classify(
            report["status"], report["elapsed_seconds"], report["epochs"], report["crashes"]
        )
        save(args.report, report, output)
    print(json.dumps(report, allow_nan=False), flush=True)
    return 0 if report["status"] == "passed" else 130 if report["status"] == "interrupted" else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    duration = parser.add_mutually_exclusive_group(required=True)
    duration.add_argument("--duration-seconds", type=float, help="Explicit smoke/custom duration (maximum 24 hours)")
    duration.add_argument(
        "--qualify-two-hours", action="store_true", help="Run at least 7200 seconds; no short-run qualification"
    )
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--work-root", type=Path, help="Existing parent for fresh disposable epoch directories")
    parser.add_argument(
        "--rows-per-write", type=int, default=128, help="Unique IDs per write, each deliberately duplicated"
    )
    parser.add_argument("--readers", type=int, default=2)
    parser.add_argument(
        "--register-readers",
        action="store_true",
        help="Hold durable local snapshot registrations until all readers exit",
    )
    parser.add_argument(
        "--interrupt-reader-coordinator",
        action="store_true",
        help="Register readers in an isolated child and kill it after all readers become ready",
    )
    parser.add_argument("--child-timeout", type=float, default=90.0)
    parser.add_argument("--epoch-timeout", type=float, default=300.0, help="Bound the duration overrun to one epoch")
    args = parser.parse_args(argv)
    args.register_readers |= args.interrupt_reader_coordinator
    args.duration_seconds = QUALIFICATION_SECONDS if args.qualify_two_hours else args.duration_seconds
    if not math.isfinite(args.duration_seconds) or not 0 < args.duration_seconds <= 86400:
        parser.error("duration must be finite, positive, and at most 86400 seconds")
    if not 1 <= args.rows_per_write <= 10000 or not 1 <= args.readers <= 4:
        parser.error("rows-per-write must be 1..10000 and readers must be 1..4")
    if not math.isfinite(args.child_timeout) or not 1 <= args.child_timeout <= 300:
        parser.error("child-timeout must be between 1 and 300 seconds")
    if not math.isfinite(args.epoch_timeout) or not 1 <= args.epoch_timeout <= 1800:
        parser.error("epoch-timeout must be between 1 and 1800 seconds")
    if args.report.exists():
        parser.error("report already exists; choose a fresh evidence path")
    if not args.report.parent.is_dir() or (args.work_root is not None and not args.work_root.is_dir()):
        parser.error("report parent and work-root must already exist")
    try:
        with args.report.open("x+", encoding="utf-8") as output:
            return run(args, output)
    except OSError as exc:
        print(f"Mixed soak evidence could not be saved: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    if sys.argv[1:2] == ["_reader"]:
        reader(Path(sys.argv[2]), int(sys.argv[3]))
    else:
        sys.exit(main())
