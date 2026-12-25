"""Qualify durable distributed plans against deterministic Linux process loss."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import functions as F
from repark_dotnet import jobs
from repark_dotnet.distributed import current_timestamp, scan

if TYPE_CHECKING:
    from repark_dotnet.distributed import DistributedPlan
    from repark_dotnet.jobs import Partition
from repark_dotnet.shuffle import GroupedJobResult, JoinedJobResult

CLOCK = datetime(2026, 12, 6, tzinfo=timezone.utc)
KEYS = ("region", "tier")
OPTIONS: dict[str, Any] = {
    "reducers": 2,
    "max_workers": 1,
    "max_attempts": 1,
    "batch_size": 256,
    "max_state_rows": 8,
    "max_memory_bytes": 16 << 20,
    "max_spill_bytes": 64 << 20,
    "max_output_bytes": 32 << 20,
    "timeout_seconds": 30,
}
LEFT_SCHEMA = pa.schema(
    [
        ("region", pa.string()),
        ("tier", pa.int64()),
        ("q", pa.int64()),
        ("event", pa.timestamp("us", "UTC")),
        ("unused", pa.string()),
    ]
)
RIGHT_SCHEMA = pa.schema(
    [("region", pa.string()), ("tier", pa.int64()), ("label", pa.string()), ("active", pa.bool_())]
)


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _partitions(folder: Path, side: str) -> tuple[Partition, ...]:
    return tuple(jobs.Partition(str(i), folder / f"{side}-{i}", fmt) for i, fmt in enumerate(("ipc", "parquet")))


def _write_parts(folder: Path, side: str, table: pa.Table) -> None:
    half = table.num_rows // 2
    for part, data in zip(_partitions(folder, side), (table.slice(0, half), table.slice(half))):
        if part.format == "parquet":
            pq.write_table(data, part.path, row_group_size=256)
        else:
            with pa.ipc.new_stream(str(part.path), data.schema) as writer:
                writer.write_table(data, max_chunksize=256)


def _fixtures(folder: Path, epoch: int, rows: int) -> tuple[list[dict], list[dict]]:
    folder.mkdir()
    # Every left pair is duplicated, spread across two files, and most keys are hot.
    left = []
    for index in range(rows // 2):
        j = index + epoch
        region = None if j % 31 == 0 else "hot" if j % 4 else f"r-{j % 71}"
        tier = None if j % 53 == 0 else 1 if region == "hot" else j % 3
        left.append(
            {
                "region": region,
                "tier": tier,
                "q": j % 17 - 8,
                "event": CLOCK + timedelta(seconds=j % 7 - 4),
                "unused": "padding" * 32,
            }
        )
    left = left + left
    right = [{"region": "hot", "tier": 1, "label": f"label-{i % 3}", "active": i % 5 != 0} for i in range(10)]
    right += [
        {"region": None, "tier": 1, "label": "must-not-match", "active": True},
        {"region": "hot", "tier": None, "label": "must-not-match", "active": True},
        {"region": "r-0", "tier": 1, "label": "other", "active": True},
    ]
    _write_parts(folder, "left", pa.Table.from_pylist(left, schema=LEFT_SCHEMA))
    _write_parts(folder, "right", pa.Table.from_pylist(right, schema=RIGHT_SCHEMA))
    return left, right


def _plan(folder: Path, operation: str, *, strict: bool = False, reverse: bool = False) -> DistributedPlan:
    left = _partitions(folder, "left")
    scan_left = scan(left[::-1] if reverse else left)
    cut = F.col("event") < current_timestamp() if strict else F.col("event") <= current_timestamp()
    scan_left = scan_left.filter(cut).select(*KEYS, "q")
    if operation == "grouped":
        return scan_left.group_by(*KEYS).agg(F.count().alias("n"), F.sum("q").alias("total"))
    right = scan(_partitions(folder, "right")).filter(F.col("active")).select(*KEYS, "label")
    return scan_left.join(right, KEYS, "left")


def _reference(left: list[dict], right: list[dict], operation: str, clock: datetime) -> Counter[tuple[Any, ...]]:
    keys = lambda r: (r["region"], r["tier"])
    counts: Counter[tuple] = Counter()
    totals: Counter[tuple] = Counter()
    lookup: defaultdict[tuple, list[str | None]] = defaultdict(list)
    for r in right:
        if r["active"] and None not in keys(r):
            lookup[keys(r)].append(r["label"])
    result: Counter[tuple[Any, ...]] = Counter()
    for r in left:
        if r["event"] > clock:
            continue
        k = keys(r)
        if operation == "grouped":
            counts[k] += 1
            totals[k] += r["q"]
        else:
            for label in lookup.get(k, [None]):
                result[(*k, r["q"], label)] += 1
    return Counter((*k, count, totals[k]) for k, count in counts.items()) if operation == "grouped" else result


def _interruptible_child(folder: Path, operation: str, clock: datetime) -> int:
    execute = jobs._execute

    def gate(command: Sequence[str], request: Mapping[str, Any], stage: Path, *args: Any, **kwargs: Any) -> None:
        if stage.parent.name == "part-00000001" and stage.parent.parent.name == "reducers":
            # Only the doomed request is redirected. Opening the FIFO blocks the real CLI
            # during scan binding, making process loss deterministic even with tiny inputs.
            fifo = stage / "qualification-gate"
            os.mkfifo(fifo, mode=0o600)
            name = next(iter(request["sources"]))
            request = {**request, "sources": {**request["sources"], name: str(fifo)}}
        return execute(command, request, stage, *args, **kwargs)

    jobs._execute = gate
    try:
        _plan(folder / "sources", operation).run(folder / "checkpoint", query_clock=clock, **OPTIONS)
    except jobs.JobError as error:
        if error.code == "host_failed" and error.retryable:
            return 75
        raise
    raise RuntimeError("Interruptible reducer unexpectedly completed")


def _ppid(pid: int) -> int:
    return next(
        int(line.split()[1])
        for line in Path(f"/proc/{pid}/status").read_text().splitlines()
        if line.startswith("PPid:")
    )


def _wait_worker(coordinator: subprocess.Popen, checkpoint: Path) -> tuple[int, int, Path]:
    deadline = time.monotonic() + 20
    target = checkpoint / "reducers/part-00000001"
    while time.monotonic() < deadline and coordinator.poll() is None:
        for pid_file in target.glob(".attempt-*/pid"):
            raw_pid = pid_file.read_text().strip()
            if not raw_pid.isdecimal():
                continue
            pid = int(raw_pid)
            fd = os.pidfd_open(pid)
            try:
                guardian = _ppid(pid)
                command = Path(f"/proc/{pid}/cmdline").read_bytes()
                require(
                    _ppid(guardian) == coordinator.pid and b"RePark.Cli" in command,
                    "PID receipt does not identify the coordinator's native RePark child",
                )
                return pid, fd, pid_file.parent
            except BaseException:
                os.close(fd)
                raise
        time.sleep(0.005)
    raise RuntimeError(f"Timed out waiting for active bucket-one worker (child status {coordinator.poll()})")


def _commits(root: Path) -> dict[str, bytes]:
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("winner/commit.json")}


def _inject(folder: Path, operation: str, clock: datetime, fault: str) -> tuple[int, dict[str, bytes]]:
    checkpoint = folder / "checkpoint"
    child = subprocess.Popen([sys.executable, __file__, "--fault-child", str(folder), operation, clock.isoformat()])
    try:
        pid, fd, attempt = _wait_worker(child, checkpoint)
        try:
            before = _commits(checkpoint)
            expected_count = 5 if operation == "grouped" else 9
            require(
                len(before) == expected_count and "reducers/part-00000000/winner/commit.json" in before,
                "Fault did not occur after the expected durable winners",
            )
            require(not (checkpoint / "complete.json").exists(), "Job complete before fault")
            if fault == "worker":
                signal.pidfd_send_signal(fd, signal.SIGKILL)
                expected_exit = 75  # The guardian forwards native exit and the coordinator classifies retryability.
            else:
                child.kill()
                expected_exit = -signal.SIGKILL
            require(child.wait(timeout=15) == expected_exit, "Unexpected fault-child exit code")
            poll = select.poll()
            poll.register(fd, select.POLLIN)
            require(poll.poll(6000), "Native worker survived interrupted coordinator")
            if fault == "coordinator":
                require((attempt / "qualification-gate").exists(), "Expected abandoned native attempt")
                # The guardian must release its lease before we allow recovery to reap the draft.
                with (attempt / "lease").open("rb") as lease:
                    deadline = time.monotonic() + 6
                    while True:
                        try:
                            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            require(time.monotonic() < deadline, "Native attempt lease survived coordinator")
                            time.sleep(0.01)
            return pid, before
        finally:
            os.close(fd)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()


def _reject(plan: DistributedPlan, checkpoint: Path, clock: datetime) -> None:
    try:
        plan.run(checkpoint, query_clock=clock, **OPTIONS)
    except jobs.JobError as error:
        require(error.code == "checkpoint_mismatch", f"Unexpected stale checkpoint error: {error.code}")
    else:
        raise RuntimeError("Accepted a stale checkpoint")


def _phase_bytes(result: GroupedJobResult | JoinedJobResult, operation: str) -> dict[str, int]:
    if isinstance(result, GroupedJobResult):
        require(operation == "grouped", "Expected a grouped result")
        maps, exchanges = result.maps, result.exchanges
    else:
        require(operation == "left-join", "Expected a join result")
        maps = (*result.left_maps, *result.right_maps)
        exchanges = (*result.left_exchanges, *result.right_exchanges)
    return {
        "mapBuckets": sum(p.bytes for m in maps for p in m.buckets),
        "exchanges": sum(p.bytes for p in exchanges),
        "reducers": sum(r.bytes for r in result.reducers),
    }


def _epoch(folder: Path, epoch: int, rows: int) -> dict[str, Any]:
    started = time.monotonic()
    folder.mkdir()
    source, checkpoint = folder / "sources", folder / "checkpoint"
    fault = "worker" if epoch % 2 == 0 else "coordinator"
    operation = "grouped" if epoch % 4 < 2 else "left-join"
    clock = CLOCK + timedelta(seconds=epoch % 3 - 1)
    left, right = _fixtures(source, epoch, rows)
    expected = _reference(left, right, operation, clock)
    killed, before = _inject(folder, operation, clock, fault)
    plan = _plan(source, operation)
    _reject(plan, checkpoint, clock + timedelta(seconds=1))
    _reject(_plan(source, operation, strict=True), checkpoint, clock)
    _reject(_plan(source, operation, reverse=True), checkpoint, clock)
    require(_commits(checkpoint) == before, "A stale run modified committed receipts")
    # Replace real file bytes without changing the size or mtime. Even a change
    # to data pruned from the exchange must invalidate the pinned source hash.
    path = Path(_partitions(source, "left")[0].path)
    stat = path.stat()
    with path.open("r+b") as file:
        offset = file.read(1 << 20).index(b"paddingpadding")
        file.seek(offset)
        file.write(b"P")
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    try:
        _reject(plan, checkpoint, clock)
    finally:
        with path.open("r+b") as file:
            file.seek(offset)
            file.write(b"p")
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))

    result = plan.run(checkpoint, query_clock=clock, **OPTIONS)
    if not isinstance(result, (GroupedJobResult, JoinedJobResult)):
        raise RuntimeError("Expected a reducer result")
    actual = Counter(tuple(row.values()) for batch in result.iter_batches() for row in batch.to_pylist())
    after = _commits(checkpoint)
    require(actual == expected, "Recovered rows or multiplicities differ from Python reference")
    require(result.reducers[1].worker.rsplit("-", 1)[-1] != str(killed), "Failed native worker was not replaced")
    require(
        len(after) == len(before) + 1 and all(after.get(path) == value for path, value in before.items()),
        "Recovery did not preserve every committed winner and add exactly the failed winner",
    )
    require(
        (checkpoint / "complete.json").exists() and not list(checkpoint.rglob(".attempt-*")),
        "Recovery left an incomplete checkpoint or abandoned attempt",
    )
    replay = plan.run(checkpoint, query_clock=clock, **OPTIONS)
    require(
        replay.fingerprint == result.fingerprint and _commits(checkpoint) == after, "Completed replay rewrote winners"
    )
    return {
        "epoch": epoch,
        "operator": operation,
        "fault": fault,
        "interruptedNativePid": killed,
        "reducerWorkers": [r.worker for r in result.reducers],
        "filesReused": len(before),
        "filesRecomputed": len(after) - len(before),
        "staleVariantsRejected": 4,
        "outputRows": sum(actual.values()),
        "distinctOutputRows": len(actual),
        "bytes": _phase_bytes(result, operation),
        "fingerprint": result.fingerprint,
        "planDigest": plan.explain(query_clock=clock)["planDigest"],
        "outputDigest": hashlib.sha256(
            json.dumps(sorted(actual.items(), key=lambda item: repr(item[0])), separators=(",", ":")).encode()
        ).hexdigest(),
        "elapsedSeconds": round(time.monotonic() - started, 3),
    }


def main() -> int:
    if len(sys.argv) == 5 and sys.argv[1] == "--fault-child":
        return _interruptible_child(Path(sys.argv[2]), sys.argv[3], datetime.fromisoformat(sys.argv[4]))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--work-root", type=Path, default=Path(tempfile.gettempdir()), help="Parent for a private run directory"
    )
    parser.add_argument("--report", type=Path, required=True, help="New JSON evidence file")
    parser.add_argument("--epochs", type=int, default=4, help="4–64 bounded recovery epochs (default: 4)")
    parser.add_argument(
        "--rows", type=int, default=1024, help="128–32768 even left input rows per epoch (default: 1024)"
    )
    parser.add_argument("--keep-checkpoints", action="store_true", help="Retain the private workspace for inspection")
    args = parser.parse_args()
    if sys.platform != "linux" or not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        parser.error("This fault drill requires Linux process descriptors")
    if not 4 <= args.epochs <= 64 or not 128 <= args.rows <= 32768 or args.rows % 2:
        parser.error("Use 4–64 epochs and an even row count in 128–32768")
    if args.report.exists() or not args.report.parent.is_dir() or not args.work_root.is_dir():
        parser.error("Provide a new report path and existing parent/work directories")

    def terminate(*_: object) -> None:
        raise InterruptedError("Recovery qualification interrupted")

    signal.signal(signal.SIGTERM, terminate)
    with ExitStack() as cleanup:
        if args.keep_checkpoints:
            work = Path(tempfile.mkdtemp(dir=args.work_root, prefix="repark-recovery-"))
        else:
            work = Path(
                cleanup.enter_context(tempfile.TemporaryDirectory(dir=args.work_root, prefix="repark-recovery-"))
            )
        data = []
        for epoch in range(args.epochs):
            folder = work / f"epoch-{epoch:02d}"
            record = _epoch(folder, epoch, args.rows)
            data.append(record)
            print(json.dumps(record, sort_keys=True), flush=True)
            if not args.keep_checkpoints:
                shutil.rmtree(folder)
        report = {
            "version": 1,
            "status": "passed",
            "inputRowsPerEpoch": args.rows,
            "execution": "local-native-processes",
            "retainedCheckpointDirectory": str(work) if args.keep_checkpoints else None,
            "epochs": data,
        }
        with args.report.open("x") as file:
            json.dump(report, file, indent=2, sort_keys=True)
            file.write("\n")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
