"""Opt-in drill for sequential native worker loss in one ordered distributed plan.

Only synthetic Arrow inputs and newly spawned local processes are used. The
ordered merge runs in the coordinator; faults target its native sort workers.
"""

from __future__ import annotations

import json
import multiprocessing
import os
import select
import signal
import time
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from pathlib import Path
from threading import Lock
from typing import Any

import pyarrow as pa
from qualify_merge_loss import plan, receipts
from repark_dotnet import _distributed_stages, jobs

OPTIONS: dict[str, Any] = {
    "reducers": 4,
    "max_workers": 2,
    "max_attempts": 2,
    "batch_size": 13,
    "max_state_rows": 3,
    "max_memory_bytes": 256 << 10,
    "max_spill_bytes": 32 << 20,
    "max_output_bytes": 8 << 20,
    "timeout_seconds": 30,
}
SORT = Path("stages/stage-0001/sort")


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _child(root: Path) -> None:
    execute = jobs._execute
    attempts: defaultdict[str, list[str]] = defaultdict(list)
    lock = Lock()

    def gate(command: Sequence[str], request: Mapping[str, object], stage: Path, *args: Any, **kwargs: Any) -> None:
        if stage.parent.parent == root / "checkpoint" / SORT:
            name = stage.parent.name
            with lock:
                attempts[name].append(stage.name)
                number = len(attempts[name])
            if (name == "part-00000000" and number == 1) or name == "part-00000001":
                # Block only a private request. Its actual native child starts,
                # reports a PID and waits in scan binding until killed.
                fifo = stage / "qualification-gate"
                os.mkfifo(fifo, mode=0o600)
                request = {**request, "sources": {"input": str(fifo)}}
        execute(command, request, stage, *args, **kwargs)

    jobs._execute = gate
    try:
        plan(root).run(root / "checkpoint", **OPTIONS)
    except jobs.JobError as error:
        require(error.code == "host_failed" and error.retryable, f"Unexpected failure: {error}")
        (root / "failure.json").write_text(
            json.dumps({"code": error.code, "retryable": error.retryable, "attempts": dict(attempts)})
        )
        raise SystemExit(75) from error
    raise RuntimeError("The retry-exhaustion fault was not triggered")


def _ppid(pid: int) -> int:
    return next(
        int(line.split()[1])
        for line in Path(f"/proc/{pid}/status").read_text().splitlines()
        if line.startswith("PPid:")
    )


def _exited(fd: int, timeout_ms: int = 0) -> bool:
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    return bool(poll.poll(timeout_ms))


def _wait(
    child: multiprocessing.process.BaseProcess, predicate: Callable[[], bool], message: str, seconds: int = 30
) -> None:
    deadline = time.monotonic() + seconds
    while not predicate():
        require(child.is_alive(), f"Coordinator exited before {message}: {child.exitcode}")
        require(time.monotonic() < deadline, f"Timed out waiting for {message}")
        time.sleep(0.005)


def _worker(
    child: multiprocessing.process.BaseProcess, folder: Path, excluded: set[Path], cleanup: ExitStack
) -> tuple[int, int, int, Path]:
    found: list[tuple[int, int, int, Path]] = []

    def ready() -> bool:
        for pid_file in folder.glob(".attempt-*/pid"):
            attempt = pid_file.parent
            if attempt in excluded or not (attempt / "qualification-gate").exists():
                continue
            raw = pid_file.read_text().strip()
            if not raw.isdecimal():
                continue
            pid = int(raw)
            native_fd = os.pidfd_open(pid)
            cleanup.callback(os.close, native_fd)
            guardian = _ppid(pid)
            require(
                _ppid(guardian) == child.pid and b"RePark.Cli" in Path(f"/proc/{pid}/cmdline").read_bytes(),
                "PID receipt is not a native child of this private coordinator",
            )
            guardian_fd = os.pidfd_open(guardian)
            cleanup.callback(os.close, guardian_fd)
            found.append((pid, native_fd, guardian_fd, attempt))
            return True
        return False

    _wait(child, ready, f"native worker in {folder.name}")
    return found[0]


def _rows(result: _distributed_stages.DistributedJobResult) -> list[dict[str, Any]]:
    return [row for batch in result.iter_batches() for row in batch.to_pylist()]


def qualify(root: Path, rows_per_partition: int = 257) -> dict[str, Any]:
    require(73 <= rows_per_partition <= 8192, "Use 73–8192 rows per partition")
    require(
        hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"),
        "Sequential native worker loss requires Linux process descriptors",
    )
    started = time.monotonic()
    for partition in range(4):
        keys = list(range(partition * rows_per_partition, (partition + 1) * rows_per_partition))
        table = pa.table({"key": keys, "value": [key % 23 for key in keys]})
        with pa.ipc.new_stream(str(root / f"source-{partition}"), table.schema) as writer:
            writer.write_table(table, max_chunksize=11)
    checkpoint = root / "checkpoint"
    sort = checkpoint / SORT
    first, second = (sort / f"part-{index:08d}" for index in (0, 1))
    child = multiprocessing.get_context("spawn").Process(target=_child, args=(root,))
    killed: list[dict[str, Any]] = []
    processes: list[tuple[int, int, int, Path]] = []
    before: dict[str, bytes] = {}
    with ExitStack() as cleanup:
        child.start()
        try:
            processes.append(_worker(child, first, set(), cleanup))
            processes.append(_worker(child, second, set(), cleanup))
            require(not _exited(processes[0][1]), "First worker exited before the concurrent-worker check")
            # Both independent native processes are live before the first loss.
            for index in (0, 1, 2):
                if index == 2:
                    processes.append(_worker(child, second, {processes[1][3]}, cleanup))
                pid, native_fd, guardian_fd, attempt = processes[index]
                require(not _exited(native_fd), "Native worker exited before fault injection")
                signal.pidfd_send_signal(native_fd, signal.SIGKILL)
                require(_exited(native_fd, 6000), "Killed native worker survived SIGKILL")
                require(_exited(guardian_fd, 6000), "Guardian survived its failed native attempt")
                killed.append({"nativePid": pid, "partition": attempt.parent.name, "attempt": attempt.name})
                if index == 0:
                    _wait(child, lambda: (first / "winner/commit.json").is_file(), "first worker's retry winner")
                    before = receipts(checkpoint)
                    require(not (second / "winner").exists(), "Doomed shard was published before failure")
                else:
                    _wait(child, lambda: not attempt.exists(), "failed worker attempt cleanup")
            child.join(timeout=15)
            require(child.exitcode == 75, f"Expected retry exhaustion, got coordinator exit {child.exitcode}")
            require(not (checkpoint / "complete.json").exists(), "Exhausted plan was marked complete")
            require(not list(checkpoint.rglob(".attempt-*")), "Retry exhaustion left an abandoned attempt")
        finally:
            if child.is_alive():
                child.kill()
                child.join(timeout=10)
            # Only pidfds whose private coordinator ancestry was checked above
            # are signaled, including when a verification failure aborts the drill.
            for _, native_fd, guardian_fd, _ in processes:
                for fd in (native_fd, guardian_fd):
                    if not _exited(fd):
                        signal.pidfd_send_signal(fd, signal.SIGKILL)
                        require(_exited(fd, 6000), "Private fault process survived cleanup")
            child.close()
    require(len({item["nativePid"] for item in killed}) == 3, "Faults did not use three independent workers")
    failure = json.loads((root / "failure.json").read_text())
    for folder in (first, second):
        attempts = failure["attempts"][folder.name]
        require(len(attempts) == len(set(attempts)) == OPTIONS["max_attempts"], "Native retry budget was exceeded")
    preserved = receipts(checkpoint)
    require(before and all(preserved.get(name) == value for name, value in before.items()), "Retry rewrote winners")
    result = plan(root).run(checkpoint, **OPTIONS)
    if not isinstance(result, _distributed_stages.DistributedJobResult):
        raise RuntimeError("Expected ordered stage output")
    after = receipts(checkpoint)
    require(
        all(after.get(name) == value for name, value in preserved.items()) and len(after) > len(preserved),
        "Resume did not preserve and extend the durable winners",
    )
    keys = sorted(range(4 * rows_per_partition), key=lambda key: (-(key % 23), key))[:80]
    expected = [
        {"key": key, "value": key % 23, "next_key": key + 23 if key + 23 < 4 * rows_per_partition else -1}
        for key in keys
    ]
    require(_rows(result) == expected, "Recovered ordered rows differ from the exact Python reference")
    require((checkpoint / "complete.json").is_file(), "Recovery was not marked complete")
    require(not list(checkpoint.rglob(".attempt-*")), "Recovery left an abandoned attempt")
    replay = plan(root).run(checkpoint, **OPTIONS)
    require(
        isinstance(replay, _distributed_stages.DistributedJobResult)
        and _rows(replay) == expected
        and receipts(checkpoint) == after,
        "Completed replay changed the ordered output or durable winners",
    )
    return {
        "status": "passed",
        "execution": "isolated-local-native-processes",
        "inputRows": 4 * rows_per_partition,
        "concurrentWorkersObserved": 2,
        "workerLosses": killed,
        "maxAttemptsPerShardPerInvocation": OPTIONS["max_attempts"],
        "exhaustedError": failure["code"],
        "preservedWinners": len(preserved),
        "newWinners": len(after) - len(preserved),
        "orderedRows": len(expected),
        "completedReplayPreserved": True,
        "elapsedSeconds": round(time.monotonic() - started, 3),
    }
