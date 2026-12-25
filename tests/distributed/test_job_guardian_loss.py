from __future__ import annotations

import concurrent.futures
import fcntl
import os
import signal
import sys
import threading
import time
from pathlib import Path
from typing import BinaryIO
from uuid import uuid4

import pytest
from repark_dotnet import jobs
from repark_dotnet._job_checkpoint import JobError, attempt_dir


def _lock_released_by_exiting_native(stream: BinaryIO, native: int) -> None:
    try:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return
    except BlockingIOError:
        if sys.platform != "linux":
            raise
        try:
            # /proc stat begins with pid and a parenthesized comm; flags is field 9.
            fields = Path(f"/proc/{native}/stat").read_text().rsplit(")", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError):
            pass
        else:
            # PF_EXITING means the task has entered do_exit and cannot resume user code.
            assert fields[0] in ("Z", "X") or int(fields[6]) & 0x4, "Native worker is still running"
    # Linux exit can expose lifetime-pipe EOF before another file's flock is finalized.
    # Retry only after observing that this worker is already exiting or dead.
    deadline = time.monotonic() + 1
    while True:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.001)


@pytest.mark.parametrize("output_limit", [None, 65536])
@pytest.mark.parametrize("cancelled", [False, True])
def test_guardian_loss_terminates_native_before_attempt_cleanup(
    tmp_path: Path, output_limit: int, cancelled: bool
) -> None:
    ready = tmp_path / "ready"
    attempt_folder = tmp_path / "tasks"
    attempt_folder.mkdir()
    witness = tmp_path / "native.lock"
    witness.touch()
    # A killed guardian cannot reap its orphan. The independent lock verifies the native
    # worker closed its descriptors before the caller can remove leased attempt artifacts.
    command = [
        sys.executable,
        "-c",
        """
import fcntl, os, pathlib, sys, time
with open(sys.argv[2], "rb") as witness:
    fcntl.flock(witness, fcntl.LOCK_EX)
    pathlib.Path(sys.argv[1]).write_text(f"{os.getppid()} {os.getpid()}")
    time.sleep(12)
""",
        str(ready),
        str(witness),
    ]
    cancel = threading.Event()
    entered = threading.Event()

    def check() -> None:
        if cancelled and ready.exists():
            entered.set()
            cancel.wait(8)
            if cancel.is_set():
                raise JobError("cancelled", "Caller cancelled")

    def execute() -> None:
        with attempt_dir(attempt_folder, str(uuid4())) as (stage, lease):
            jobs._execute(command, {"queryId": "test"}, stage, lease, check, None, output_limit)

    with concurrent.futures.ThreadPoolExecutor(1) as executor:
        running = executor.submit(execute)
        wait_until = time.monotonic() + 6
        while not ready.exists() or len(ready.read_text().split()) != 2:
            assert time.monotonic() < wait_until
            time.sleep(0.01)
        guardian, native = map(int, ready.read_text().split())
        try:
            if cancelled:
                assert entered.wait(2)
            os.kill(guardian, signal.SIGKILL)
            cancel.set()
            with pytest.raises(JobError) as e:
                running.result(timeout=4)
            if cancelled:
                assert e.value.code == "cancelled"
            else:
                assert e.value.code == "host_failed" and e.value.retryable
            with witness.open("rb") as stream:
                _lock_released_by_exiting_native(stream, native)
            assert not list(attempt_folder.iterdir())
        finally:
            cancel.set()
            # A regression must still leave the runner clean.
            try:
                os.kill(native, signal.SIGKILL)
            except ProcessLookupError:
                pass
