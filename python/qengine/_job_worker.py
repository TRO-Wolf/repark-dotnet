"""POSIX worker guardian. Invoked as a file so it needs only the standard library."""

from __future__ import annotations

import errno
import json
import os
import select
import signal
import subprocess
import sys
from types import FrameType


def main() -> int:
    parent_pipe, lease, lifetime = map(int, sys.argv[1:4])
    stopping = False

    def stop(*_: int | FrameType | None) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    # The coordinator holds the only write end. A hard kill closes it too.
    owner = select.poll()
    owner.register(parent_pipe, select.POLLIN)
    if owner.poll(0):
        return 130
    try:
        command = sys.argv[4:]
        report_pid = None
        if command[:1] == ["--report-pid"]:
            report_pid, command = command[1], command[2:]
        worker = subprocess.Popen(command, pass_fds=(lease, lifetime))
    except OSError as exc:
        code = "worker_start_transient" if exc.errno in (errno.EAGAIN, errno.EINTR) else "worker_start"
        print(json.dumps({"code": code, "message": str(exc)}), file=sys.stderr)
        return 1
    try:
        if report_pid is not None:
            with open(report_pid, "x") as output:
                output.write(str(worker.pid))
        while worker.poll() is None:
            if stopping or owner.poll(0):
                worker.terminate()
                try:
                    worker.wait(timeout=0.75)
                except subprocess.TimeoutExpired:
                    worker.kill()
                return 130
            try:
                worker.wait(timeout=0.05)
            except subprocess.TimeoutExpired:
                pass
    finally:
        if worker.poll() is None:
            worker.kill()
        worker.wait()
    # Preserve the native exit status for the coordinator's retry classifier.
    if worker.returncode < 0:
        sig = -worker.returncode
        if sig not in (signal.SIGKILL, signal.SIGSTOP):
            signal.signal(sig, signal.SIG_DFL)
        os.kill(os.getpid(), sig)
    return worker.returncode


if __name__ == "__main__":
    sys.exit(main())
