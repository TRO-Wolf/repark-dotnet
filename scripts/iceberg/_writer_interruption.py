"""Interrupt this drill's own Linux writer after observing its private spill or Parquet file."""

from __future__ import annotations

import os
import signal
import subprocess
from collections.abc import Callable, Mapping
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from time import monotonic, sleep
from typing import Any, Literal

from repark_dotnet import _transport

Phase = Literal["spill", "parquet"]


def _observed_bytes(pid: int, phase: Phase, scratch: Path, staging: Path) -> int:
    # The PID belongs to our unreaped Popen child. Do not enumerate sibling
    # processes or use executable names to choose the recipient of a signal.
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            path = Path(os.readlink(fd))
            if phase == "spill":
                matches = path.is_relative_to(scratch) and path.name == "source.sqlite (deleted)"
            else:
                matches = path.is_relative_to(staging) and path.suffix == ".parquet"
            if matches:
                size = fd.stat().st_size
                if size >= 8192:
                    return size
        except FileNotFoundError:
            continue
    return 0


def kill_writer(
    request: Mapping[str, Any], phase: Phase, scratch: Path, staging: Path, check_live: Callable[[], None]
) -> int:
    with ExitStack() as resources, TemporaryFile() as packet, TemporaryFile() as output:
        packet.write(_transport._request_bytes(request, resources))
        packet.seek(0)
        # A killed .NET host cannot remove its own diagnostic pipes. Keep
        # them out of the spill directory and reap the host before cleanup.
        host_temp = resources.enter_context(TemporaryDirectory(dir=scratch.parent))
        with subprocess.Popen(
            _transport._host_command(),
            stdin=packet,
            stdout=output,
            stderr=output,
            env={**os.environ, "TMPDIR": host_temp},
        ) as host:
            try:
                deadline = monotonic() + 120
                while host.poll() is None and monotonic() < deadline:
                    size = _observed_bytes(host.pid, phase, scratch, staging)
                    if size:
                        if phase == "parquet":
                            host.send_signal(signal.SIGSTOP)
                            _, status = os.waitpid(host.pid, os.WUNTRACED)
                            if not os.WIFSTOPPED(status):
                                raise AssertionError("The writer exited before the lease check")
                            check_live()
                        host.kill()
                        if host.wait(timeout=10) != -signal.SIGKILL:
                            raise AssertionError("The writer exited before the requested interruption")
                        return size
                    sleep(0.003)
                output.seek(0)
                raise AssertionError(f"Writer did not reach {phase}. Host output {output.read(1024)!r}")
            finally:
                if host.poll() is None:
                    host.kill()
                    host.wait(timeout=10)
