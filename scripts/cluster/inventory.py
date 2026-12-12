"""Read the two-worker inventory for the dedicated recovery drill."""

from __future__ import annotations

import fcntl
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


def workers(state: Path) -> list[dict]:
    entries = json.loads((state / "guests.json").read_text())
    if not isinstance(entries, list) or len(entries) != 2:
        raise ValueError("The recovery drill requires exactly two designated workers")
    physical = ["host" in g for g in entries]
    if any(physical) and not all(physical):
        raise ValueError("Worker inventory must select the same topology for both hosts")
    if len({g["name"] for g in entries}) != 2:
        raise ValueError("Worker names must differ")
    for g in entries:
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*", g["name"]):
            raise ValueError("Invalid worker name")
        for key in ("ssh", "port"):
            if type(g[key]) is not int or not 1 <= g[key] <= 65535:
                raise ValueError(f"Invalid {key} port")
        if "host" in g:
            if (
                g.get("dedicatedRecoveryWorker") is not True
                or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.:-]*", g["host"])
                or not re.fullmatch(r"[a-z_][a-z0-9_-]*", g.get("sshUser", ""))
                or not g.get("tlsName")
            ):
                raise ValueError("Physical workers require an explicit test role, host, sshUser and tlsName")
    return entries


@contextmanager
def worker_lease(state: Path, *, fault_injection: bool) -> Iterator[None]:
    """Prevent an intentional service kill from disrupting a shadow run on this inventory."""
    with (state / "recovery.lock").open("a") as lock:
        mode = fcntl.LOCK_EX if fault_injection else fcntl.LOCK_SH
        try:
            fcntl.flock(lock.fileno(), mode | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Worker inventory is in use by an incompatible pilot run") from exc
        yield
