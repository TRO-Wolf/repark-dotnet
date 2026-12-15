"""Run one pilot task while sampling Linux RAM and disk headroom on its participating hosts."""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from types import FrameType


def memory_headroom() -> tuple[int, int]:
    fields = Path("/proc/meminfo").read_text().splitlines()
    available = next(int(line.split()[1]) * 1024 for line in fields if line.startswith("MemAvailable:"))
    effective = available
    hierarchy = Path("/sys/fs/cgroup")
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if not line.startswith("0::"):
            continue
        relative = line[3:].strip("/")
        if ".." in Path(relative).parts:
            relative = ""  # A namespaced cgroup root can omit the host path.
        group = hierarchy / relative
        while group.is_relative_to(hierarchy):
            limit = group / "memory.max"
            if limit.is_file():
                ceiling = limit.read_text().strip()
                if ceiling != "max":
                    remaining = int(ceiling) - int((group / "memory.current").read_text())
                    effective = min(effective, max(0, remaining))
            group = group.parent
    return available, effective


def sample(paths: list[Path]) -> dict:
    physical, effective = memory_headroom()
    return {
        "availableRamBytes": physical,
        "effectiveAvailableRamBytes": effective,
        "diskFreeBytes": {str(p): shutil.disk_usage(p).free for p in paths},
    }


def tree_rss(pid: int) -> int:
    """Sample resident bytes of living descendants. Shared pages can occur more than once."""
    visited, pending, resident = set(), [pid], 0
    while pending:
        current = pending.pop()
        if current in visited:
            continue
        visited.add(current)
        root = Path("/proc") / str(current)
        try:
            resident += int((root / "statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
            for entry in (root / "task").glob("*/children"):
                try:
                    pending.extend(map(int, entry.read_text().split()))
                except (FileNotFoundError, ProcessLookupError):
                    continue
        except (FileNotFoundError, ProcessLookupError):
            continue
    return resident


def save_report(path: Path, report: dict) -> None:
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as f:
        try:
            json.dump(report, f, indent=2, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            Path(f.name).unlink(missing_ok=True)
            raise
    os.replace(f.name, path)


def observe(args: argparse.Namespace) -> int:
    workers_list = []
    if args.worker_state:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "cluster"))
        from guests import ssh
        from inventory import workers

        workers_list = workers(args.worker_state)
    probe = Path(__file__).read_text()

    def remote(g: dict) -> tuple[str, dict]:
        measurement = ssh(
            args.worker_state,
            g,
            "python3 - --probe --disk-path stage/scratch --disk-path /tmp",
            input=probe,
            text=True,
            capture_output=True,
            timeout=10,
        )
        return g["name"], json.loads(measurement.stdout)

    if any(g["name"] == "coordinator" for g in workers_list):
        raise ValueError("Worker name coordinator is reserved")
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        raise ValueError("Supply a task command after --")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    paths = list(dict.fromkeys([*args.disk_path, args.report.parent, Path(tempfile.gettempdir())]))
    timeline = args.report.with_suffix(".samples.jsonl")
    if args.report.exists() or timeline.exists():
        raise FileExistsError("Resource evidence path already in use")
    report = {
        "status": "failed",
        "childExitCode": None,
        "hosts": {},
        "sampleCount": 0,
        "peakSampledChildTreeRssBytes": 0,
        "timeline": timeline.name,
        "startedAt": datetime.now(timezone.utc).isoformat(),
        "reserveBytes": {
            "coordinatorRam": args.min_free_ram_bytes,
            "coordinatorDisk": args.min_free_disk_bytes,
            "workerRam": args.worker_min_free_ram_bytes,
            "workerDisk": args.worker_min_free_disk_bytes,
        },
    }
    started = time.monotonic()
    process = None

    def interrupt(signum: int, frame: FrameType | None) -> None:
        raise InterruptedError(f"Task supervisor received signal {signum}")

    prior = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        with timeline.open("x") as stream, ThreadPoolExecutor(max_workers=2) as pool:
            while True:
                values = {"coordinator": sample(paths)}
                values.update(pool.map(remote, workers_list))
                rss = tree_rss(process.pid) if process is not None else 0
                report["peakSampledChildTreeRssBytes"] = max(report["peakSampledChildTreeRssBytes"], rss)
                report["sampleCount"] += 1
                stream.write(
                    json.dumps(
                        {
                            "utc": datetime.now(timezone.utc).isoformat(),
                            "hosts": values,
                            "childTreeRssBytes": rss,
                        }
                    )
                    + "\n"
                )
                stream.flush()
                for name, item in values.items():
                    totals = report["hosts"].setdefault(
                        name,
                        {
                            "minAvailableRamBytes": item["availableRamBytes"],
                            "minEffectiveAvailableRamBytes": item["effectiveAvailableRamBytes"],
                            "minDiskFreeBytes": {},
                        },
                    )
                    totals["minAvailableRamBytes"] = min(totals["minAvailableRamBytes"], item["availableRamBytes"])
                    totals["minEffectiveAvailableRamBytes"] = min(
                        totals["minEffectiveAvailableRamBytes"],
                        item["effectiveAvailableRamBytes"],
                    )
                    for path, amount in item["diskFreeBytes"].items():
                        disk = totals["minDiskFreeBytes"]
                        disk[path] = min(disk.get(path, amount), amount)
                    reserve_ram = args.min_free_ram_bytes if name == "coordinator" else args.worker_min_free_ram_bytes
                    reserve_disk = (
                        args.min_free_disk_bytes if name == "coordinator" else args.worker_min_free_disk_bytes
                    )
                    if item["effectiveAvailableRamBytes"] < reserve_ram:
                        raise RuntimeError(f"{name} available RAM below {reserve_ram} bytes")
                    if min(item["diskFreeBytes"].values()) < reserve_disk:
                        raise RuntimeError(f"{name} free disk below {reserve_disk} bytes")
                if process is None:
                    process = subprocess.Popen(command, start_new_session=True)
                    report["childProcessGroup"] = process.pid
                elif process.poll() is not None:
                    report["childExitCode"] = process.returncode
                    if process.returncode:
                        raise RuntimeError(f"Task exited with code {process.returncode}")
                    report["status"] = "passed"
                    break
                try:
                    process.wait(timeout=args.interval)
                except subprocess.TimeoutExpired:
                    continue
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        report["error"] = str(exc)
        print(f"Resource supervisor: {exc}", file=sys.stderr)
    finally:
        if process is not None and process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
            except ProcessLookupError:
                process.wait()
            report["childExitCode"] = process.returncode
        for sig, handler in prior.items():
            signal.signal(sig, handler)
        report["elapsedSeconds"] = time.monotonic() - started
        save_report(args.report, report)
    return 0 if report["status"] == "passed" else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--disk-path", action="append", type=Path, default=[])
    parser.add_argument("--min-free-ram-bytes", type=int, default=4 << 30)
    parser.add_argument("--min-free-disk-bytes", type=int, default=10 << 30)
    parser.add_argument("--worker-min-free-ram-bytes", type=int, default=128 << 20)
    parser.add_argument("--worker-min-free-disk-bytes", type=int, default=256 << 20)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--worker-state", type=Path)
    parser.add_argument("--probe", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.probe:
        print(json.dumps(sample(args.disk_path)))
        return 0
    if not args.report or not 0 < args.interval <= 60 or not math.isfinite(args.interval):
        parser.error("set --report and use a sampling interval between 0 and 60 seconds")
    if (
        min(
            args.min_free_ram_bytes,
            args.min_free_disk_bytes,
            args.worker_min_free_ram_bytes,
            args.worker_min_free_disk_bytes,
        )
        < 0
    ):
        parser.error("RAM and disk reserves must be nonnegative")
    return observe(args)


if __name__ == "__main__":
    sys.exit(main())
