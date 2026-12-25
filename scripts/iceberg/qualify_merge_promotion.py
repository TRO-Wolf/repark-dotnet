"""Qualify real local MERGE interruption and replacement-driver fencing.

Run on Linux through scripts/iceberg/offline.sh. Every catalog is created beneath
a private temporary directory. A fixture-owned SQLite writer transaction blocks
publication after staging registration; no native failpoint or response mock is
used. The native and driver cases retain their cold interruption proofs. The
fence-first and writer-first cases restart Python while its original native
writer survives, then exercise both serializations of the public fence API.
Linux pidfds and child subreaping bind every signal to this drill's process tree.
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
import select
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import ExitStack, closing, contextmanager
from dataclasses import asdict, dataclass
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile, gettempdir
from time import monotonic, sleep
from typing import Any, BinaryIO, Literal, cast
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4

from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog
from repark_dotnet.spark.sql import SparkSession

Phase = Literal["native", "driver", "fence-first", "writer-first"]
_PHASES: tuple[Phase, ...] = ("native", "driver", "fence-first", "writer-first")
_RESTART_PHASES = ("fence-first", "writer-first")
_NAME = "qualification.orders"
_TABLE = "lab." + _NAME
_SQL = (
    f"MERGE INTO {_TABLE} AS t USING incoming AS s ON t.id=s.id "
    "WHEN MATCHED THEN UPDATE SET id=-1-t.id WHEN NOT MATCHED THEN INSERT *"
)


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _write_json(path: Path, value: object) -> None:
    # The controller persists the original ID and table pins before releasing
    # the Python driver. fsync makes this an on-disk recovery input, not a log.
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def _wait(check: Callable[[], object], timeout: float, label: str) -> object:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        result = check()
        if result:
            return result
        sleep(0.002)
    raise RuntimeError(f"Timed out waiting for {label}")


def _proc(pid: int) -> tuple[int, int, int, str]:
    path = Path(f"/proc/{pid}")
    fields = (path / "stat").read_text().rsplit(")", 1)[1].split()
    # state, PPID, process group, session, ... starttime (field 22).
    return int(fields[1]), int(fields[3]), int(fields[19]), fields[0]


def _children(pid: int) -> tuple[int, ...]:
    try:
        return tuple(int(child) for child in Path(f"/proc/{pid}/task/{pid}/children").read_text().split())
    except FileNotFoundError:
        return ()


def _owns_lease(pid: int, attempt: Path) -> bool:
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            if os.readlink(fd) == str(attempt / "lease"):
                return True
        except FileNotFoundError:
            continue
    return False


@dataclass
class _OwnedProcess:
    pid: int
    parent: int
    session: int
    start_ticks: int
    fd: int

    @classmethod
    def capture(cls, pid: int, *, parent: int, session: int) -> _OwnedProcess:
        require(pid != os.getpid() and pid > 1, "Refusing to capture this process or init")
        observed_parent, observed_session, start, state = _proc(pid)
        require(
            observed_parent == parent
            and observed_session == session
            and Path(f"/proc/{pid}").stat().st_uid == os.getuid()
            and state != "Z",
            "The process is not a live same-user child in the owned session",
        )
        open_pidfd = getattr(os, "pidfd_open", None)
        if open_pidfd is not None:
            fd = open_pidfd(pid, 0)
        else:  # The minimum supported Python 3.10 build may omit this wrapper.
            fd = ctypes.CDLL(None, use_errno=True).pidfd_open(pid, 0)
            if fd < 0:
                raise OSError(ctypes.get_errno(), "pidfd_open")
        try:
            require(_proc(pid)[:3] == (parent, session, start), "Process identity changed during pidfd capture")
            return cls(pid, parent, session, start, fd)
        except BaseException:
            os.close(fd)
            raise

    def send(self, number: int) -> None:
        # A pidfd remains bound to the captured task even after PID reuse.
        send_signal = getattr(signal, "pidfd_send_signal", None)
        if send_signal is not None:
            try:
                send_signal(self.fd, number)
            except ProcessLookupError:
                pass
        else:
            status = ctypes.CDLL(None, use_errno=True).pidfd_send_signal(self.fd, number, None, 0)
            if status != 0 and ctypes.get_errno() != 3:  # ESRCH means already exited.
                raise OSError(ctypes.get_errno(), "pidfd_send_signal")

    def kill(self) -> None:
        self.send(signal.SIGKILL)

    def stopped(self) -> bool:
        poll = select.poll()
        poll.register(self.fd, select.POLLIN)
        return bool(poll.poll(0))

    def close(self) -> None:
        os.close(self.fd)


@contextmanager
def _subreaper() -> Iterator[None]:
    # Adopt the native child after deliberate Python-driver loss so we can
    # reap it ourselves rather than leave an orphan for the machine's init.
    libc = ctypes.CDLL(None, use_errno=True)
    previous = ctypes.c_int()
    if libc.prctl(37, ctypes.byref(previous), 0, 0, 0) != 0 or libc.prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "Cannot enable child subreaping")
    try:
        yield
    finally:
        if libc.prctl(36, previous.value, 0, 0, 0) != 0:
            raise OSError(ctypes.get_errno(), "Cannot restore child subreaping")


def _local(root: Path) -> NativeCatalog:
    return NativeCatalog.local(root / "catalog", write_namespaces=["qualification"])


def _warehouse_path(uri: str, warehouse: Path) -> Path:
    parts = urlsplit(uri)
    require(parts.scheme == "file" and not parts.netloc and not parts.query and not parts.fragment, "Nonlocal proof")
    path = Path(unquote(parts.path)).resolve(strict=True)
    require(path.is_relative_to(warehouse.resolve()), "Proof escaped the disposable warehouse")
    return path


def _hashes(root: Path) -> dict[str, str]:
    result = {}
    for path in sorted(root.rglob("*")):
        require(not path.is_symlink(), "Unexpected symlink in disposable warehouse")
        if path.is_file():
            result[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def _preserved(before: dict[str, str], warehouse: Path) -> dict[str, str]:
    after = _hashes(warehouse)
    require(
        all(after.get(path) == digest for path, digest in before.items()),
        "Maintenance deleted or changed warehouse bytes",
    )
    return after


def _expect_unknown(call: Callable[[], object]) -> None:
    try:
        call()
    except CommitUnknown:
        return
    raise RuntimeError("An absent durable receipt was treated as successful")


def _expect_conflict(call: Callable[[], object]) -> None:
    try:
        call()
    except IcebergConflict:
        return
    raise RuntimeError("A conflicting table UUID was allowed to fence an operation")


def _catalog_rows(root: Path) -> dict[str, list[tuple[object, ...]]]:
    # Compare logical durable state, excluding SQLite's transient journal bytes.
    tables = (
        "iceberg_tables",
        "repark_iceberg_commits",
        "repark_iceberg_uncertain",
        "repark_iceberg_merge_staging",
        "repark_iceberg_merge_fences",
    )
    with closing(sqlite3.connect(root / "catalog/catalog.db")) as db:
        present = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {
            table: sorted(db.execute(f'SELECT * FROM "{table}"').fetchall()) for table in tables if table in present
        }


def _no_fence_side_effects(root: Path, call: Callable[[], object]) -> object:
    before, warehouse = _catalog_rows(root), _hashes(root / "catalog/warehouse")
    result = call()
    require(_catalog_rows(root) == before, "Rejected or unknown fence changed durable catalog state")
    require(_hashes(root / "catalog/warehouse") == warehouse, "Rejected or unknown fence changed warehouse bytes")
    return result


def _driver_fixture(root: Path, token: str | None) -> dict[str, Any]:
    require(root.is_absolute() and root == root.resolve(strict=True), "Driver root must be an existing canonical path")
    require(
        root.parent == Path(gettempdir()).resolve() and root.name.startswith("repark-merge-promotion-"),
        "Driver root must be a drill-owned temporary fixture",
    )
    info = root.stat()
    require(info.st_uid == os.getuid() and stat.S_IMODE(info.st_mode) == 0o700, "Driver root is not private and owned")
    for relative in ("intent.json", "catalog", "catalog/catalog.db", "catalog/warehouse", "scratch"):
        path = root / relative
        require(
            path.exists() and path == path.resolve(strict=True) and path.stat().st_uid == os.getuid(),
            "Driver fixture contains an absent, linked or unowned path",
        )
    intent = json.loads((root / "intent.json").read_bytes())
    require(
        token is not None
        and intent["launch_token"] == token
        and intent["controller_pid"] == os.getppid()
        and intent["root"] == str(root)
        and os.getsid(0) == os.getpid(),
        "Driver launch does not match its controller",
    )
    return cast(dict[str, Any], intent)


def _driver(root: Path, token: str | None) -> None:
    intent = _driver_fixture(root, token)
    # Only this disposable driver and its native child use this directory.
    # The controller owns its lifetime even if the driver is killed. Validate
    # the original temp parent first, then redirect Python's cached path too.
    driver_temp = root / "driver-temp"
    driver_temp.mkdir(mode=0o700)
    tempfile.tempdir = os.environ["TMPDIR"] = str(driver_temp)
    operation = UUID(intent["operation_id"])
    catalog = _local(root)
    builder = SparkSession.builder.config("repark.maxStateRows", 128).config(
        "repark.spillDirectory", str(root / "scratch")
    )
    with builder.create() as spark:
        spark.register_catalog("lab", catalog)
        require(catalog.inspect(_NAME)["uuid"] == intent["table_uuid"], "Driver table identity changed")
        spark.range(intent["rows"]).createOrReplaceTempView("incoming")
        _write_json(
            root / "ready.json",
            {"pid": os.getpid(), "operation_id": str(operation), "version": version("repark-dotnet")},
        )
        _wait(lambda: (root / "dispatch").is_file(), intent["timeout"], "controller dispatch")
        try:
            if intent.get("guarded_submission"):
                spark.sql(_SQL, commit_id=operation, expected_table_uuid=intent["table_uuid"])
            else:
                spark.sql(_SQL, commit_id=operation)
        except CommitUnknown:
            _write_json(root / "driver-result.json", {"status": "commit_unknown", "operation_id": str(operation)})
            return
        raise RuntimeError("The obstructed MERGE returned a successful receipt")


def _replacement(root: Path, token: str | None) -> None:
    intent = _driver_fixture(root, token)
    require(intent["phase"] in _RESTART_PHASES, "Replacement requires a restart race")
    catalog = _local(root)
    operation, table_uuid = intent["operation_id"], intent["table_uuid"]
    wrong = str(uuid4())
    _no_fence_side_effects(
        root,
        lambda: _expect_conflict(lambda: catalog.fence_merge(_NAME, operation, expected_table_uuid=wrong)),
    )
    absent = uuid4()
    unknown = _no_fence_side_effects(root, lambda: catalog.fence_merge(_NAME, absent, expected_table_uuid=table_uuid))
    require(getattr(unknown, "status") == "unknown", "An unregistered operation was fenced")
    before, files, snapshots = catalog.inspect(_NAME), catalog.files(_NAME), catalog.snapshots(_NAME)
    warehouse = _hashes(root / "catalog/warehouse")
    first = catalog.fence_merge(_NAME, operation, expected_table_uuid=table_uuid)
    state = _catalog_rows(root)
    repeated = catalog.fence_merge(_NAME, operation, expected_table_uuid=table_uuid)
    require(_catalog_rows(root) == state, "Repeated fence changed durable state")
    require(
        catalog.inspect(_NAME) == before and catalog.files(_NAME) == files and catalog.snapshots(_NAME) == snapshots,
        "Fencing advanced the table or its retained history",
    )
    require(_hashes(root / "catalog/warehouse") == warehouse, "Fencing changed warehouse bytes")
    live = catalog.inspect_merge_promotion(_NAME, operation, expected_table_uuid=table_uuid)
    if intent["phase"] == "fence-first":
        require(first.status == "fenced" and repeated.status == "already-fenced", "Fence did not win publication")
        require(first.receipt is None and repeated.receipt is None, "A fence fabricated a receipt")
        require(live.fenced and live.attempts[0].active_writer, "Replacement did not fence a surviving writer")
        _expect_unknown(lambda: catalog.reconcile(_NAME, operation))
    else:
        require(
            first.status == repeated.status == "already-committed" and first.receipt is not None,
            "Publication winner was not recovered",
        )
        require(first.receipt == repeated.receipt == catalog.reconcile(_NAME, operation), "Receipt recovery changed")
        require(not live.fenced and live.receipt_state == "committed", "Publication winner was fenced")
    _write_json(
        root / "replacement.json",
        {
            "pid": os.getpid(),
            "version": version("repark-dotnet"),
            "first": asdict(first),
            "repeated": asdict(repeated),
            "live_inventory": asdict(live),
            "uuid_conflict_no_side_effects": True,
            "unregistered_no_side_effects": True,
        },
    )


def _run_replacement(root: Path, intent: dict[str, Any], output: BinaryIO) -> dict[str, Any]:
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--_replacement",
        str(root),
        "--_token",
        intent["launch_token"],
    ]
    with subprocess.Popen(command, stdout=output, stderr=output, start_new_session=True) as process:
        owned = _OwnedProcess.capture(process.pid, parent=os.getpid(), session=process.pid)
        try:
            require(process.wait(timeout=intent["timeout"]) == 0, "Replacement Python driver failed")
            require(not Path(f"/proc/{process.pid}").exists(), "Replacement Python driver was not reaped")
        finally:
            children = []
            for pid in _children(process.pid):
                children.append(_OwnedProcess.capture(pid, parent=process.pid, session=process.pid))
            owned.kill()
            process.wait(timeout=10)
            for child in children:
                try:
                    child.kill()
                    _wait(child.stopped, 10, "replacement child cleanup")
                    os.waitpid(child.pid, 0)
                finally:
                    child.close()
            owned.close()
    return cast(dict[str, Any], json.loads((root / "replacement.json").read_bytes()))


def _read_pipe(fd: int) -> bytes:
    result = bytearray()
    while chunk := os.read(fd, 65536):
        result.extend(chunk)
        require(len(result) <= 1 << 20, "Unexpected native output volume")
    return bytes(result)


def _registered(db: sqlite3.Connection, operation: str) -> str | None:
    # A RESERVED writer lock allows native reads and filesystem staging, while
    # Publish's writer transaction must wait. Acquire only after registration.
    try:
        row = db.execute(
            "SELECT attempt_id FROM repark_iceberg_merge_staging WHERE catalog_name='repark' AND operation_id=?",
            (operation,),
        ).fetchone()
        if row is None:
            return None
        db.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError as error:
        if "locked" in str(error):
            return None
        raise
    return str(row[0])


def _promotion(attempt: Path, warehouse: Path) -> dict[str, Any] | None:
    proof = attempt / "promotion.json"
    if not proof.is_file() or (attempt / "payload").exists():
        return None
    try:
        value = json.loads(proof.read_bytes())
    except json.JSONDecodeError:
        return None
    target = _warehouse_path(value["TargetDirectory"], warehouse)
    files = value["Files"]
    require(files and target.is_dir(), "Promotion proof had no completed warehouse payload")
    for file in files:
        path = _warehouse_path(file["FilePath"], warehouse)
        require(
            path.parent == target and path.stat().st_size == file["ExpectedBytes"], "Promoted bytes differ from proof"
        )
    return value


def _interrupt(
    root: Path, phase: Phase, intent: dict[str, Any], *, writer_python: Path | None = None
) -> dict[str, object]:
    timeout = intent["timeout"]
    with _subreaper(), ExitStack() as resources, TemporaryFile() as output:
        environment = os.environ.copy()
        if writer_python is not None:
            # Only the disposable writer uses the prior wheel. The replacement
            # always runs this controller's interpreter and current public API.
            for key in ("REPARK_CLI", "QENGINE_CLI", "PYTHONPATH"):
                environment.pop(key, None)
        driver = subprocess.Popen(
            [
                str(writer_python or sys.executable),
                str(Path(__file__).resolve()),
                "--_driver",
                str(root),
                "--_token",
                intent["launch_token"],
            ],
            stdout=output,
            stderr=output,
            start_new_session=True,
            env=environment,
        )
        captured: list[_OwnedProcess] = []
        try:
            driver_task = _OwnedProcess.capture(driver.pid, parent=os.getpid(), session=driver.pid)
            captured.append(driver_task)
            resources.callback(driver_task.close)
            _wait(
                lambda: (root / "ready.json").is_file() or driver.poll() is not None, timeout, "Python driver readiness"
            )
            require(driver.poll() is None, "Python driver failed before dispatch")
            require(not _children(driver.pid), "Python driver has an unexpected child before dispatch")
            (root / "dispatch").touch(exist_ok=False)
            db = resources.enter_context(
                closing(sqlite3.connect(root / "catalog/catalog.db", timeout=0, isolation_level=None))
            )

            def registered() -> str | None:
                require(driver.poll() is None, "Python driver exited before staging registration")
                return _registered(db, intent["operation_id"])

            attempt_id = str(_wait(registered, timeout, "durable staging registration"))
            # The SQLite lock is released before Python's normal lost-response
            # fence runs. On any exception it is also released before cleanup.
            try:
                attempt = root / "catalog/.repark-merge-staging-v1" / UUID(intent["table_uuid"]).hex
                attempt = attempt / UUID(intent["operation_id"]).hex / UUID(attempt_id).hex
                native_ids = _children(driver.pid)
                require(1 <= len(native_ids) <= 2, "Expected the native writer and at most one session worker")
                for pid in native_ids:
                    child_task = _OwnedProcess.capture(pid, parent=driver.pid, session=driver.pid)
                    captured.append(child_task)
                    resources.callback(child_task.close)
                    require(not _children(pid), "Unexpected descendant of an owned native process")
                writers = [task for task in captured[1:] if _owns_lease(task.pid, attempt)]
                require(len(writers) == 1, "Exactly one captured child must hold this attempt's lease")
                native = writers[0]
                proof = _wait(
                    lambda: _promotion(attempt, root / "catalog/warehouse"), timeout, "atomic warehouse promotion"
                )
                with closing(sqlite3.connect(root / "catalog/catalog.db")) as reader:
                    count = reader.execute(
                        "SELECT COUNT(*) FROM repark_iceberg_commits WHERE operation_id=?", (intent["operation_id"],)
                    ).fetchone()[0]
                require(count == 0, "Operation was published before interruption")
                require(
                    set(_children(driver.pid)) == {task.pid for task in captured[1:]}
                    and all(not _children(task.pid) for task in captured[1:]),
                    "Owned process tree changed",
                )
                _write_json(
                    root / "interruption.json", {"phase": phase, "proof": proof, "pids": [p.pid for p in captured]}
                )
                driver_died_first = False
                restart: dict[str, Any] = {}
                if phase in _RESTART_PHASES:
                    # Keep the original writer alive but remove scheduling from
                    # the race. Reading its exact pipes before driver loss also
                    # prevents a broken response pipe from causing rejection.
                    native.send(signal.SIGSTOP)
                    _wait(lambda: _proc(native.pid)[3] in ("T", "t"), 10, "native writer pause")
                    pipes = {}
                    for stream, number in (("stdout", 1), ("stderr", 2)):
                        fd = os.open(f"/proc/{native.pid}/fd/{number}", os.O_RDONLY | os.O_NONBLOCK)
                        require(stat.S_ISFIFO(os.fstat(fd).st_mode), "Native response was not an owned pipe")
                        resources.callback(os.close, fd)
                        pipes[stream] = fd
                if phase != "native":
                    driver_task.kill()
                    require(driver.wait(timeout=10) == -signal.SIGKILL, "Python driver was not killed")
                    require(not native.stopped(), "The native child exited before Python-driver loss was observed")
                    require(_proc(native.pid)[0] == os.getpid(), "The controller did not adopt its native child")
                    driver_died_first = True
                if phase in _RESTART_PHASES:
                    db.rollback()
                    require(not native.stopped(), "Original native writer did not survive Python restart")
                    if phase == "fence-first":
                        restart["replacement"] = _run_replacement(root, intent, output)
                        require(not native.stopped(), "Original native writer exited before the replacement fenced it")
                    native.send(signal.SIGCONT)
                    _wait(native.stopped, timeout, "resumed native publication attempt")
                    child, status = os.waitpid(native.pid, 0)
                    require(child == native.pid and os.WIFEXITED(status), "Resumed native writer did not exit normally")
                    exit_code = os.WEXITSTATUS(status)
                    stdout, stderr = _read_pipe(pipes["stdout"]), _read_pipe(pipes["stderr"])
                    if phase == "fence-first":
                        require(exit_code != 0 and not stdout, "Fenced late writer published successfully")
                        diagnostic = json.loads(stderr.decode().splitlines()[-1])
                        require(
                            diagnostic["code"] == "iceberg_commit_unknown"
                            or (
                                writer_python is not None
                                and "RePark SQL MERGE operation is fenced." in diagnostic["message"]
                            ),
                            "Late writer failed for a reason other than the durable fence",
                        )
                        restart["native_diagnostic"] = diagnostic
                    else:
                        require(exit_code == 0 and not stderr, "Publication winner did not complete successfully")
                        # The writer hosts the whole SQL statement; its outcome lists the validated receipts.
                        outcome = json.loads(stdout)
                        require(outcome["kind"] == "done", "Native statement did not complete")
                        receipt = outcome["receipts"][-1]
                        require(receipt["operationId"] == intent["operation_id"], "Wrong native publication receipt")
                        restart["native_receipt"] = receipt
                        restart["replacement"] = _run_replacement(root, intent, output)
                    restart.update(
                        writer_survived_driver=True,
                        native_resumed_after_driver_loss=True,
                        native_exit_code=exit_code,
                        writer_version=json.loads((root / "ready.json").read_bytes())["version"],
                    )
                else:
                    native.kill()
                    _wait(native.stopped, 10, "native writer termination")
                if phase != "native":
                    for task in captured[1:]:
                        if phase in _RESTART_PHASES and task is native:
                            continue  # Its natural publication result was reaped above.
                        if not task.stopped():
                            task.kill()
                            _wait(task.stopped, 10, "adopted native process termination")
                        child, status = os.waitpid(task.pid, 0)
                        require(child == task.pid, "The adopted native process was not reaped")
                        if task is native:
                            require(
                                os.WIFSIGNALED(status) and os.WTERMSIG(status) == signal.SIGKILL,
                                "The adopted writer was not reaped after SIGKILL",
                            )
            finally:
                db.rollback()
            if phase == "native":
                require(driver.wait(timeout=20) == 0, "Surviving driver did not record CommitUnknown")
                reply = json.loads((root / "driver-result.json").read_bytes())
                require(
                    reply == {"status": "commit_unknown", "operation_id": intent["operation_id"]},
                    "Wrong original operation",
                )
            require(all(task.stopped() for task in captured), "An owned process survived interruption")
            require(all(not Path(f"/proc/{task.pid}").exists() for task in captured), "An owned process was not reaped")
            return {
                "phase": phase,
                "driver_died_before_native": driver_died_first,
                "terminated_owned_processes": len(captured),
                "complete_owned_tree_reaped": True,
                "attempt_id": attempt_id,
                **restart,
            }
        except BaseException as error:
            output.seek(0)
            diagnostic = output.read(4096).decode(errors="replace")
            if hasattr(error, "add_note"):
                error.add_note(diagnostic)
            elif diagnostic:
                print(diagnostic, file=sys.stderr)
            raise
        finally:
            # Every recipient was captured while its same-user parent/session
            # identity matched. No executable-name matching or broad killpg.
            # Also capture a child dispatched before an earlier setup failure.
            known = {task.pid for task in captured}
            for pid in _children(driver.pid):
                if pid in known:
                    continue
                try:
                    child_task = _OwnedProcess.capture(pid, parent=driver.pid, session=driver.pid)
                except (FileNotFoundError, ProcessLookupError):
                    continue
                captured.append(child_task)
                resources.callback(child_task.close)
            for task in reversed(captured):
                if not task.stopped():
                    task.kill()
                    _wait(task.stopped, 10, "owned process cleanup")
            if driver.poll() is None:
                driver.kill()  # This unreaped Popen child cannot have had its PID reused.
            driver.wait(timeout=10)
            for task in captured[1:]:
                try:
                    os.waitpid(task.pid, os.WNOHANG)
                except ChildProcessError:
                    pass


def _fixture_refs(root: Path, snapshot: int) -> None:
    # No ref DDL exists in the public local writer. This explicitly disposable
    # metadata fixture adds both kinds of retained references before dispatch.
    with closing(sqlite3.connect(root / "catalog/catalog.db")) as db:
        location = db.execute("SELECT metadata_location FROM iceberg_tables WHERE table_name='orders'").fetchone()[0]
    path = _warehouse_path(location, root / "catalog/warehouse")
    metadata = json.loads(path.read_bytes())
    metadata["refs"].update(
        {
            "qualification_tag": {"snapshot-id": snapshot, "type": "tag"},
            "qualification_branch": {"snapshot-id": snapshot, "type": "branch", "min-snapshots-to-keep": 1},
        }
    )
    path.write_text(json.dumps(metadata), encoding="utf-8")


def _restart_case(phase: Phase, *, rows: int, timeout: float, writer_python: Path | None) -> dict[str, object]:
    with TemporaryDirectory(prefix="repark-merge-promotion-") as directory:
        root = Path(directory).resolve()
        (root / "scratch").mkdir(mode=0o700)
        catalog = _local(root)
        catalog.create_namespace("qualification")
        with SparkSession.builder.create() as spark:
            spark.register_catalog("lab", catalog)
            spark.range(64).writeTo(_TABLE).create()
            first = catalog.inspect(_NAME)
            require(first["snapshot_id"] is not None, "Fixture requires a historical snapshot")
            _fixture_refs(root, cast(int, first["snapshot_id"]))
            pinned = spark.table(_TABLE)
            history_files = catalog.files(_NAME, snapshot_id=first["snapshot_id"])
            spark.range(64, 96).writeTo(_TABLE).append()
            before, files, snapshots = catalog.inspect(_NAME), catalog.files(_NAME), catalog.snapshots(_NAME)
            intent: dict[str, Any] = {
                "phase": phase,
                "guarded_submission": writer_python is None,
                "operation_id": str(uuid4()),
                "table_uuid": before["uuid"],
                "snapshot_id": before["snapshot_id"],
                "schema_id": before["schema_id"],
                "spec_id": before["spec_id"],
                "rows": rows,
                "timeout": timeout,
                "root": str(root),
                "controller_pid": os.getpid(),
                "launch_token": str(uuid4()),
            }
            _write_json(root / "intent.json", intent)
            result = _interrupt(root, phase, intent, writer_python=writer_python)
            report = catalog.inspect_merge_promotion(_NAME, intent["operation_id"], expected_table_uuid=before["uuid"])
            require(all(not attempt.active_writer for attempt in report.attempts), "Writer lease survived exit")
            current, current_files, retained = catalog.inspect(_NAME), catalog.files(_NAME), catalog.snapshots(_NAME)
            warehouse = root / "catalog/warehouse"
            protected = _hashes(warehouse)
            if phase == "fence-first":
                require(
                    current == before and current_files == files and retained == snapshots, "Late writer advanced head"
                )
                require(report.fenced and report.receipt_state == "fenced_without_receipt", "Fence was not durable")
                _expect_unknown(lambda: catalog.reconcile(_NAME, intent["operation_id"]))
                spark.range(rows).createOrReplaceTempView("incoming")
                state = _catalog_rows(root)
                _expect_unknown(lambda: spark.sql(_SQL, commit_id=UUID(intent["operation_id"])))
                require(_catalog_rows(root) == state, "Retry of the original operation changed durable state")
                require(_hashes(warehouse) == protected, "Retry of the fenced operation staged new warehouse bytes")
                expected_rows = list(range(96))
            else:
                require(current["snapshot_id"] != before["snapshot_id"], "Publication winner did not advance head")
                require(len(retained) == len(snapshots) + 1, "Publication winner changed unexpected history")
                require(not report.fenced and report.receipt_state == "committed", "Publication winner was fenced")
                receipt = catalog.reconcile(_NAME, intent["operation_id"])
                require(
                    receipt.snapshot_id == current["snapshot_id"] and receipt.commit_id == intent["operation_id"],
                    "Recovered receipt did not identify the publication winner",
                )
                expected_rows = [*range(-96, 0), *range(96, rows)]
            require(sorted(row.id for row in spark.table(_TABLE).collect()) == expected_rows, "Current rows changed")
            require(sorted(row.id for row in pinned.collect()) == list(range(64)), "Historical pinned rows changed")
            require(catalog.files(_NAME, snapshot_id=first["snapshot_id"]) == history_files, "Historical files changed")
            for ref in ("qualification_tag", "qualification_branch"):
                require(
                    sorted(row.id for row in spark.read.iceberg(_TABLE, ref=ref).collect()) == list(range(64)),
                    "Historical named reference changed",
                )
            for apply in (False, True, True):
                cleanup = catalog.recover_merge_staging(_NAME, intent["operation_id"], apply=apply)
                require(
                    cleanup.deleted_files == cleanup.deleted_bytes == cleanup.deleted_attempts == 0,
                    "Staging recovery reclaimed promoted warehouse data",
                )
                require(_hashes(warehouse) == protected, "Staging recovery changed warehouse bytes")
            require(
                catalog.inspect(_NAME) == current
                and catalog.files(_NAME) == current_files
                and catalog.snapshots(_NAME) == retained,
                "Verification or recovery changed snapshots",
            )
            current_pinned = spark.table(_TABLE)
            with closing(sqlite3.connect(root / "catalog/catalog.db")) as db, db:
                db.execute("DELETE FROM iceberg_tables WHERE table_namespace='qualification' AND table_name='orders'")
            spark.range(3).writeTo(_TABLE).create()
            recreated = catalog.inspect(_NAME)
            require(recreated["uuid"] != before["uuid"], "Recreated fixture reused table UUID")
            _no_fence_side_effects(
                root,
                lambda: _expect_conflict(
                    lambda: catalog.fence_merge(_NAME, intent["operation_id"], expected_table_uuid=before["uuid"])
                ),
            )
            _preserved(protected, warehouse)
            require(catalog.inspect(_NAME) == recreated, "Rejected fence changed recreated table")
            require(sorted(row.id for row in spark.table(_TABLE).collect()) == list(range(3)), "Recreated rows changed")
            require(sorted(row.id for row in pinned.collect()) == list(range(64)), "Recreation changed historical pin")
            require(
                sorted(row.id for row in current_pinned.collect()) == expected_rows, "Recreation changed current pin"
            )
            result.update(
                original_intent=intent,
                inventory=asdict(report),
                original_operation_never_published=phase == "fence-first",
                current_and_retained_rows_verified=True,
                snapshots_stable_after_fence=True,
                historical_snapshot_id=first["snapshot_id"],
                historical_pins_and_named_refs_verified=True,
                recreated_uuid_conflict_no_side_effects=True,
                warehouse_sha256_before_maintenance=protected,
            )
            return result


def run_case(
    phase: Phase, *, rows: int = 80_000, timeout: float = 120, writer_python: Path | None = None
) -> dict[str, object]:
    require(phase in _PHASES, "Unknown interruption phase")
    require(sys.platform == "linux" and Path("/proc/self/task").is_dir(), "Linux procfs is required")
    require(8192 <= rows <= 1_000_000 and timeout > 0, "Expected 8192..1000000 rows and a positive timeout")
    require(writer_python is None or phase in _RESTART_PHASES, "Prior writer interpreter requires a restart race")
    if phase in _RESTART_PHASES:
        return _restart_case(phase, rows=rows, timeout=timeout, writer_python=writer_python)
    with TemporaryDirectory(prefix="repark-merge-promotion-") as directory:
        root = Path(directory).resolve()
        (root / "scratch").mkdir(mode=0o700)
        catalog = _local(root)
        catalog.create_namespace("qualification")
        with SparkSession.builder.create() as spark:
            spark.register_catalog("lab", catalog)
            spark.range(64).writeTo(_TABLE).create()
            first = catalog.inspect(_NAME)
            require(first["snapshot_id"] is not None, "Fixture requires a data snapshot")
            _fixture_refs(root, cast(int, first["snapshot_id"]))
            pinned = spark.table(_TABLE)
            spark.range(64, 96).writeTo(_TABLE).append()
            before = catalog.inspect(_NAME)
            files = catalog.files(_NAME)
            history_files = catalog.files(_NAME, snapshot_id=first["snapshot_id"])
            snapshots = catalog.snapshots(_NAME)
            intent: dict[str, Any] = {
                "operation_id": str(uuid4()),
                "table_uuid": before["uuid"],
                "snapshot_id": before["snapshot_id"],
                "schema_id": before["schema_id"],
                "spec_id": before["spec_id"],
                "rows": rows,
                "timeout": timeout,
                "root": str(root),
                "controller_pid": os.getpid(),
                "launch_token": str(uuid4()),
            }
            _write_json(root / "intent.json", intent)
            result = _interrupt(root, phase, intent)
            require(
                catalog.inspect(_NAME) == before and catalog.files(_NAME) == files, "Interrupted MERGE advanced head"
            )
            require(catalog.snapshots(_NAME) == snapshots, "Interrupted MERGE changed retained history or refs")
            _expect_unknown(lambda: catalog.reconcile(_NAME, intent["operation_id"]))
            report = catalog.inspect_merge_promotion(_NAME, intent["operation_id"], expected_table_uuid=before["uuid"])
            require(
                report.table_identity_matches and report.catalog_state_stable,
                "Recovery inventory lost its original identity",
            )
            require(
                report.receipt_state == ("fenced_without_receipt" if phase == "native" else "no_receipt")
                and report.fenced == (phase == "native"),
                "Unexpected durable operation evidence",
            )
            require(len(report.attempts) == 1, "The registered promotion was not inventoried")
            attempt = report.attempts[0]
            require(
                attempt.promotion_state == "observed" and not attempt.active_writer and attempt.files,
                "No abandoned promotion proof",
            )
            for file in attempt.files:
                require(file.exists and file.actual_bytes == file.expected_bytes, "Promoted file was lost")
                require(
                    file.reference_state == "not_observed"
                    and not file.referenced_by_current
                    and not file.retained_snapshot_ids
                    and not file.named_references,
                    "Unpublished data became referenced",
                )
            if phase == "native":
                spark.range(rows).createOrReplaceTempView("incoming")
                _expect_unknown(lambda: spark.sql(_SQL, commit_id=UUID(intent["operation_id"])))
                require(catalog.inspect(_NAME) == before, "Original fenced operation published on retry")
            warehouse = root / "catalog/warehouse"
            protected = _hashes(warehouse)
            maintenance = []
            for apply in (False, True, True):
                recovery = catalog.recover_merge_staging(_NAME, intent["operation_id"], apply=apply)
                require(
                    recovery.deleted_files == recovery.deleted_bytes == recovery.deleted_attempts == 0,
                    "Private staging cleanup reclaimed promoted warehouse data",
                )
                require(
                    recovery.eligible_files == recovery.eligible_bytes == 0, "Promoted data was offered for deletion"
                )
                _preserved(protected, warehouse)
                maintenance.append(asdict(recovery))
            spark.range(9999, 10000).writeTo(_TABLE).append()
            intervening = catalog.inspect(_NAME)
            require(intervening["snapshot_id"] != before["snapshot_id"], "Intervening append did not publish")
            after_append = _hashes(warehouse)
            compact = catalog.compact(
                _NAME,
                expected_table_uuid=before["uuid"],
                expected_snapshot_id=intervening["snapshot_id"],
                expected_schema_id=intervening["schema_id"],
                commit_id=uuid4(),
                small_file_bytes=8 << 20,
            )
            after_compact = _preserved(after_append, warehouse)
            require(compact.status == "committed", "Fixture compaction did not publish")
            require(
                sorted(row.id for row in spark.table(_TABLE).collect()) == [*range(96), 9999], "Current reader changed"
            )
            require(sorted(row.id for row in pinned.collect()) == list(range(64)), "Historical pinned reader changed")
            require(
                catalog.files(_NAME, snapshot_id=first["snapshot_id"]) == history_files,
                "Historical file descriptors changed",
            )
            for ref in ("qualification_tag", "qualification_branch"):
                require(
                    sorted(row.id for row in spark.read.iceberg(_TABLE, ref=ref).collect()) == list(range(64)),
                    "Named ref changed",
                )
            later = catalog.inspect_merge_promotion(_NAME, intent["operation_id"], expected_table_uuid=before["uuid"])
            require(
                all(file.reference_state == "not_observed" for a in later.attempts for file in a.files),
                "Intervening writer made abandoned promotion referenced",
            )
            require(later.attempts == report.attempts, "Promotion evidence changed after append/compaction")
            # Recreate only this fixture's catalog name, leaving all old physical
            # bytes and pinned readers intact. Recovery must keep the old UUID.
            with closing(sqlite3.connect(root / "catalog/catalog.db")) as db, db:
                db.execute("DELETE FROM iceberg_tables WHERE table_namespace='qualification' AND table_name='orders'")
            spark.range(3).writeTo(_TABLE).create()
            recreated = catalog.inspect(_NAME)
            require(recreated["uuid"] != before["uuid"], "Recreated table reused the original UUID")
            mismatch = catalog.inspect_merge_promotion(
                _NAME, intent["operation_id"], expected_table_uuid=before["uuid"]
            )
            require(
                not mismatch.table_identity_matches and mismatch.table_uuid == before["uuid"],
                "Recovery rebound the original identity",
            )
            require(
                mismatch.attempts
                and all(file.reference_state == "unknown" for a in mismatch.attempts for file in a.files),
                "Recreated name was mistaken for complete reference evidence",
            )
            cleanup = catalog.recover_merge_staging(_NAME, intent["operation_id"], apply=True)
            require(
                cleanup.deleted_files == cleanup.deleted_bytes == cleanup.deleted_attempts == 0,
                "Recreation reclaimed old data",
            )
            _preserved(after_compact, warehouse)
            require(
                sorted(row.id for row in pinned.collect()) == list(range(64)),
                "Recreation changed an existing pinned reader",
            )
            result.update(
                original_intent=intent,
                inventory=asdict(report),
                maintenance=maintenance,
                warehouse_sha256_before_maintenance=protected,
                warehouse_sha256_after_compaction=after_compact,
                maintenance_warehouse_deleted_files=0,
                historical_snapshot_id=first["snapshot_id"],
                historical_pins_and_named_refs_verified=True,
                intervening_writer_verified=True,
                recreated_identity_inventory=asdict(mismatch),
                recreated_name_verified=True,
            )
            return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=["all", *_PHASES], default="all")
    parser.add_argument("--rows", type=int, default=80_000)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--writer-python", type=Path, help="Prior-wheel interpreter for the disposable restart writer")
    parser.add_argument("--_driver", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--_replacement", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--_token", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args._driver is not None:
        _driver(args._driver, args._token)
        return
    if args._replacement is not None:
        _replacement(args._replacement, args._token)
        return
    if args.output is not None and (args.output.exists() or not args.output.parent.is_dir()):
        parser.error("Use a new report path in an existing directory")
    if not 8192 <= args.rows <= 1_000_000 or args.timeout <= 0:
        parser.error("Expected 8192..1000000 rows and a positive timeout")
    if args.writer_python is not None and args.phase not in _RESTART_PHASES:
        parser.error("--writer-python requires --phase fence-first or writer-first")
    phases = [phase for phase in _PHASES if args.phase in ("all", phase)]
    result = {
        "version": version("repark-dotnet"),
        "cases": [run_case(p, rows=args.rows, timeout=args.timeout, writer_python=args.writer_python) for p in phases],
    }
    if args.output is not None:
        _write_json(args.output, result)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
