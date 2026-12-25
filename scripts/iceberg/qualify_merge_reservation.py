"""Qualify durable local MERGE reservations across scheduler process loss.

Run the installed wheel through scripts/iceberg/offline.sh for release evidence.
Every table and process belongs to this disposable fixture. The scheduler confirms
the public reservation and is killed before it dispatches a native MERGE. A fresh
replacement either fences before a fresh late writer starts, or recovers the
writer's committed/no-op receipt. --writer-python uses an unmodified prior wheel
and its bundled native executable. A pre-0.86 writer cannot attest its family.
After a guard rejection, the current writer must publish exactly once.
No failpoint, native response mock, credentials,
or nested Linux user/network namespace is needed by the hosted tests.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import sqlite3
import stat
import subprocess
import sys
from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict
from importlib.metadata import distribution, version
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile, gettempdir
from typing import Any, Literal, TypeVar, cast
from uuid import UUID, uuid4

import repark_dotnet
from qualify_merge_promotion import _children, _hashes, _OwnedProcess, _proc, _subreaper, _wait, _write_json, require
from repark_dotnet import _transport
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog
from repark_dotnet.spark.sql import SparkSession

Phase = Literal["fence-first", "writer-first"]
Effect = Literal["mutation", "noop"]
_PHASES: tuple[Phase, ...] = ("fence-first", "writer-first")
_EFFECTS: tuple[Effect, ...] = ("mutation", "noop")
_NAME = "qualification.orders"
_TABLE = "lab." + _NAME
_RESERVATIONS = "repark_iceberg_merge_reservations"
_T = TypeVar("_T")


def _local(root: Path) -> NativeCatalog:
    return NativeCatalog.local(root / "catalog", write_namespaces=["qualification"])


def _runtime(*, require_wheel: bool) -> dict[str, Any]:
    package = Path(repark_dotnet.__file__).resolve()
    bundled = package.parent / "_bin" / ("RePark.Cli.exe" if os.name == "nt" else "RePark.Cli")
    command = _transport._host_command()
    dist = distribution("repark-dotnet")
    direct = json.loads(dist.read_text("direct_url.json") or "{}")
    installed = (
        package.is_relative_to(Path(sys.prefix).resolve())
        and dist.read_text("WHEEL") is not None
        and not direct.get("dir_info", {}).get("editable", False)
    )
    native = bundled.is_file() and command == [str(bundled)]
    require(not require_wheel or (installed and native), "Expected an installed wheel and its bundled native host")
    return {
        "pid": os.getpid(),
        "version": version("repark-dotnet"),
        "python": sys.executable,
        "package": str(package),
        "installed_wheel": installed,
        "bundled_native_host": native,
        "host_command": command,
        "host_sha256": hashlib.sha256(Path(command[-1]).read_bytes()).hexdigest(),
    }


def _catalog_state(root: Path) -> dict[str, Any]:
    # A complete logical snapshot includes lazy reservation/fence schema creation,
    # while excluding SQLite's transient lock/journal files.
    path = root / "catalog/catalog.db"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        schema = db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name").fetchall()
        tables = [row[1] for row in schema if row[0] == "table"]
        return {
            "schema": schema,
            "rows": {
                table: sorted(db.execute('SELECT * FROM "' + table.replace('"', '""') + '"').fetchall(), key=repr)
                for table in tables
            },
        }


def _operation_count(root: Path, table: str, operation: str) -> int:
    with closing(sqlite3.connect(root / "catalog/catalog.db")) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
            return 0
        return cast(int, db.execute(f'SELECT count(*) FROM "{table}" WHERE operation_id=?', (operation,)).fetchone()[0])


def _unchanged(root: Path, call: Callable[[], _T]) -> _T:
    catalog, warehouse = _catalog_state(root), _hashes(root / "catalog/warehouse")
    result = call()
    require(_catalog_state(root) == catalog, "Rejected or repeated recovery changed durable catalog state")
    require(_hashes(root / "catalog/warehouse") == warehouse, "Recovery changed warehouse bytes")
    return result


def _reject(call: Callable[[], Any], *, missing: bool = False) -> dict[str, str]:
    try:
        call()
    except IcebergConflict as error:
        require(not missing, "Missing identity was reported as a UUID conflict")
        return {"type": type(error).__name__, "message": str(error)}
    except _transport.QueryError as error:
        require(missing and "No such Iceberg table" in str(error), "Unexpected recovery failure")
        return {"type": type(error).__name__, "message": str(error)}
    raise RuntimeError("An invalid table identity authorized recovery")


def _fixture(root: Path, token: str | None) -> dict[str, Any]:
    require(root.is_absolute() and root == root.resolve(strict=True), "Stage root must be canonical")
    require(
        root.parent == Path(gettempdir()).resolve() and root.name.startswith("repark-merge-reservation-"),
        "Stage root must be a drill-owned temporary fixture",
    )
    require(root.stat().st_uid == os.getuid() and stat.S_IMODE(root.stat().st_mode) == 0o700, "Unowned fixture")
    for name in ("intent.json", "catalog", "catalog/catalog.db", "catalog/warehouse", "scratch"):
        path = root / name
        require(path == path.resolve(strict=True) and path.stat().st_uid == os.getuid(), "Linked or unowned fixture")
    intent = cast(dict[str, Any], json.loads((root / "intent.json").read_bytes()))
    require(
        token is not None
        and token == intent["launch_token"]
        and intent["root"] == str(root)
        and intent["controller_pid"] == os.getppid()
        and os.getsid(0) == os.getpid(),
        "Stage launch does not match its controller",
    )
    return intent


def _scheduler(root: Path, intent: dict[str, Any]) -> None:
    catalog, operation, table_uuid = _local(root), intent["operation_id"], intent["table_uuid"]
    runtime = _runtime(require_wheel=intent["require_installed_wheel"])
    warehouse = _hashes(root / "catalog/warehouse")
    first = catalog.reserve_merge(_NAME, operation, expected_table_uuid=table_uuid)
    repeated = _unchanged(root, lambda: catalog.reserve_merge(_NAME, operation, expected_table_uuid=table_uuid))
    require(first.status == "reserved" and repeated.status == "already-reserved", "Reservation was not durable")
    require(first.receipt is None and repeated.receipt is None, "Reservation fabricated a write receipt")
    require(_hashes(root / "catalog/warehouse") == warehouse, "Reservation changed warehouse bytes")
    require(not _children(os.getpid()), "Scheduler still has a native child before dispatch")
    require(_operation_count(root, _RESERVATIONS, operation) == 1, "Missing durable reservation row")
    require(_operation_count(root, "repark_iceberg_merge_staging", operation) == 0, "MERGE already registered")
    require(_operation_count(root, "repark_iceberg_commits", operation) == 0, "MERGE already committed")
    _write_json(
        root / "reserved.pending.json", {"runtime": runtime, "first": asdict(first), "repeated": asdict(repeated)}
    )
    os.replace(root / "reserved.pending.json", root / "reserved.json")
    # There is deliberately no dispatch path. Only the controller's SIGKILL ends
    # this scheduler after the confirmed reservation has reached durable storage.
    signal.pause()
    raise RuntimeError("Scheduler unexpectedly resumed")


def _replacement(root: Path, intent: dict[str, Any]) -> None:
    catalog, operation, table_uuid = _local(root), intent["operation_id"], intent["table_uuid"]
    runtime = _runtime(require_wheel=intent["require_installed_wheel"])
    before, files, snapshots = catalog.inspect(_NAME), catalog.files(_NAME), catalog.snapshots(_NAME)
    warehouse = _hashes(root / "catalog/warehouse")
    reserve = _unchanged(root, lambda: catalog.reserve_merge(_NAME, operation, expected_table_uuid=table_uuid))
    first = catalog.fence_merge(_NAME, operation, expected_table_uuid=table_uuid)
    repeated = _unchanged(root, lambda: catalog.fence_merge(_NAME, operation, expected_table_uuid=table_uuid))
    reserved_again = _unchanged(root, lambda: catalog.reserve_merge(_NAME, operation, expected_table_uuid=table_uuid))
    if intent["phase"] == "fence-first":
        require(reserve.status == "already-reserved", "Replacement did not restore the original reservation")
        require(first.status == "fenced" and repeated.status == reserved_again.status == "already-fenced", "Fence lost")
        require(first.receipt is repeated.receipt is reserved_again.receipt is None, "Fence fabricated a receipt")
        try:
            catalog.reconcile(_NAME, operation)
        except CommitUnknown:
            pass
        else:
            raise RuntimeError("Fenced reservation acquired a receipt")
    else:
        require(
            reserve.status == first.status == repeated.status == reserved_again.status == "already-committed",
            "Replacement did not recover the publication winner",
        )
        require(
            reserve.receipt
            == first.receipt
            == repeated.receipt
            == reserved_again.receipt
            == catalog.reconcile(_NAME, operation),
            "Reservation, fence and reconciliation disagree on the committed receipt",
        )
    maintenance = []
    for apply in (False, True, True):
        result = catalog.recover_merge_staging(_NAME, operation, apply=apply)
        require(result.deleted_attempts == result.deleted_files == result.deleted_bytes == 0, "Recovery deleted data")
        maintenance.append(asdict(result))
    require(catalog.inspect(_NAME) == before and catalog.files(_NAME) == files, "Recovery changed the head")
    require(catalog.snapshots(_NAME) == snapshots, "Recovery changed retained history")
    require(_hashes(root / "catalog/warehouse") == warehouse, "Recovery changed warehouse bytes")
    _write_json(
        root / "replacement.json",
        {
            "runtime": runtime,
            "reserve": asdict(reserve),
            "first": asdict(first),
            "repeated": asdict(repeated),
            "reserved_again": asdict(reserved_again),
            "maintenance": maintenance,
            "warehouse_unchanged": True,
            "head_and_history_unchanged": True,
        },
    )


def _errors(error: BaseException) -> list[dict[str, Any]]:
    result = []
    while error is not None:
        result.append({"type": type(error).__name__, "code": getattr(error, "code", None), "message": str(error)})
        error = error.__cause__  # type: ignore[assignment]
    return result


def _fence_rejection(root: Path, intent: dict[str, Any], chain: list[dict[str, Any]]) -> str:
    with closing(sqlite3.connect(root / "catalog/catalog.db")) as db:
        rows = db.execute(
            "SELECT catalog_name,namespace,table_name,table_uuid,operation_id FROM repark_iceberg_merge_fences "
            "WHERE operation_id=?",
            (intent["operation_id"],),
        ).fetchall()
    require(
        rows == [("repark", "qualification", "orders", intent["table_uuid"], intent["operation_id"])],
        "Late writer rejection has no matching durable fence",
    )
    if any("fenc" in item["message"].lower() for item in chain):
        return "explicit-native-fence-rejection"
    # The 0.82+ typed exception intentionally exposes only the operation ID;
    # RequestError strips its inner fence reason. Require that exact native
    # failure code and ID, plus the independently read durable fence above.
    require(
        any(item["code"] == "iceberg_commit_unknown" and intent["operation_id"] in item["message"] for item in chain),
        "Late writer failed for another reason",
    )
    return "native-commit-unknown-with-exact-durable-fence"


def _legacy(runtime: dict[str, Any]) -> bool:
    return tuple(map(int, runtime["version"].split(".")[:2])) < (0, 86)


def _writer(root: Path, intent: dict[str, Any]) -> None:
    runtime = _runtime(require_wheel=intent["require_writer_wheel"])
    catalog = _local(root)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.range(24).createOrReplaceTempView("incoming")
        action = (
            "WHEN MATCHED THEN UPDATE SET id=-1-t.id WHEN NOT MATCHED THEN INSERT *"
            if intent["effect"] == "mutation"
            else "WHEN MATCHED AND s.id < 0 THEN UPDATE SET id=s.id"
        )
        sql = f"MERGE INTO {_TABLE} AS t USING incoming AS s ON t.id=s.id {action}"
        try:
            # Keep the legacy writer's real public path unmodified. Reservation
            # and replacement fencing are exclusively current-version actions.
            spark.sql(sql, commit_id=UUID(intent["operation_id"]))
        except RuntimeError as error:
            chain = _errors(error)
            result: dict[str, Any]
            if intent["phase"] == "fence-first":
                proof = _fence_rejection(root, intent, chain)
                result = {"status": "fence-rejected", "errors": chain, "fence_rejection_proof": proof}
            else:
                require(runtime["installed_wheel"] and _legacy(runtime), "The publication winner failed")
                require(
                    any("operation ID is reserved for SQL MERGE" in item["message"] for item in chain),
                    "Legacy writer did not hit the family guard",
                )
                result = {"status": "family-rejected", "errors": chain}
        else:
            require(intent["phase"] == "writer-first", "Fenced late writer reported success")
            receipt = catalog.reconcile(_NAME, intent["operation_id"])
            require(
                receipt.status == ("unchanged" if intent["effect"] == "noop" else "replayed"), "Wrong recovered receipt"
            )
            result = {"status": "published", "receipt": asdict(receipt)}
    require(not _children(os.getpid()), "Late writer did not reap its native children")
    _write_json(root / "writer.json", {"runtime": runtime, **result})


def _cleanup_stage(process: subprocess.Popen[bytes]) -> None:
    # Stop the exact owned driver before discovering its children. Signals use
    # captured pidfds, never executable-name matching or broad process groups.
    captured = []
    if process.poll() is None:
        owner = _OwnedProcess.capture(process.pid, parent=os.getpid(), session=process.pid)
        try:
            owner.send(signal.SIGSTOP)
            _wait(lambda: _proc(process.pid)[3] in ("T", "t"), 10, "stage pause for cleanup")
            for pid in _children(process.pid):
                captured.append(_OwnedProcess.capture(pid, parent=process.pid, session=process.pid))
            owner.kill()
            process.wait(timeout=10)
        finally:
            owner.close()
    # Subreaping also catches a child left behind by an unexpectedly failed stage.
    known = {child.pid for child in captured}
    for pid in _children(os.getpid()):
        if pid != process.pid and pid not in known and _proc(pid)[1] == process.pid:
            captured.append(_OwnedProcess.capture(pid, parent=os.getpid(), session=process.pid))
    for child in captured:
        try:
            require(not _children(child.pid), "Unexpected descendant of an owned native process")
            child.kill()
            _wait(child.stopped, 10, "stage child cleanup")
            os.waitpid(child.pid, 0)
        finally:
            child.close()


def _run_stage(root: Path, intent: dict[str, Any], stage: str, *, writer_python: Path | None = None) -> dict[str, Any]:
    environment = os.environ.copy()
    if writer_python is not None:
        for key in ("REPARK_CLI", "QENGINE_CLI", "PYTHONPATH"):
            environment.pop(key, None)
    command = [
        str(writer_python or sys.executable),
        str(Path(__file__).resolve()),
        "--_stage",
        stage,
        "--_root",
        str(root),
        "--_token",
        intent["launch_token"],
    ]
    with (
        TemporaryFile() as output,
        subprocess.Popen(command, env=environment, stdout=output, stderr=output, start_new_session=True) as process,
    ):
        try:
            if stage == "scheduler":
                _wait(
                    lambda: (root / "reserved.json").exists() or process.poll() is not None,
                    intent["timeout"],
                    "confirmed reservation",
                )
                require(process.poll() is None, "Scheduler exited before confirmed reservation")
                require(not _children(process.pid), "Scheduler dispatched a native writer before interruption")
                require(
                    _operation_count(root, "repark_iceberg_merge_staging", intent["operation_id"]) == 0,
                    "Scheduler's MERGE registered before interruption",
                )
                owned = _OwnedProcess.capture(process.pid, parent=os.getpid(), session=process.pid)
                try:
                    owned.kill()
                    require(process.wait(timeout=10) == -signal.SIGKILL, "Scheduler was not killed")
                finally:
                    owned.close()
                name = "reserved"
            else:
                require(process.wait(timeout=intent["timeout"]) == 0, f"{stage.capitalize()} process failed")
                name = stage
            return cast(dict[str, Any], json.loads((root / f"{name}.json").read_bytes()))
        except BaseException as error:
            output.seek(0)
            raise RuntimeError(f"{stage} failed: {output.read()[-8000:].decode(errors='replace')}") from error
        finally:
            _cleanup_stage(process)


def _identity_guards(root: Path, catalog: NativeCatalog, operation: str, table_uuid: str) -> None:
    for method in (catalog.reserve_merge, catalog.fence_merge):
        _unchanged(root, lambda: _reject(lambda: method(_NAME, operation, expected_table_uuid=str(uuid4()))))
        _unchanged(
            root,
            lambda: _reject(
                lambda: method("qualification.missing", operation, expected_table_uuid=table_uuid), missing=True
            ),
        )


def run_case(
    phase: Phase,
    effect: Effect,
    *,
    timeout: float = 60,
    writer_python: Path | None = None,
    require_installed_wheel: bool = False,
) -> dict[str, Any]:
    require(
        phase in _PHASES and effect in _EFFECTS and timeout > 0, "Expected a valid phase/effect and positive timeout"
    )
    require(sys.platform == "linux" and Path("/proc/self/task").is_dir(), "Linux procfs and pidfds are required")
    runtime = _runtime(require_wheel=require_installed_wheel)
    with _subreaper(), TemporaryDirectory(prefix="repark-merge-reservation-") as directory:
        root = Path(directory).resolve()
        (root / "scratch").mkdir(mode=0o700)
        catalog = _local(root)
        catalog.create_namespace("qualification")
        with SparkSession.builder.create() as spark:
            spark.register_catalog("lab", catalog)
            spark.range(8).writeTo(_TABLE).create()
            pinned = spark.table(_TABLE)
            first = catalog.inspect(_NAME)
            spark.range(8, 16).writeTo(_TABLE).append()
            before, files, snapshots = catalog.inspect(_NAME), catalog.files(_NAME), catalog.snapshots(_NAME)
            history_files = catalog.files(_NAME, snapshot_id=first["snapshot_id"])
            operation, table_uuid = str(uuid4()), before["uuid"]
            _identity_guards(root, catalog, operation, table_uuid)
            intent = {
                "root": str(root),
                "controller_pid": os.getpid(),
                "launch_token": str(uuid4()),
                "operation_id": operation,
                "table_uuid": table_uuid,
                "snapshot_id": before["snapshot_id"],
                "phase": phase,
                "effect": effect,
                "timeout": timeout,
                "require_installed_wheel": require_installed_wheel,
                "require_writer_wheel": require_installed_wheel or writer_python is not None,
            }
            _write_json(root / "intent.json", intent)
            original = _run_stage(root, intent, "scheduler")
            require(catalog.inspect(_NAME) == before and catalog.files(_NAME) == files, "Reservation advanced the head")
            require(catalog.snapshots(_NAME) == snapshots, "Reservation changed retained history")
            legacy_rejection = None
            if phase == "fence-first":
                replacement = _run_stage(root, intent, "replacement")
                writer = _run_stage(root, intent, "writer", writer_python=writer_python)
            else:
                writer = _run_stage(root, intent, "writer", writer_python=writer_python)
                if writer_python is not None and _legacy(writer["runtime"]):
                    require(writer["status"] == "family-rejected", "Legacy publication bypassed the MERGE guard")
                    require(
                        catalog.inspect(_NAME) == before and catalog.files(_NAME) == files,
                        "Legacy writer moved the head",
                    )
                    require(catalog.snapshots(_NAME) == snapshots, "Legacy writer changed history")
                    require(
                        _operation_count(root, "repark_iceberg_commits", operation) == 0,
                        "Legacy receipt escaped rollback",
                    )
                    require(
                        catalog.lookup_merge(_NAME, operation, expected_table_uuid=table_uuid).status == "reserved",
                        "Lost reservation",
                    )
                    legacy_rejection = writer
                    (root / "writer.json").rename(root / "legacy-writer.json")
                    writer = _run_stage(root, intent, "writer")
                replacement = _run_stage(root, intent, "replacement")
                require(
                    writer["receipt"] == replacement["first"]["receipt"], "Fresh drivers recovered different receipts"
                )
            current = catalog.inspect(_NAME)
            changed = phase == "writer-first" and effect == "mutation"
            expected_rows = [*range(-16, 0), *range(16, 24)] if changed else list(range(16))
            require((current["snapshot_id"] != before["snapshot_id"]) == changed, "Wrong final table head")
            require(len(current["history"]) == len(before["history"]) + int(changed), "Wrong final snapshot history")
            require(sorted(row.id for row in spark.table(_TABLE).collect()) == expected_rows, "Wrong final rows")
            require(sorted(row.id for row in pinned.collect()) == list(range(8)), "Retained pinned rows changed")
            require(catalog.files(_NAME, snapshot_id=first["snapshot_id"]) == history_files, "Retained files changed")
            if not changed:
                require(
                    current == before and catalog.files(_NAME) == files and catalog.snapshots(_NAME) == snapshots,
                    "A fence or no-op changed head, files or retained history",
                )
            require(_operation_count(root, _RESERVATIONS, operation) == 1, "Reservation disappeared after recovery")
            require(
                _operation_count(root, "repark_iceberg_commits", operation) == int(phase == "writer-first"),
                "Wrong durable original-operation receipt count",
            )
            # Remove only this fixture's binding, retaining all old warehouse
            # bytes. Both a missing name and a new identity must reject recovery.
            with closing(sqlite3.connect(root / "catalog/catalog.db")) as db, db:
                db.execute("DELETE FROM iceberg_tables WHERE table_namespace='qualification' AND table_name='orders'")
            for method in (catalog.reserve_merge, catalog.fence_merge):
                _unchanged(
                    root,
                    lambda: _reject(lambda: method(_NAME, operation, expected_table_uuid=table_uuid), missing=True),
                )
            spark.range(3).writeTo(_TABLE).create()
            recreated = catalog.inspect(_NAME)
            require(recreated["uuid"] != table_uuid, "Recreated fixture reused its UUID")
            for method in (catalog.reserve_merge, catalog.fence_merge):
                _unchanged(root, lambda: _reject(lambda: method(_NAME, operation, expected_table_uuid=table_uuid)))
            require(
                catalog.inspect(_NAME) == recreated
                and sorted(row.id for row in spark.table(_TABLE).collect()) == [0, 1, 2],
                "Recovery changed the recreated table",
            )
            require(sorted(row.id for row in pinned.collect()) == list(range(8)), "Recreation changed the retained pin")
            return {
                "phase": phase,
                "effect": effect,
                "controller": runtime,
                "original": original,
                "replacement": replacement,
                "writer": writer,
                "legacy_rejection": legacy_rejection,
                "operation_id": operation,
                "table_uuid": table_uuid,
                "scheduler_killed_before_native_registration": True,
                "reservation_survived_process_loss": True,
                "fresh_stage_pids": [
                    original["runtime"]["pid"],
                    replacement["runtime"]["pid"],
                    writer["runtime"]["pid"],
                ],
                "final_snapshot_id": current["snapshot_id"],
                "head_advanced": changed,
                "final_rows": expected_rows,
                "current_and_retained_rows_verified": True,
                "missing_and_recreated_identity_rejected": True,
                "complete_owned_tree_reaped": True,
            }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=["all", *_PHASES], default="all")
    parser.add_argument("--effect", choices=["all", *_EFFECTS], default="all")
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--writer-python", type=Path, help="Unmodified installed prior-wheel interpreter")
    parser.add_argument("--require-installed-wheel", action="store_true")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--_stage", choices=["scheduler", "replacement", "writer"], help=argparse.SUPPRESS)
    parser.add_argument("--_root", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--_token", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args._stage is not None:
        require(args._root is not None, "A stage requires its controller fixture")
        intent = _fixture(args._root, args._token)
        {"scheduler": _scheduler, "replacement": _replacement, "writer": _writer}[args._stage](args._root, intent)
        return
    if args.timeout <= 0 or (args.output is not None and (args.output.exists() or not args.output.parent.is_dir())):
        parser.error("Use a positive timeout and a new report path in an existing directory")
    phases = [phase for phase in _PHASES if args.phase in ("all", phase)]
    effects = [effect for effect in _EFFECTS if args.effect in ("all", effect)]
    result = {
        "version": version("repark-dotnet"),
        "cases": [
            run_case(
                phase,
                effect,
                timeout=args.timeout,
                writer_python=args.writer_python,
                require_installed_wheel=args.require_installed_wheel,
            )
            for phase in phases
            for effect in effects
        ],
    }
    if args.output is not None:
        _write_json(args.output, result)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
