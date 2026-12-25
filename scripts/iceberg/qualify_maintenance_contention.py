"""Offline, disposable local Iceberg maintenance/append contention qualification.

Run with scripts/iceberg/offline.sh PYTHON THIS_SCRIPT --rounds 10 --output NEW.json.
Each round races compaction/append and schema reorder/append from the same exact
base in independent sessions. A subprocess deadline bounds even stalled native
calls. This is a correctness drill, not a throughput benchmark or REST drill.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import subprocess
import sys
import traceback
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import monotonic, sleep
from typing import Literal, TypedDict, cast
from uuid import uuid4

import pyarrow as pa
from repark_dotnet import Session
from repark_dotnet.iceberg import (
    Catalog,
    CommitUnknown,
    CompactionReceipt,
    IcebergConflict,
    NativeCatalog,
    SchemaChange,
    SchemaReceipt,
    TableInspection,
    WriteReceipt,
)

NAME = "qualification.events"
TABLE = "local." + NAME
SCHEMA = pa.schema([("id", pa.int64()), ("label", pa.string())])
Mode = Literal["compact", "schema"]
Role = Literal["append", "maintenance"]
Receipt = WriteReceipt | CompactionReceipt | SchemaReceipt


class Base(TypedDict):
    expected_table_uuid: str
    expected_snapshot_id: int
    expected_schema_id: int
    commit_id: str


@dataclass(frozen=True)
class Outcome:
    role: Role
    status: str
    commit_id: str
    started: float
    finished: float
    receipt: Receipt | None = None
    error: str | None = None


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def local(root: Path) -> NativeCatalog:
    return Catalog.local(root, name="local", write_namespaces=["qualification"])


def fixture(start: int, count: int) -> pa.Table:
    return pa.Table.from_pylist(
        [{"id": n, "label": None if n % 3 == 0 else f"synthetic-雪-{n}"} for n in range(start, start + count)],
        schema=SCHEMA,
    )


def base_for(pin: TableInspection) -> Base:
    snapshot = pin["snapshot_id"]
    require(snapshot is not None, "Expected a nonempty base snapshot")
    return {
        "expected_table_uuid": pin["uuid"],
        "expected_snapshot_id": cast(int, snapshot),
        "expected_schema_id": pin["schema_id"],
        "commit_id": str(uuid4()),
    }


def submit(
    session: Session, catalog: NativeCatalog, role: Role, mode: Mode, base: Base, rows: int, *, changed: bool = False
) -> Receipt:
    if role == "append":
        return session.createDataFrame(fixture(rows + int(changed), rows)).write.iceberg(TABLE, mode="append", **base)
    if mode == "compact":
        return catalog.compact(NAME, small_file_bytes=(8 << 20) + int(changed), max_rows=2 * rows, **base)
    # Reordering preserves the append's field names and types while changing the
    # schema ID; the append must still reject the stale explicit schema guard.
    changes: list[SchemaChange] = [{"op": "move_first", "column": "id" if changed else "label"}]
    return catalog.evolve_schema(NAME, changes, **base)


def receipt_identity(receipt: Receipt) -> dict[str, object]:
    return {key: value for key, value in asdict(receipt).items() if key != "status"}


def rows_digest(data: pa.Table, expected: pa.Table, label: str) -> str:
    actual = data.select(SCHEMA.names).sort_by("id")
    require(actual.equals(expected), f"{label}: missing, duplicate, or changed rows; actual={actual.to_pylist()[:8]}")
    return hashlib.sha256(json.dumps(actual.to_pylist(), sort_keys=True).encode()).hexdigest()


def checkpoint(root: Path, report: dict[str, object], phase: str) -> None:
    report["phase"] = phase
    target = root.with_suffix(".progress.json")
    temporary = target.with_suffix(".tmp")
    temporary.write_text(json.dumps(report, sort_keys=True), encoding="utf-8")
    temporary.replace(target)


def trial(
    root: Path, mode: Mode, rows: int, timeout: float, report: dict[str, object], append_delay_ms: int = 0
) -> None:
    root.mkdir(mode=0o700)
    catalog = local(root)
    catalog.create_namespace("qualification")
    with Session() as session:
        session.register_catalog("local", catalog)
        # Two physical files are necessary to prevent a compaction no-op.
        for offset in (0, rows // 2):
            session.createDataFrame(fixture(offset, rows // 2)).write.iceberg(
                TABLE,
                mode="create" if offset == 0 else "append",
                expected_snapshot_id=None if offset == 0 else catalog.inspect(NAME)["snapshot_id"],
                commit_id=uuid4(),
            )
    before = catalog.inspect(NAME)
    original_fields = catalog.inspect_snapshot(NAME)["current_schema"]["fields"]
    files_before = catalog.files(NAME)
    require(len(files_before) == 2, "Fixture must contain exactly two small files")
    append_base, maintenance_base = base_for(before), base_for(before)
    report.update(base=asdict_pin(before), operations={"append": append_base, "maintenance": maintenance_base})
    checkpoint(root, report, "race")
    gate = Barrier(2, timeout=timeout / 2)

    def compete(role: Role, base: Base) -> Outcome:
        # Neither the Session nor the Catalog is shared with the other writer.
        other = local(root)
        with Session() as writer:
            writer.register_catalog("local", other)
            require(other.inspect(NAME) == before, f"{role}: independently opened base changed before release")
            gate.wait()
            if role == "append" and append_delay_ms:
                sleep(append_delay_ms / 1000)
            started = monotonic()
            try:
                receipt = submit(writer, other, role, mode, base, rows)
                return Outcome(role, receipt.status, base["commit_id"], started, monotonic(), receipt)
            except IcebergConflict as error:
                return Outcome(role, "conflict", base["commit_id"], started, monotonic(), error=str(error))
            except CommitUnknown as error:
                # Record and fail closed even if authoritative recovery finds a
                # receipt: this drill expects unambiguous local acknowledgements.
                return Outcome(role, "unknown", base["commit_id"], started, monotonic(), error=str(error))
            except Exception as error:
                return Outcome(
                    role, "error", base["commit_id"], started, monotonic(), error=f"{type(error).__name__}: {error}"
                )

    with Session() as reader:
        reader.register_catalog("local", local(root))
        pinned = reader.read.iceberg(TABLE, snapshot_id=before["snapshot_id"], reader="native")
        rows_digest(pinned.toArrow(), fixture(0, rows), "Initial pinned reader")
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(compete, "append", append_base)
            second = pool.submit(compete, "maintenance", maintenance_base)
            outcomes = [first.result(timeout=timeout), second.result(timeout=timeout)]
        report["outcomes"] = [asdict(outcome) for outcome in outcomes]
        checkpoint(root, report, "verify_outcomes")
        winners = [outcome for outcome in outcomes if outcome.status == "committed"]
        require(
            len(winners) == 1 and sum(outcome.status == "conflict" for outcome in outcomes) == 1,
            f"Expected exactly one committed winner and one conflict: {outcomes!r}",
        )
        winner = winners[0]
        loser = next(outcome for outcome in outcomes if outcome.role != winner.role)
        report["winner"] = winner.role
        overlap = min(o.finished for o in outcomes) - max(o.started for o in outcomes)
        report["submission_overlap_seconds"] = overlap
        require(overlap > 0, "Submissions did not overlap; reduce append-delay-ms and rerun")
        after = catalog.inspect(NAME)
        require(after["uuid"] == before["uuid"], "Table UUID changed")
        snapshots_added = int(winner.role == "append" or mode == "compact")
        require(
            after["history"][: len(before["history"])] == before["history"]
            and len(after["history"]) == len(before["history"]) + snapshots_added,
            "History changed or does not identify exactly one publication",
        )
        schema_won = mode == "schema" and winner.role == "maintenance"
        require(after["schema_id"] == before["schema_id"] + int(schema_won), "Unexpected schema identity")
        require(winner.receipt is not None, "Winner has no receipt")
        receipt = cast(Receipt, winner.receipt)
        require(
            receipt.table_uuid == before["uuid"]
            and receipt.snapshot_id == after["snapshot_id"]
            and receipt.commit_id == winner.commit_id,
            "Winner receipt does not identify the authoritative head",
        )
        if isinstance(receipt, CompactionReceipt):
            require((receipt.input_files, receipt.output_files, receipt.rows) == (2, 1, rows), "Bad compaction receipt")
        if isinstance(receipt, WriteReceipt):
            require(receipt.rows == rows, "Bad append receipt")
        if isinstance(receipt, SchemaReceipt):
            require(receipt.schema_id == after["schema_id"], "Bad schema receipt")
        expected = fixture(0, rows * (2 if winner.role == "append" else 1))
        report["rows_sha256"] = rows_digest(reader.read.iceberg(TABLE).toArrow(), expected, "Current winner rows")
        report["pinned_rows_sha256"] = rows_digest(pinned.toArrow(), fixture(0, rows), "Pinned reader after race")
        require(catalog.files(NAME, snapshot_id=before["snapshot_id"]) == files_before, "Pinned files changed")
        require(len(catalog.snapshots(NAME)) == len(after["history"]), "Snapshot inventory differs from history")
        fields = catalog.inspect_snapshot(NAME)["current_schema"]["fields"]
        require([f["name"] for f in fields] == (["label", "id"] if schema_won else SCHEMA.names), "Bad schema order")
        require(
            sorted(fields, key=lambda f: f["field_id"]) == sorted(original_fields, key=lambda f: f["field_id"]),
            "Schema field identities or types changed",
        )
        current_files = catalog.files(NAME)
        old_paths = {f["file_path"] for f in files_before}
        new_paths = {f["file_path"] for f in current_files}
        require(
            sum(f["record_count"] for f in current_files) == expected.num_rows, "File record counts differ from rows"
        )
        if winner.role == "append":
            require(old_paths < new_paths and len(new_paths - old_paths) == 1, "Append rewrote or lost base files")
            require(all(f in current_files for f in files_before), "Append changed retained file metadata")
        elif mode == "compact":
            require(len(current_files) == 1 and not old_paths & new_paths, "Compaction did not replace both base files")
        else:
            require(current_files == files_before, "Schema evolution changed physical files")
        tip = catalog.inspect_snapshot(NAME)["snapshot"]
        if tip is None:
            raise RuntimeError("Missing winning snapshot")
        if snapshots_added:
            require(
                tip["parent_snapshot_id"] == before["snapshot_id"]
                and tip["operation"] == ("append" if winner.role == "append" else "replace"),
                "Winning snapshot operation or parent differs",
            )
        with Session() as verifier:
            checkpoint(root, report, "reconcile_and_replay")
            reopened = local(root)
            verifier.register_catalog("local", reopened)
            recovered = reopened.reconcile(NAME, winner.commit_id)
            require(type(recovered) is type(receipt), "Recovered receipt kind changed")
            require(
                receipt_identity(cast(Receipt, recovered)) == receipt_identity(receipt), "Recovered receipt changed"
            )
            try:
                reopened.reconcile(NAME, loser.commit_id)
            except CommitUnknown as error:
                require("No matching Iceberg receipt" in str(error), f"Unexpected reconciliation failure: {error}")
            else:
                raise RuntimeError("Losing operation unexpectedly has a durable receipt")
            files_after = reopened.files(NAME)
            win_base = append_base if winner.role == "append" else maintenance_base
            replay = submit(verifier, reopened, winner.role, mode, win_base, rows)
            require(replay.status == "replayed", "Winner did not replay")
            require(receipt_identity(replay) == receipt_identity(receipt), "Replay changed receipt identity")
            try:
                submit(verifier, reopened, winner.role, mode, win_base, rows, changed=True)
            except IcebergConflict:
                pass
            else:
                raise RuntimeError("Changed intent reused the winning operation ID")
            lose_base = append_base if loser.role == "append" else maintenance_base
            try:
                submit(verifier, reopened, loser.role, mode, lose_base, rows)
            except IcebergConflict:
                pass
            else:
                raise RuntimeError("Stale losing operation did not conflict again")
            require(
                reopened.inspect(NAME) == after and reopened.files(NAME) == files_after, "Retry changed head or files"
            )
            require(
                receipt_identity(cast(Receipt, reopened.reconcile(NAME, winner.commit_id)))
                == receipt_identity(receipt),
                "Retry changed durable winner proof",
            )
            rows_digest(verifier.read.iceberg(TABLE).toArrow(), expected, "Rows after replay and stale retry")
        report.update(
            current_rows=expected.num_rows,
            pinned_rows=rows,
            final=asdict_pin(after),
            current_files=len(catalog.files(NAME)),
            checks={
                "pinned_reader": True,
                "exact_rows": True,
                "history": True,
                "receipt": True,
                "replay": True,
                "stale_retry_conflict": True,
                "loser_receipt_absent": True,
                "physical_files": True,
                "overlapping_submissions": True,
                "changed_intent_conflict": True,
            },
        )
        checkpoint(root, report, "complete")


def asdict_pin(pin: TableInspection) -> dict[str, object]:
    return {
        **pin,
        "history": [asdict(entry) for entry in pin["history"]],
        "refs": {name: asdict(ref) for name, ref in pin["refs"].items()},
    }


def worker(root: Path, mode: Mode, rows: int, timeout: float, append_delay_ms: int = 0) -> int:
    report: dict[str, object] = {"status": "running", "mode": mode, "rows": rows, "append_delay_ms": append_delay_ms}
    started = monotonic()
    try:
        checkpoint(root, report, "fixture")
        trial(root, mode, rows, timeout, report, append_delay_ms)
        report["status"] = "passed"
    except BaseException as error:
        report.update(
            status="failed",
            error={"type": type(error).__name__, "message": str(error)},
            traceback=traceback.format_exc(),
        )
    report["elapsed_seconds"] = monotonic() - started
    print(json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "passed" else 1


def run_child(root: Path, mode: Mode, rows: int, timeout: float, append_delay_ms: int = 0) -> dict[str, object]:
    command = [
        sys.executable,
        "-I",
        str(Path(__file__).resolve()),
        "_worker",
        str(root),
        mode,
        str(rows),
        str(timeout),
        str(append_delay_ms),
    ]
    process = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        stdout, stderr = process.communicate()
        try:
            progress = json.loads(root.with_suffix(".progress.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            progress = None
        return {
            "status": "failed",
            "mode": mode,
            "error": {"type": "TimeoutExpired", "message": f"Trial exceeded {timeout}s"},
            "stdout_tail": stdout[-4000:],
            "stderr_tail": stderr[-4000:],
            "last_checkpoint": progress,
        }
    except BaseException:
        os.killpg(process.pid, signal.SIGKILL)
        process.communicate()
        raise
    try:
        report = cast(dict[str, object], json.loads(stdout))
        require(isinstance(report, dict), "Worker did not return a JSON object")
    except (ValueError, RuntimeError) as error:
        report = {
            "status": "failed",
            "mode": mode,
            "error": {"type": type(error).__name__, "message": str(error)},
            "stdout_tail": stdout[-4000:],
        }
    report["exit_code"] = process.returncode
    report["stderr_tail"] = stderr[-4000:]
    if process.returncode != 0 or report.get("status") != "passed":
        report["status"] = "failed"
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=1, help="Fresh trials per maintenance kind (1..1000)")
    parser.add_argument("--rows", type=int, default=32, help="Even synthetic base row count (4..100000)")
    parser.add_argument("--timeout", type=float, default=60, help="Hard deadline per trial in seconds (5..600)")
    parser.add_argument(
        "--append-delay-ms",
        type=int,
        default=0,
        help="Real append submission delay after barrier (0..100 ms); overlap is still required",
    )
    parser.add_argument("--output", type=Path, required=True, help="New evidence JSON; never overwritten")
    args = parser.parse_args(argv)
    if not 1 <= args.rounds <= 1000 or not 4 <= args.rows <= 100_000 or args.rows % 2 or not 5 <= args.timeout <= 600:
        parser.error("Require rounds 1..1000, an even row count 4..100000, and timeout 5..600")
    if not 0 <= args.append_delay_ms <= 100:
        parser.error("append-delay-ms must be between 0 and 100")
    try:
        output = args.output.open("x", encoding="utf-8")
    except OSError as error:
        parser.error(f"Cannot reserve new output: {error}")
    reports: list[dict[str, object]] = []
    report: dict[str, object] = {
        "version": 1,
        "status": "running",
        "repark_version": version("repark-dotnet"),
        "rounds": args.rounds,
        "rows": args.rows,
        "timeout_seconds": args.timeout,
        "append_delay_ms": args.append_delay_ms,
        "trials": reports,
        "catalog": "fresh synthetic Catalog.local only",
        "schema_change": "move label first",
    }
    started = monotonic()
    previous_handler = signal.getsignal(signal.SIGTERM)

    def terminate(*args: object) -> None:
        raise InterruptedError("Maintenance qualification interrupted by SIGTERM")

    signal.signal(signal.SIGTERM, terminate)
    with output:
        try:
            with TemporaryDirectory(prefix="repark-maintenance-contention-") as temp:
                for number in range(args.rounds):
                    for mode in ("compact", "schema"):
                        result = run_child(
                            Path(temp) / f"{number}-{mode}",
                            mode,
                            args.rows,
                            args.timeout,
                            args.append_delay_ms,
                        )
                        result["round"] = number + 1
                        reports.append(result)
                        print(
                            f"Round {number + 1} {mode}: {result['status']} winner={result.get('winner')}",
                            file=sys.stderr,
                        )
                        # Persist evidence after every trial, including before a later failure.
                        output.seek(0)
                        json.dump(report, output, indent=2, sort_keys=True)
                        output.truncate()
                        output.flush()
                        require(
                            result["status"] == "passed", f"Round {number + 1} {mode} failed; inspect trial evidence"
                        )
            report["status"] = "passed"
        except (Exception, KeyboardInterrupt) as error:
            report.update(status="failed", error={"type": type(error).__name__, "message": str(error)})
        report["elapsed_seconds"] = monotonic() - started
        report["metrics"] = {
            "completed_trials": len(reports),
            "passed_trials": sum(r["status"] == "passed" for r in reports),
            "append_wins": sum(r.get("winner") == "append" for r in reports),
            "maintenance_wins": sum(r.get("winner") == "maintenance" for r in reports),
            "conflicts_expected": len(reports),
            "conflicts_observed": sum(
                o["status"] == "conflict" for r in reports for o in cast(list[dict[str, object]], r.get("outcomes", []))
            ),
            "replays_verified": sum(r["status"] == "passed" for r in reports),
            "unknown_outcomes": sum(
                o["status"] == "unknown" for r in reports for o in cast(list[dict[str, object]], r.get("outcomes", []))
            ),
            "winners_by_mode": {
                mode: {
                    role: sum(r.get("mode") == mode and r.get("winner") == role for r in reports)
                    for role in ("append", "maintenance")
                }
                for mode in ("compact", "schema")
            },
        }
        output.seek(0)
        json.dump(report, output, indent=2, sort_keys=True)
        output.truncate()
        output.write("\n")
    signal.signal(signal.SIGTERM, previous_handler)
    print(json.dumps({"status": report["status"], "output": str(args.output.absolute()), "metrics": report["metrics"]}))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    if len(sys.argv) in (6, 7) and sys.argv[1] == "_worker":
        raise SystemExit(
            worker(
                Path(sys.argv[2]),
                cast(Mode, sys.argv[3]),
                int(sys.argv[4]),
                float(sys.argv[5]),
                int(sys.argv[6]) if len(sys.argv) == 7 else 0,
            )
        )
    raise SystemExit(main())
