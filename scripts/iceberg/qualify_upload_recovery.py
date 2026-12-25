"""Kill disposable native REST writers at object and commit boundaries. Linux loopback only."""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
from dataclasses import asdict
from functools import partial
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import pytest
from qualify_java_sql_merge import _SQL, Evidence, _control, _versions, run_sql_merge
from qualify_merge_promotion import _children, _subreaper, _wait
from qualify_merge_reservation import _cleanup_stage, _runtime
from repark_dotnet import Session
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, WriteReceipt
from repark_dotnet.spark.sql import SparkSession
from rest_fixture import IDENTIFIER, NAME, SCHEMA, host_grant

if TYPE_CHECKING:
    from repark_dotnet.iceberg import RestUploadInventory


def _writer(operation: UUID, value: str, change_sql: bool, previous: bool) -> None:
    if previous:
        assert _runtime(require_wheel=True)["version"] == "0.85.0"
    root = Path(os.environ["REPARK_ICEBERG_REST_JOURNAL"])
    grant = json.loads(os.environ["REPARK_ICEBERG_REST_WRITE_TABLE"])
    assert (root / "crash-drill").read_text() == str(os.getppid())
    assert os.getsid(0) == os.getpid()
    with (
        host_grant(
            root, os.environ["REPARK_ICEBERG_S3_ORIGIN"], grant["uri"], grant["tableUuid"], Path(os.environ["TMPDIR"])
        ) as connect,
        SparkSession.builder.create() as spark,
    ):
        spark.register_catalog("remote", connect())
        spark.createDataFrame([(1, value)], SCHEMA).createOrReplaceTempView("changes")
        sql = _SQL.replace("item = s.item", "item = t.item") if change_sql else _SQL
        try:
            spark.sql(sql, commit_id=operation, expected_table_uuid=grant["tableUuid"])
        except CommitUnknown:
            print("unknown")
        except IcebergConflict:
            print("conflict")
        else:
            print("success")


def _command(
    operation: UUID, value: str = "updated", *, change_sql: bool = False, peer: Path | None = None
) -> list[str]:
    args = [sys.executable, str(Path(__file__).resolve()), "--writer", str(operation), "--value", value]
    if peer:
        args[0] = str(peer)
        args.append("--previous")
    return args + (["--change-sql"] if change_sql else [])


def _interrupt(root: Path, evidence: Evidence, operation: UUID, phase: str, position: int, peer: Path | None) -> None:
    reached, release, drained = Event(), Event(), Event()
    start = evidence.uploads.total
    paused = root / "paused"
    gate = root / phase
    at_catalog = phase.endswith("-commit")

    def barrier(step: str, number: int) -> bool:
        if step != phase or number != start + position:
            return False
        reached.set()
        if not release.wait(45):
            raise RuntimeError("Writer interruption timed out")
        drained.set()
        return True

    if at_catalog:
        gate.touch(exist_ok=False)
    else:
        evidence.uploads.barrier = barrier
    with _subreaper(), subprocess.Popen(_command(operation, peer=peer), start_new_session=True) as writer:
        try:
            _wait(lambda: reached.is_set() or paused.exists() or writer.poll() is not None, 35, phase)
            assert writer.poll() is None and _children(writer.pid), "Writer failed before blocking its native host"
            if at_catalog:
                assert paused.read_text() == phase
            else:
                assert reached.is_set()
            # Kill only this fixture's session, binding each signal to a captured pidfd.
            _cleanup_stage(writer)
            assert writer.returncode == -signal.SIGKILL
        finally:
            if writer.poll() is None:
                _cleanup_stage(writer)
            release.set()
            evidence.uploads.barrier = None
            if at_catalog:
                gate.unlink(missing_ok=True)
                _wait(lambda: not paused.exists(), 10, "catalog gate release")
            elif reached.is_set():
                assert drained.wait(10)


def _observe(
    catalog: NativeCatalog, evidence: Evidence, identity: str, operation: UUID, state: str, count: int
) -> RestUploadInventory:
    versions = {key: value for key, value, _, _ in _versions(evidence.s3)}
    with evidence.no_publication():
        inventory = catalog.inspect_uploads(NAME, operation, expected_table_uuid=identity)
        assert inventory.publication == state
        (attempt,) = inventory.attempts
        assert attempt.state == ("unclaimed" if state == "absent" else "claimed")
        assert sum(len(item.versions) for item in attempt.objects) == count
        for item in attempt.objects:
            key = item.location.removeprefix("s3://repark-lab/")
            if key in versions:
                (observed,) = item.versions
                assert observed.version_id == versions[key] and observed.state == "matched"
            else:
                assert item.versions == ()
        if state != "verified":
            with pytest.raises(CommitUnknown):
                catalog.reconcile(NAME, operation)
    return inventory


def _exercise(root: Path, endpoint: str, evidence: Evidence, identity: str, *, peer: Path | None) -> dict[str, object]:
    (root / "crash-drill").write_text(str(os.getpid()))
    records: list[dict[str, object]] = []
    with host_grant(root, endpoint, evidence.uri, identity, evidence.staging.root) as connect:
        catalog = connect()
        seed_id = uuid4()
        with Session() as session:
            session.register_catalog("remote", catalog)
            seed = session.createDataFrame([(1, "seed")], SCHEMA).write.iceberg(
                IDENTIFIER, mode="append", expected_table_uuid=identity, expected_snapshot_id=None, commit_id=seed_id
            )
        evidence.retain(seed, seed_id, [(1, "seed")])

        def interrupt(phase: str, index: int, expected: str, count: int) -> RestUploadInventory:
            operation = uuid4()
            before = evidence.staging.attempts
            _interrupt(root, evidence, operation, phase, index, peer if phase == "after-commit" else None)
            assert evidence.staging.attempts == before + 1
            inventory = _observe(connect(), evidence, identity, operation, expected, count)
            records.append({"phase": phase, "position": index, "inventory": asdict(inventory)})
            return inventory

        # Derive the exact number of uploads from the first durable plan.
        first = interrupt("before", 1, "absent", 0)
        total = len(first.attempts[0].objects)
        assert 3 <= total <= 8
        for index in range(1, total + 1):
            if index > 1:
                interrupt("before", index, "absent", index - 1)
            uploaded = interrupt("after", index, "absent", index)
            if index == 1:
                stranded_operation = uploaded.operation_id
                (stranded,) = (o for o in uploaded.attempts[0].objects if o.versions)
        assert _control(evidence.uri, "state")["posts"] == 1
        assert catalog.inspect(NAME)["snapshot_id"] == seed.snapshot_id
        pending = interrupt("before-commit", 0, "unresolved", total)
        assert catalog.inspect(NAME)["snapshot_id"] == seed.snapshot_id
        with evidence.no_publication():
            assert (
                subprocess.check_output(
                    _command(UUID(pending.operation_id)), start_new_session=True, text=True, timeout=45
                ).strip()
                == "unknown"
            )
        committed = interrupt("after-commit", 0, "verified", total)
        original = UUID(committed.operation_id)
        receipt = connect().reconcile(NAME, original)
        assert isinstance(receipt, WriteReceipt) and receipt.snapshot_id == committed.verified_snapshot_id
        evidence.retain(receipt, original, [(1, "updated")])
        later = uuid4()
        assert (
            subprocess.check_output(_command(later, "later"), start_new_session=True, text=True, timeout=45).strip()
            == "success"
        )
        successor = connect().reconcile(NAME, later)
        assert isinstance(successor, WriteReceipt)
        evidence.retain(successor, later, [(1, "later")])
        (root / "expectations.tsv").write_text("\n".join(evidence.expectations) + "\n")
        with evidence.no_publication():
            for command, outcome in [
                (_command(original), "success"),
                (_command(original, "changed"), "conflict"),
                (_command(original, change_sql=True), "conflict"),
            ]:
                assert (
                    subprocess.check_output(command, start_new_session=True, text=True, timeout=45).strip() == outcome
                )
            assert connect().reconcile(NAME, original) == receipt
            if peer is not None:
                # The legacy wheel must also replay the successor written by the new wheel.
                assert (
                    subprocess.check_output(
                        _command(later, "later", peer=peer), start_new_session=True, text=True, timeout=45
                    ).strip()
                    == "success"
                )
        (root / "expire-id").write_text(str(receipt.snapshot_id))
        _control(evidence.uri, "expire", post=True)
        expired = _observe(connect(), evidence, identity, original, "unresolved", total)
        assert expired.attempts == committed.attempts
        with evidence.no_publication():
            assert (
                subprocess.check_output(_command(original), start_new_session=True, text=True, timeout=45).strip()
                == "unknown"
            )
            assert connect().reconcile(NAME, later) == successor
        # An independent fixture writer adds two newer versions to an unclaimed
        # object. The original must remain individually identifiable behind both.
        assert stranded.location.startswith("s3://repark-lab/warehouse/lab/orders/data/")
        assert 0 < stranded.expected_bytes <= 1 << 20
        for length in (stranded.expected_bytes, 1):
            evidence.s3.put_object(
                Bucket="repark-lab", Key=stranded.location.removeprefix("s3://repark-lab/"), Body=bytes(length)
            )
        with evidence.no_publication():
            changed = connect().inspect_uploads(NAME, stranded_operation, expected_table_uuid=identity)
            (entry,) = (o for o in changed.attempts[0].objects if o.location == stranded.location)
            assert sorted(v.state for v in entry.versions) == ["digest-mismatch", "matched", "size-mismatch"]
            (matched,) = (v for v in entry.versions if v.state == "matched")
            assert not matched.is_latest and matched.version_id == stranded.versions[0].version_id
        assert _control(evidence.uri, "state")["posts"] == 4
    return {
        "repark_version": version("repark-dotnet"),
        "writer_interruptions": len(records),
        "bidirectional_sql_replay_085": peer is not None,
        "put_positions": total,
        "posts": 4,
        "recovery_posts": 0,
        "recovery_puts": 0,
        "recovery_stages": 0,
        "proof_expired": asdict(expired),
        "objects_deleted": 0,
        "multiple_versions": asdict(changed),
        "records": records,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jars", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--previous-python", type=Path, help="Installed 0.85 wheel for a bidirectional SQL replay")
    parser.add_argument("--previous", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--writer", type=UUID, help=argparse.SUPPRESS)
    parser.add_argument("--value", default="updated", help=argparse.SUPPRESS)
    parser.add_argument("--change-sql", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("Qualification requires assertions")
    if args.writer:
        _writer(args.writer, args.value, args.change_sql, args.previous)
    else:
        if args.jars is None or args.report is None or args.report.exists():
            parser.error("Supply --jars and an unused --report path")
        with TemporaryDirectory() as folder:
            if args.previous_python:
                _runtime(require_wheel=True)
            result = run_sql_merge(Path(folder), args.jars, partial(_exercise, peer=args.previous_python))
            args.report.write_text(json.dumps(result, indent=2) + "\n")
            print(
                json.dumps(
                    {k: v for k, v in result.items() if k not in {"records", "proof_expired", "multiple_versions"}}
                )
            )
