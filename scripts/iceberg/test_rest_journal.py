"""Exercise native journal failures using only a disposable REST endpoint and versioned bucket."""

from __future__ import annotations

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from recovery_observers import StagingObserver, moto_s3
from repark_dotnet import Session
from repark_dotnet.iceberg import CommitUnknown, WriteReceipt
from rest_fixture import IDENTIFIER, NAME, SCHEMA, host_grant, versioned_bucket
from rest_roundtrip import initial_table, private_tmp, server


def test_journal_faults_preserve_publication_and_bound_remote_requests(tmp_path: Path) -> None:
    table = initial_table()
    identity = str(table["table-uuid"])
    with (
        moto_s3() as (endpoint, uploads),
        StagingObserver(tmp_path / "stage") as staging,
        server(versioned_bucket(endpoint), table) as (uri, state, _),
        host_grant(tmp_path, endpoint, uri, identity, private_tmp(tmp_path)) as connect,
    ):

        def write(operation: UUID, base: int | None) -> WriteReceipt:
            with Session(timeout_seconds=30, reuse_worker=False) as writer:
                writer.register_catalog("remote", connect())
                return writer.createDataFrame([(1, "apple")], SCHEMA).write.iceberg(
                    IDENTIFIER,
                    mode="append",
                    expected_table_uuid=identity,
                    expected_snapshot_id=base,
                    commit_id=operation,
                )

        seed_id, operation = uuid4(), uuid4()
        seed = write(seed_id, None)
        assert seed.status == "committed" and seed.snapshot_id is not None
        assert (uploads.total, state.posts) == (3, 1)

        def inject(event: str) -> None:
            with closing(sqlite3.connect(tmp_path / "iceberg-publications.db")) as db:
                db.execute(f"CREATE TRIGGER fault AFTER {event} BEGIN DELETE FROM publication; END")
                try:
                    with pytest.raises(CommitUnknown):
                        write(operation, seed.snapshot_id)
                finally:
                    db.execute("DROP TRIGGER fault")
            original = connect().reconcile(NAME, seed_id)
            assert isinstance(original, WriteReceipt) and original.snapshot_id == seed.snapshot_id

        inject("INSERT ON upload_plan")
        assert (uploads.total, state.posts) == (3, 1)
        before = connect().inspect_uploads(NAME, operation, expected_table_uuid=identity)
        assert before.publication == "absent" and not before.attempts

        inject("INSERT ON publication")
        assert (uploads.total, state.posts) == (6, 1)
        unclaimed = connect().inspect_uploads(NAME, operation, expected_table_uuid=identity)
        assert unclaimed.publication == "absent"
        (abandoned,) = unclaimed.attempts
        assert abandoned.state == "abandoned"

        inject("DELETE ON upload_plan")
        assert (uploads.total, state.posts) == (9, 2)
        published = connect().inspect_uploads(NAME, operation, expected_table_uuid=identity)
        assert published.publication == "verified" and published.verified_snapshot_id is not None
        retained, claimed = published.attempts
        assert retained == abandoned and claimed.state == "claimed"
        for attempt in published.attempts:
            assert len(attempt.objects) == 3
            for item in attempt.objects:
                (version,) = item.versions
                assert version.state == "matched"

        # Simulate a different, internally consistent inventory for this exact claim.
        # The original publication evidence must identify the substitution on reopen.
        with closing(sqlite3.connect(tmp_path / "iceberg-publications.db")) as db:
            (original,) = db.execute("SELECT plan FROM upload_plan WHERE attempt=?", (claimed.attempt_id,)).fetchone()
            digest = next(item.expected_sha256 for item in claimed.objects if item.location.endswith(".parquet"))
            changed = original.split(":", 1)[1].replace(digest, "a" * 64)
            replacement = hashlib.sha256(changed.encode()).hexdigest() + ":" + changed
            assert replacement != original
            update = "UPDATE upload_plan SET plan=? WHERE attempt=?"
            with db:
                db.execute(update, (replacement, claimed.attempt_id))
            try:
                with pytest.raises(CommitUnknown):
                    connect().inspect_uploads(NAME, operation, expected_table_uuid=identity)
            finally:
                with db:
                    db.execute(update, (original, claimed.attempt_id))
        assert connect().inspect_uploads(NAME, operation, expected_table_uuid=identity) == published

        replay = connect().reconcile(NAME, operation)
        assert isinstance(replay, WriteReceipt) and replay.status == "replayed"
        assert replay.snapshot_id == published.verified_snapshot_id
        attempts = staging.attempts
        assert write(operation, seed.snapshot_id) == replay
        assert (staging.attempts, uploads.total, state.posts) == (attempts, 9, 2)


@pytest.mark.parametrize(
    "case", ["missing", "no_publication", "publication_only", "read_only_endpoint", "text_flag", "fractional_flag"]
)
def test_reconcile_reads_existing_evidence_without_initializing_a_writer(tmp_path: Path, case: str) -> None:
    table = initial_table()
    identity = str(table["table-uuid"])
    with (
        moto_s3() as (endpoint, uploads),
        StagingObserver(tmp_path / "stage"),
        server(versioned_bucket(endpoint), table) as (uri, state, _),
        host_grant(tmp_path, endpoint, uri, identity, private_tmp(tmp_path)) as connect,
    ):
        operation = uuid4()
        with Session(timeout_seconds=30, reuse_worker=False) as writer:
            writer.register_catalog("remote", connect())
            seed = writer.createDataFrame([(1, "retained")], SCHEMA).write.iceberg(
                IDENTIFIER,
                mode="append",
                expected_table_uuid=identity,
                expected_snapshot_id=None,
                commit_id=operation,
            )
        path = tmp_path / "iceberg-publications.db"
        assert seed.snapshot_id is not None and path.is_file()
        if case == "missing":
            path.rename(tmp_path / "saved.db")
        elif case == "read_only_endpoint":
            state.advertise_commit = False
        else:
            faults = {
                "no_publication": "ALTER TABLE publication RENAME TO saved_claims",
                "publication_only": "ALTER TABLE upload_plan RENAME TO saved_plans",
                "text_flag": "UPDATE publication SET rejected='invalid'",
                "fractional_flag": "UPDATE publication SET rejected=0.5",
            }
            with closing(sqlite3.connect(path)) as db, db:
                db.execute(faults[case])
        before = path.read_bytes() if path.exists() else None
        loads = state.loads
        if case in {"missing", "no_publication", "text_flag", "fractional_flag"}:
            with pytest.raises(CommitUnknown) as error:
                connect().reconcile(NAME, operation)
            # Missing evidence cannot be interpreted as an absent operation.
            assert type(error.value) is CommitUnknown
            assert state.loads == loads
        else:
            receipt = connect().reconcile(NAME, operation)
            assert isinstance(receipt, WriteReceipt) and receipt.status == "replayed"
            assert receipt.snapshot_id == seed.snapshot_id
            assert state.loads == loads + 1
        loads = state.loads
        if case == "read_only_endpoint":
            inventory = connect().inspect_uploads(NAME, operation, expected_table_uuid=identity)
            assert inventory.publication == "verified" and inventory.verified_snapshot_id == seed.snapshot_id
            assert not inventory.attempts and state.loads == loads + 1
        else:
            with pytest.raises(CommitUnknown):
                connect().inspect_uploads(NAME, operation, expected_table_uuid=identity)
            assert state.loads == loads
        assert (path.read_bytes() if path.exists() else None) == before
        assert (uploads.total, state.posts) == (3, 1)
