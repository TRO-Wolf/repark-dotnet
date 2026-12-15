"""Exercise the installed native retention inventory and its disposable warehouse drill."""

from __future__ import annotations

import json
import signal
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from _native_delete_fixture import NativeDeleteFixture, NativeFile
from qengine import QueryError, Session, _transport
from qengine.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, ReaderRegistration, local_storage
from qualify_warehouse_retention import main, run


def test_retention_is_read_only_and_counts_declared_lengths_without_parquet_reads(tmp_path: Path) -> None:
    fixture = NativeDeleteFixture(tmp_path, "test", "events", pa.schema([("id", pa.int64())]))
    data = NativeFile((fixture.directory / "a.parquet").as_uri(), 8, 512)
    position = NativeFile((fixture.directory / "b.parquet").as_uri(), 2, 128, content=1)
    equality = NativeFile((fixture.directory / "c.parquet").as_uri(), 1, 256, content=2, equality_ids=[1])
    fixture.publish([data], [position, equality])
    catalog = NativeCatalog.local(tmp_path)
    result = catalog.retention_inventory("test.events")
    assert result == catalog.retention_inventory(("test", "events"))
    assert result["table_uuid"] == fixture.uuid
    assert result["snapshot_id"] == fixture.counter and result["snapshot_count"] == 1
    assert len(result["metadata_sha256"]) == 64 and result["file_visits"] == 3
    assert result["current"] == {"data_files": 1, "data_bytes": 512, "delete_files": 2, "delete_bytes": 384}
    assert not any(result["other_heads"].values()) and not any(result["history_only"].values())
    assert str(tmp_path) not in json.dumps(result)
    metadata = catalog.metadata_inventory(
        "test.events", pinned_snapshot_ids=[fixture.counter], expected_metadata_sha256=result["metadata_sha256"]
    )
    assert metadata["metadata_sha256"] == result["metadata_sha256"]
    assert not any(metadata["pinned"].values()) and not any(metadata["previous_only"].values())
    assert metadata["manifest_visits"] == 2
    current = metadata["current"]
    assert current["manifest_lists"] == current["data_manifests"] == current["delete_manifests"] == 1
    assert current["manifest_list_bytes"] + current["data_manifest_bytes"] + current["delete_manifest_bytes"] == sum(
        p.stat().st_size for p in fixture.metadata.glob("*.avro")
    )
    assert str(tmp_path) not in json.dumps(metadata)
    with pytest.raises(QueryError, match="metadata changed"):
        catalog.metadata_inventory("test.events", expected_metadata_sha256="0" * 64)
    with pytest.raises(QueryError, match="Unknown Iceberg snapshot pin"):
        catalog.metadata_inventory("test.events", pinned_snapshot_ids=[fixture.counter + 1])


def test_statistics_inventory_checks_local_lengths_without_reading_contents(tmp_path: Path) -> None:
    fixture = NativeDeleteFixture(tmp_path, "test", "events", pa.schema([("id", pa.int64())]))
    fixture.publish([NativeFile((fixture.directory / "row.parquet").as_uri(), 1, 32)], [])
    snapshot = fixture.counter
    revision = fixture.metadata / f"{snapshot}.metadata.json"
    doc = json.loads(revision.read_text())
    stats = fixture.metadata / "stats.puffin"
    partition = fixture.metadata / "partition.parquet"
    stats.write_bytes(b"opaque")
    partition.write_bytes(b"partition")
    doc["statistics"] = [
        {
            "snapshot-id": snapshot,
            "statistics-path": stats.as_uri(),
            "file-size-in-bytes": 6,
            "file-footer-size-in-bytes": 2,
            "blob-metadata": [],
        }
    ]
    doc["partition-statistics"] = [
        {"snapshot-id": snapshot, "statistics-path": partition.as_uri(), "file-size-in-bytes": 9}
    ]
    revision.write_text(json.dumps(doc))
    inventory = fixture.catalog.metadata_inventory("test.events", pinned_snapshot_ids=[snapshot])
    assert inventory["statistics_visits"] == 2
    assert inventory["current_statistics"] == {"files": 1, "bytes": 6, "partition_files": 1, "partition_bytes": 9}
    assert not any(inventory["previous_only_statistics"].values())
    assert str(tmp_path) not in json.dumps(inventory) and "puffin" not in json.dumps(inventory)
    partition.write_bytes(b"short")
    with pytest.raises(QueryError, match="statistics file size"):
        fixture.catalog.metadata_inventory("test.events")


def test_invalid_pins_are_rejected_before_dispatch(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path)
    with patch.object(NativeCatalog, "_inspect") as inspect:
        for pins in ([0], [-1], [True], [2**63], [1, 1], range(1, 1002)):
            with pytest.raises(ValueError):
                catalog.metadata_inventory("test.events", pinned_snapshot_ids=pins)
        inspect.assert_not_called()


def test_retention_empty_and_remote_refusal(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    catalog.create_table("lab.empty", schema=pa.schema([("id", pa.int64())]))
    empty = catalog.retention_inventory("lab.empty")
    assert empty["snapshot_id"] is None and empty["snapshot_count"] == empty["file_visits"] == 0
    assert not any(empty["current"].values())
    metadata = catalog.metadata_inventory("lab.empty")
    assert metadata["snapshot_id"] is None and metadata["snapshot_count"] == metadata["manifest_visits"] == 0
    assert metadata["current_metadata_bytes"] > 0 and metadata["previous_metadata_bytes"] == 0
    remote = NativeCatalog.rest("http://127.0.0.1:1", storage=local_storage(tmp_path))
    with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(NotImplementedError, match="local"):
        remote.retention_inventory("lab.empty")
    inspect.assert_not_called()
    with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(NotImplementedError, match="local"):
        remote.metadata_inventory("lab.empty")
    inspect.assert_not_called()


@pytest.mark.parametrize("creation", [False, True])
def test_binary_operation_id_cannot_hide_registered_output(tmp_path: Path, creation: bool) -> None:
    writer = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    writer.create_namespace("lab")
    name = "lab.events"
    operation = uuid4()
    with Session() as session, closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        session.register_catalog("local", writer)
        frame = session.createDataFrame({"id": [1, 1]})
        first = frame.write.iceberg("local." + name, mode="create", expected_snapshot_id=None, commit_id=uuid4())
        frame.write.iceberg("local." + name, mode="append", expected_snapshot_id=first.snapshot_id, commit_id=uuid4())
        observer = NativeCatalog.local(tmp_path)
        before = observer.metadata_inventory(name)
        table = "qengine_iceberg_create_staging" if creation else "qengine_iceberg_write_staging"
        values = ("qengine", "lab", "events", first.table_uuid, str(operation), str(uuid4()))
        if creation:
            db.execute(f"INSERT INTO {table} VALUES (?,?,?,?,?,?)", values)
        else:
            db.execute(
                f"INSERT INTO {table} VALUES (?,?,?,?,?,?,?,?)",
                (*values[:4], "data", *values[4:], before["metadata_sha256"]),
            )
        db.commit()

        def attempts() -> int:
            if creation:
                return observer.creation_staging_inventory(name, operation)["registered_attempts"]
            output = observer.write_staging_inventory(name, operation, expected_table_uuid=first.table_uuid)
            return output["registered_attempts"]

        assert attempts() == 1
        db.execute(f"UPDATE {table} SET operation_id=CAST(operation_id AS BLOB)")
        db.commit()
        with pytest.raises(QueryError, match="staging registration"):
            attempts()
        assert db.execute(f"SELECT typeof(operation_id) FROM {table}").fetchall() == [("blob",)]
        db.execute(f"UPDATE {table} SET operation_id=CAST(operation_id AS TEXT)")
        db.commit()
        assert attempts() == 1
        assert observer.metadata_inventory(name)["metadata_sha256"] == before["metadata_sha256"]


def test_failed_append_retirement_remains_visible_after_retry_without_disclosing_paths(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    catalog.create_table("lab.events", schema=pa.schema([("id", pa.int64())]))
    operation = uuid4()
    with Session() as session:
        session.register_catalog("local", catalog)
        frame = session.createDataFrame({"id": [1, 1, 2]})
        first = frame.write.iceberg("local.lab.events", mode="append", expected_snapshot_id=None, commit_id=uuid4())
        before = catalog.metadata_inventory("lab.events")
        with sqlite3.connect(tmp_path / "catalog.db") as db:
            db.execute(
                "CREATE TRIGGER refuse BEFORE DELETE ON qengine_iceberg_write_staging BEGIN SELECT RAISE(IGNORE); END"
            )
        with pytest.raises(IcebergConflict):
            frame.write.iceberg(
                "local.lab.events", mode="append", expected_snapshot_id=first.snapshot_id, commit_id=operation
            )
        with pytest.raises(CommitUnknown):
            catalog.reconcile("lab.events", operation)
        observer = NativeCatalog.local(tmp_path)
        pending = observer.metadata_inventory("lab.events")
        assert pending["metadata_sha256"] == before["metadata_sha256"]
        assert pending["activity"]["data_staging_attempts"] == 1
        assert pending["activity"]["compaction_staging_attempts"] == 0
        with sqlite3.connect(tmp_path / "catalog.db") as db:
            attempt, owner = db.execute("SELECT attempt_id,operation_id FROM qengine_iceberg_write_staging").fetchone()
            assert owner == str(operation)
            db.execute("DROP TRIGGER refuse")
        for value in (attempt, owner, str(tmp_path)):
            assert value not in json.dumps(pending)
        table = UUID(before["table_uuid"])
        output = observer.write_staging_inventory("lab.events", operation, expected_table_uuid=table)
        assert output["metadata_sha256"] == before["metadata_sha256"]
        assert output["registered_attempts"] == output["missing_paths"] == 1
        assert output["observed_files"] == output["observed_bytes"] == 0
        assert attempt not in json.dumps(output) and str(tmp_path) not in json.dumps(output)
        with pytest.raises(QueryError, match="table identity changed") as mismatch:
            observer.write_staging_inventory("lab.events", operation, expected_table_uuid=uuid4())
        assert mismatch.value.code == "iceberg_conflict"
        for status in ("committed", "replayed"):
            result = frame.write.iceberg(
                "local.lab.events", mode="append", expected_snapshot_id=first.snapshot_id, commit_id=operation
            )
            assert result.status == status
        final = observer.metadata_inventory("lab.events")
        assert final["activity"]["data_staging_attempts"] == 1
        stale = observer.write_staging_inventory(("lab", "events"), str(operation), expected_table_uuid=str(table))
        assert stale["metadata_sha256"] == final["metadata_sha256"]
        assert stale["registered_attempts"] == stale["other_revision_attempts"] == 1
        assert stale["missing_paths"] == stale["observed_files"] == 0
        assert final["snapshot_id"] == result.snapshot_id
        rows = session.read.iceberg("local.lab.events", reader="native").toArrow()
        assert sorted(rows["id"].to_pylist()) == [1, 1, 1, 1, 2, 2]


@pytest.mark.parametrize("kind", ["schema", "partition", "merge"])
def test_interrupted_evolution_and_keyed_merge_keep_separate_attempts(tmp_path: Path, kind: str) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    name = "lab.events"
    catalog.create_table(name, schema=pa.schema([("id", pa.int64())]))
    operation = uuid4()
    with Session() as session:
        session.register_catalog("local", catalog)
        first = session.createDataFrame({"id": [1, 2]}).write.iceberg(
            "local.lab.events", mode="append", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert first.snapshot_id is not None
        snapshot = first.snapshot_id
        before = catalog.metadata_inventory(name)
        base = catalog.inspect(name)
        with sqlite3.connect(tmp_path / "catalog.db") as db:
            db.execute(
                "CREATE TRIGGER refuse BEFORE DELETE ON qengine_iceberg_write_staging BEGIN SELECT RAISE(IGNORE); END"
            )

        def submit() -> str:
            if kind == "schema":
                return catalog.evolve_schema(
                    name,
                    [{"op": "rename", "column": "id", "to": "event_id"}],
                    expected_table_uuid=first.table_uuid,
                    expected_snapshot_id=snapshot,
                    expected_schema_id=base["schema_id"],
                    commit_id=operation,
                ).status
            if kind == "partition":
                return catalog.evolve_partition(
                    name,
                    [{"op": "add", "name": "id_bucket", "source_column": "id", "transform": "bucket[4]"}],
                    expected_table_uuid=first.table_uuid,
                    expected_snapshot_id=snapshot,
                    expected_schema_id=base["schema_id"],
                    expected_spec_id=base["spec_id"],
                    commit_id=operation,
                ).status
            receipt = session.createDataFrame({"id": [3]}).write.merge_iceberg(
                "local.lab.events",
                keys=["id"],
                expected_table_uuid=first.table_uuid,
                expected_snapshot_id=snapshot,
                commit_id=operation,
            )
            assert receipt.inserted == 1
            return receipt.write.status

        with pytest.raises(IcebergConflict):
            submit()
        observer = NativeCatalog.local(tmp_path)
        pending = observer.metadata_inventory(name)
        assert pending["metadata_sha256"] == before["metadata_sha256"]
        counts = dict(before["activity"])
        counts["keyed_merge_staging_attempts" if kind == "merge" else f"{kind}_staging_attempts"] = 1
        assert pending["activity"] == counts
        with pytest.raises(CommitUnknown):
            catalog.reconcile(name, operation)
        with sqlite3.connect(tmp_path / "catalog.db") as db:
            db.execute("DROP TRIGGER refuse")
        assert submit() == "committed"
        assert submit() == "replayed"
        final = observer.metadata_inventory(name)
        assert final["activity"] == counts
        assert final["metadata_sha256"] != before["metadata_sha256"]
        assert (final["snapshot_id"] != snapshot) == (kind == "merge")
        rows = session.read.iceberg("local.lab.events", reader="native").toArrow()
        assert rows.schema.names == (["event_id"] if kind == "schema" else ["id"])
        assert sorted(rows.column(0).to_pylist()) == ([1, 2, 3] if kind == "merge" else [1, 2])
        old = session.read.iceberg("local.lab.events", snapshot_id=snapshot, reader="native").toArrow()
        assert sorted(old["id"].to_pylist()) == [1, 2]


def test_reader_registrations_survive_lost_replies_and_keep_history_pinned(tmp_path: Path) -> None:
    writer = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    writer.create_namespace("lab")
    writer.create_table("lab.events", schema=pa.schema([("id", pa.int64())]))
    observer = NativeCatalog.local(tmp_path)
    send = _transport.text_result

    def drop_reply(request: dict[str, Any], **kwargs: Any) -> str:
        send(request, **kwargs)
        raise TimeoutError("lost reader reply")

    with Session() as session:
        session.register_catalog("local", writer)
        first = session.createDataFrame({"id": [1, 1]}).write.iceberg(
            "local.lab.events", mode="append", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert first.snapshot_id is not None
        before = observer.metadata_inventory("lab.events")
        reader = ReaderRegistration(uuid4(), first.snapshot_id, before["metadata_sha256"])
        with patch.object(_transport, "text_result", drop_reply), pytest.raises(TimeoutError):
            writer.register_reader("lab.events", reader)
        pinned = session.read.iceberg("local.lab.events", snapshot_id=reader.snapshot_id, reader="native")
        session.createDataFrame({"id": [2]}).write.iceberg(
            "local.lab.events", mode="append", expected_snapshot_id=first.snapshot_id, commit_id=uuid4()
        )
        recovered = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
        recovered.register_reader("lab.events", reader)
        assert pinned.toArrow()["id"].to_pylist() == [1, 1]
        result = observer.metadata_inventory("lab.events")
        assert result["pinned"]["manifest_lists"] == 1 and result["history_only"]["manifest_lists"] == 0
        assert result["activity"] == {
            "registered_readers": 1,
            "registered_snapshots": 1,
            "registered_revisions": 1,
            "schema_staging_attempts": 0,
            "partition_staging_attempts": 0,
            "keyed_merge_staging_attempts": 0,
            "epoch_staging_attempts": 0,
            "data_staging_attempts": 0,
            "compaction_staging_attempts": 0,
            "merge_staging_attempts": 0,
            "unresolved_merge_reservations": 0,
        }
        assert str(reader.reader_id) not in json.dumps(result) and str(tmp_path) not in json.dumps(result)
        with pytest.raises(QueryError, match="metadata changed"):
            writer.register_reader("lab.events", ReaderRegistration(uuid4(), first.snapshot_id, reader.metadata_sha256))
        with patch.object(_transport, "text_result", drop_reply), pytest.raises(TimeoutError):
            recovered.release_reader("lab.events", reader)
        writer.release_reader("lab.events", reader)
        after = observer.metadata_inventory("lab.events")
        assert not any(after["activity"].values()) and after["history_only"]["manifest_lists"] == 1
        assert after["metadata_sha256"] == result["metadata_sha256"]
        with pytest.raises(QueryError, match="already released"):
            writer.register_reader("lab.events", reader)


def test_reader_owner_must_remain_visible_to_inventory_and_replay(tmp_path: Path) -> None:
    writer = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    writer.create_namespace("lab")
    name = "lab.events"
    target = "local." + name
    with Session() as session, closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        session.register_catalog("local", writer)
        first = session.createDataFrame({"id": [1, 1]}).write.iceberg(
            target, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert first.snapshot_id is not None
        reader = ReaderRegistration(uuid4(), first.snapshot_id, writer.metadata_inventory(name)["metadata_sha256"])
        writer.register_reader(name, reader)
        session.createDataFrame({"id": [2]}).write.iceberg(
            target, mode="overwrite", expected_snapshot_id=first.snapshot_id, commit_id=uuid4()
        )
        observer = NativeCatalog.local(tmp_path)
        before = observer.metadata_inventory(name)
        assert before["pinned"]["manifest_lists"] == 1
        db.execute("UPDATE qengine_iceberg_readers SET table_uuid=CAST(table_uuid AS BLOB)")
        db.commit()
        reopened = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
        with pytest.raises(QueryError, match="reader registration"):
            reopened.register_reader(name, reader)
        with pytest.raises(QueryError, match="reader registration"):
            observer.metadata_inventory(name)
        with pytest.raises(QueryError, match="reader registration"):
            reopened.release_reader(name, reader)
        assert db.execute("SELECT released,typeof(table_uuid) FROM qengine_iceberg_readers").fetchall() == [(0, "blob")]
        db.execute("UPDATE qengine_iceberg_readers SET table_uuid=CAST(table_uuid AS TEXT)")
        db.commit()
        reopened.register_reader(name, reader)
        assert observer.metadata_inventory(name) == before
        old = session.read.iceberg(target, snapshot_id=reader.snapshot_id, reader="native")
        assert old.toArrow()["id"].to_pylist() == [1, 1]
        reopened.release_reader(name, reader)
        assert observer.metadata_inventory(name)["history_only"]["manifest_lists"] == 1


def test_reader_requires_a_durable_pin_and_a_permanent_release(tmp_path: Path) -> None:
    writer = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    writer.create_namespace("lab")
    name = "lab.events"
    with Session() as session:
        session.register_catalog("local", writer)
        first = session.createDataFrame({"id": [1]}).write.iceberg(
            "local.lab.events", mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert first.snapshot_id is not None
        original = writer.metadata_inventory(name)
        digest = original["metadata_sha256"]
        initial = ReaderRegistration(uuid4(), first.snapshot_id, digest)
        writer.register_reader(name, initial)
        writer.release_reader(name, initial)
        reader = ReaderRegistration(uuid4(), first.snapshot_id, digest)
        with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
            db.execute("CREATE TRIGGER skip BEFORE INSERT ON qengine_iceberg_readers BEGIN SELECT RAISE(IGNORE); END")
            with pytest.raises(QueryError, match="reader registration"):
                writer.register_reader(name, reader)
            assert writer.metadata_inventory(name) == original
            db.execute("DROP TRIGGER skip")
            writer.register_reader(name, reader)
            session.createDataFrame({"id": [2]}).write.iceberg(
                "local.lab.events", mode="append", expected_snapshot_id=first.snapshot_id, commit_id=uuid4()
            )
            db.execute(
                "CREATE TRIGGER erase AFTER UPDATE ON qengine_iceberg_readers "
                "BEGIN DELETE FROM qengine_iceberg_readers WHERE reader_id=NEW.reader_id; END"
            )
            with pytest.raises(QueryError, match="reader registration"):
                writer.release_reader(name, reader)
            recovered = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
            recovered.register_reader(name, reader)
            assert recovered.metadata_inventory(name)["pinned"]["manifest_lists"] == 1
            pinned = session.read.iceberg("local.lab.events", snapshot_id=reader.snapshot_id, reader="native")
            assert pinned.toArrow()["id"].to_pylist() == [1]
            db.execute("DROP TRIGGER erase")
        recovered.release_reader(name, reader)
        recovered.release_reader(name, reader)
        with pytest.raises(QueryError, match="already released"):
            recovered.register_reader(name, reader)
        assert recovered.metadata_inventory(name)["history_only"]["manifest_lists"] == 1


@pytest.mark.parametrize("action", ["register", "release", "append"])
def test_unrelated_change_cannot_erase_a_released_reader(tmp_path: Path, action: str) -> None:
    writer = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    writer.create_namespace("lab")
    name, target = "lab.events", "local.lab.events"
    with Session() as session, closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        session.register_catalog("local", writer)
        frame = session.createDataFrame({"id": [1]})
        first = frame.write.iceberg(target, mode="create", expected_snapshot_id=None, commit_id=uuid4())
        head = frame.write.iceberg(target, mode="append", expected_snapshot_id=first.snapshot_id, commit_id=uuid4())
        assert head.snapshot_id is not None
        digest = writer.metadata_inventory(name)["metadata_sha256"]
        retired = ReaderRegistration(uuid4(), head.snapshot_id, digest)
        writer.register_reader(name, retired)
        writer.release_reader(name, retired)
        current = ReaderRegistration(uuid4(), head.snapshot_id, digest)
        if action == "release":
            writer.register_reader(name, current)
        before = writer.metadata_inventory(name)
        operation = uuid4()
        table = "qengine_iceberg_write_staging" if action == "append" else "qengine_iceberg_readers"
        event = "UPDATE" if action == "release" else "INSERT"
        db.execute(
            f"CREATE TRIGGER erase AFTER {event} ON {table} "
            f"BEGIN DELETE FROM qengine_iceberg_readers WHERE reader_id='{retired.reader_id}'; END"
        )
        if action == "append":
            with pytest.raises(IcebergConflict, match="staging registration"):
                frame.write.iceberg(target, mode="append", expected_snapshot_id=head.snapshot_id, commit_id=operation)
            with pytest.raises(CommitUnknown):
                writer.reconcile(name, operation)
        else:
            change = writer.register_reader if action == "register" else writer.release_reader
            with pytest.raises(QueryError, match="reader registration") as conflict:
                change(name, current)
            assert conflict.value.code == "iceberg_conflict"

        db.execute("DROP TRIGGER erase")
        recovered = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
        assert recovered.metadata_inventory(name) == before
        with pytest.raises(QueryError, match="already released"):
            recovered.register_reader(name, retired)
        recovered.register_reader(name, current)
        recovered.release_reader(name, current)
        assert recovered.metadata_inventory(name)["activity"]["registered_readers"] == 0
        if action == "append":
            for expected in ("committed", "replayed"):
                retry = frame.write.iceberg(
                    target, mode="append", expected_snapshot_id=head.snapshot_id, commit_id=operation
                )
                assert retry.status == expected


def test_reader_protocol_rejects_invalid_identities_and_ambiguous_responses(tmp_path: Path) -> None:
    reader = ReaderRegistration(uuid4(), 1, "a" * 64)
    with pytest.raises(ValueError, match="UUID"):
        ReaderRegistration(UUID(int=0), 1, reader.metadata_sha256)
    for snapshot in (True, 0, 2**63):
        with pytest.raises(ValueError, match="snapshot ID"):
            ReaderRegistration(uuid4(), snapshot, reader.metadata_sha256)
    with pytest.raises(ValueError, match="digest"):
        ReaderRegistration(uuid4(), 1, "z" * 64)
    writable = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    with patch.object(_transport, "text_result", return_value="{}") as send:
        with pytest.raises(PermissionError):
            NativeCatalog.local(tmp_path).register_reader("lab.events", reader)
        with pytest.raises(NotImplementedError):
            NativeCatalog.local(tmp_path, logical_prefix="s3://bucket/").release_reader("lab.events", reader)
        with pytest.raises(NotImplementedError):
            NativeCatalog.rest("http://127.0.0.1:1", storage=local_storage(tmp_path)).register_reader(
                "lab.events", reader
            )
        send.assert_not_called()
        with pytest.raises(ValueError, match="acknowledgement"):
            writable.register_reader("lab.events", reader)
        with pytest.raises(ValueError, match="catalog activity"):
            writable.metadata_inventory("lab.events")


def test_full_warehouse_history_survives_later_compactions(tmp_path: Path) -> None:
    output = tmp_path / "evidence.json"
    result = run(output, 2, 4)
    assert json.loads(output.read_text()) == result
    assert result["status"] == "passed" and result["cleanup_complete"]
    assert result["verified_snapshots"] == result["unique_files"] == 6
    assert result["replayed_compactions"] == 2
    first, last = result["cycles"]
    assert first["inventory"]["table_uuid"] == last["inventory"]["table_uuid"]
    assert last["inventory"]["history_only"]["data_files"] == 5
    metadata = result["metadata_inventory"]
    assert metadata["activity"]["data_staging_attempts"] == 0
    assert metadata["activity"]["compaction_staging_attempts"] == 0
    assert metadata["previous_metadata_files"] == metadata["snapshot_count"] == 6
    assert metadata["manifest_visits"] == 19
    assert metadata["current"]["data_manifests"] == 4
    assert metadata["history_only"]["manifest_lists"] == 4
    assert metadata["pinned"]["manifest_lists"] == 1
    assert last["rows"] == 32 and last["metadata_bytes"] > first["metadata_bytes"] > 0


def test_failure_keeps_original_evidence_and_releases_warehouse(tmp_path: Path) -> None:
    output = tmp_path / "evidence.json"
    with patch("qualify_warehouse_retention.exercise", side_effect=RuntimeError("stop")) as exercise:
        with pytest.raises(RuntimeError, match="stop"):
            run(output, 1, 1)
    assert not exercise.call_args.args[0].exists()
    result = json.loads(output.read_text())
    assert result["status"] == "failed" and result["cleanup_complete"]
    with pytest.raises(FileExistsError):
        run(output, 1, 1)
    assert json.loads(output.read_text()) == result


def test_supervisor_termination_unwinds_the_owned_fixture(tmp_path: Path) -> None:
    output = tmp_path / "terminated.json"
    prior = signal.getsignal(signal.SIGTERM)
    with (
        patch("sys.argv", ["retention", "--report", str(output)]),
        patch(
            "qualify_warehouse_retention.exercise", side_effect=lambda *_: signal.raise_signal(signal.SIGTERM)
        ) as task,
        pytest.raises(KeyboardInterrupt),
    ):
        main()
    assert signal.getsignal(signal.SIGTERM) == prior
    assert not task.call_args.args[0].exists()
    result = json.loads(output.read_text())
    assert result["status"] == "failed" and result["cleanup_complete"]


@pytest.mark.parametrize("cycles,rows", [(0, 1), (101, 1), (2, 0), (100, 251)])
def test_workload_limits_precede_setup(tmp_path: Path, cycles: int, rows: int) -> None:
    output = tmp_path / "result.json"
    with pytest.raises(ValueError):
        run(output, cycles, rows)
    assert not output.exists()


def test_write_staging_inventory_checks_scope_and_counts(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path)
    operation, table = uuid4(), uuid4()
    answer: dict[str, Any] = {
        "operation_id": str(operation),
        "table_uuid": str(table),
        "metadata_sha256": "a" * 64,
        "registered_attempts": 2,
        "other_revision_attempts": 1,
        "missing_paths": 0,
        "empty_directories": 0,
        "attempts_with_files": 1,
        "observed_files": 3,
        "observed_bytes": 42,
    }
    with patch.object(NativeCatalog, "_inspect", return_value=answer):
        assert catalog.write_staging_inventory("lab.events", operation, expected_table_uuid=table) == answer
    for key, value in (
        ("table_uuid", str(uuid4())),
        ("operation_id", str(uuid4())),
        ("metadata_sha256", "z" * 64),
        ("registered_attempts", 1),
        ("other_revision_attempts", True),
        ("empty_directories", -1),
        ("observed_bytes", 2**63),
        ("observed_files", 0),
        ("observed_files", 10_001),
        ("path", "unexpected"),
    ):
        with patch.object(NativeCatalog, "_inspect", return_value={**answer, key: value}), pytest.raises(ValueError):
            catalog.write_staging_inventory("lab.events", operation, expected_table_uuid=table)
    for invalid in (
        NativeCatalog.rest("http://127.0.0.1:1", storage=local_storage(tmp_path)),
        NativeCatalog.local(tmp_path, logical_prefix="s3://fixture/"),
    ):
        with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(NotImplementedError):
            invalid.write_staging_inventory("lab.events", operation, expected_table_uuid=table)
        inspect.assert_not_called()


@pytest.mark.parametrize("retired", [False, True])
def test_binary_reader_identity_cannot_create_a_second_registration(tmp_path: Path, retired: bool) -> None:
    writer = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    writer.create_namespace("lab")
    name = "lab.events"
    with Session() as session, closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        session.register_catalog("local", writer)
        result = session.createDataFrame({"id": [1]}).write.iceberg(
            "local.lab.events", mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert result.snapshot_id is not None
        reader = ReaderRegistration(uuid4(), result.snapshot_id, writer.metadata_inventory(name)["metadata_sha256"])
        writer.register_reader(name, reader)
        if retired:
            writer.release_reader(name, reader)
        db.execute("UPDATE qengine_iceberg_readers SET reader_id=CAST(reader_id AS BLOB)")
        db.commit()
        recovered = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
        for change in (recovered.register_reader, recovered.release_reader):
            with pytest.raises(QueryError) as conflict:
                change(name, reader)
            assert conflict.value.code == "iceberg_conflict"
        assert db.execute("SELECT released, typeof(reader_id) FROM qengine_iceberg_readers").fetchall() == [
            (int(retired), "blob")
        ]
        if not retired:
            with pytest.raises(QueryError, match="reader registration"):
                recovered.metadata_inventory(name)
        db.execute("UPDATE qengine_iceberg_readers SET reader_id=CAST(reader_id AS TEXT)")
        db.commit()
        recovered.release_reader(name, reader)
        with pytest.raises(QueryError, match="already released"):
            recovered.register_reader(name, reader)
        assert recovered.metadata_inventory(name)["activity"]["registered_readers"] == 0
