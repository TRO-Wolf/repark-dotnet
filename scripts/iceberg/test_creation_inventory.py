"""Check local creation evidence before and after a table becomes visible."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet.iceberg import (
    CommitUnknown,
    CreationInventory,
    CreationStagingInventory,
    IcebergConflict,
    NativeCatalog,
    WriteReceipt,
    local_storage,
)


@pytest.mark.parametrize("mode", ["data", "empty", "nested"])
def test_creation_inventory_keeps_failed_attempt_separate_from_the_new_head(tmp_path: Path, mode: str) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    observer = NativeCatalog.local(tmp_path)
    empty: CreationInventory = {"table_exists": False, "staging_attempts": 0}
    assert observer.creation_inventory("lab.events") == empty
    with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='repark_iceberg_create_staging'").fetchone()

    catalog.create_table("lab.seed", schema=pa.schema([("id", pa.int64())]))
    with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        db.execute(
            "CREATE TRIGGER refuse BEFORE DELETE ON repark_iceberg_create_staging BEGIN SELECT RAISE(IGNORE); END"
        )

    operation = uuid4()
    failed: CreationStagingInventory = {
        "operation_id": str(operation),
        "table_exists": False,
        "registered_attempts": 1,
        "missing_paths": 1,
        "empty_directories": 0,
        "attempts_with_files": 0,
        "observed_files": 0,
        "observed_bytes": 0,
    }
    with Session() as session:
        session.register_catalog("local", catalog)
        frame = session.createDataFrame({"id": [2, 2, 3]})

        def submit() -> WriteReceipt:
            if mode == "data":
                return frame.write.iceberg(
                    "local.lab.events", mode="create", expected_snapshot_id=None, commit_id=operation
                )
            field = pa.list_(pa.int64()) if mode == "nested" else pa.int64()
            return catalog.create_table("lab.events", schema=pa.schema([("id", field)]), commit_id=operation)

        with pytest.raises(IcebergConflict):
            submit()
        assert observer.creation_inventory(("lab", "events")) == {"table_exists": False, "staging_attempts": 1}
        assert observer.creation_staging_inventory("lab.events", operation) == failed
        assert observer.creation_staging_inventory("lab.events", uuid4())["registered_attempts"] == 0
        assert observer.list_tables("lab") == ("seed",)
        assert observer.creation_inventory("lab.seed") == {"table_exists": True, "staging_attempts": 0}
        assert observer.creation_inventory("other.events") == empty
        with pytest.raises(CommitUnknown):
            catalog.reconcile("lab.events", operation)

        with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
            [(attempt, owner, provisional)] = db.execute(
                "SELECT attempt_id,operation_id,table_uuid FROM repark_iceberg_create_staging"
            )
            assert owner == str(operation)
            db.execute("DROP TRIGGER refuse")
        committed = submit()
        assert committed.status == "committed" and committed.table_uuid != provisional
        assert (committed.snapshot_id is not None) == (mode == "data")
        replay = submit()
        assert replay.status == "replayed" and replay.snapshot_id == committed.snapshot_id
        reopened = NativeCatalog.local(tmp_path)
        final = reopened.creation_inventory("lab.events")
        assert final == {"table_exists": True, "staging_attempts": 1}
        assert reopened.creation_staging_inventory(("lab", "events"), str(operation)) == {
            **failed,
            "table_exists": True,
        }
        for private in (attempt, owner, provisional, str(tmp_path)):
            assert private not in json.dumps(final)
        assert not any(reopened.metadata_inventory("lab.events")["activity"].values())
        with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
            assert db.execute("SELECT attempt_id FROM repark_iceberg_create_staging").fetchall() == [(attempt,)]
        if mode == "data":
            assert sorted(session.table("local.lab.events").toArrow()["id"].to_pylist()) == [2, 2, 3]


def test_creation_inventory_rejects_ambiguous_responses_and_remote_targets(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path)
    for response in (
        None,
        {"table_exists": False},
        {"table_exists": 0, "staging_attempts": 0},
        {"table_exists": True, "staging_attempts": False},
        {"table_exists": True, "staging_attempts": -1},
        {"table_exists": True, "staging_attempts": 2**31},
        {"table_exists": False, "staging_attempts": 1, "path": "unexpected"},
    ):
        with (
            patch.object(NativeCatalog, "_inspect", return_value=response),
            pytest.raises(ValueError, match="creation"),
        ):
            catalog.creation_inventory("lab.events")
    remote = NativeCatalog.rest("http://127.0.0.1:1", storage=local_storage(tmp_path))
    with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(NotImplementedError, match="local"):
        remote.creation_inventory("lab.events")
    inspect.assert_not_called()


def test_creation_staging_checks_identity_counts_and_local_scope(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path)
    operation = uuid4()
    answer = {
        "operation_id": str(operation),
        "table_exists": True,
        "registered_attempts": 3,
        "missing_paths": 1,
        "empty_directories": 1,
        "attempts_with_files": 1,
        "observed_files": 2,
        "observed_bytes": 13,
    }
    with patch.object(NativeCatalog, "_inspect", return_value=answer) as inspect:
        assert catalog.creation_staging_inventory("lab.events", operation) == answer
        inspect.assert_called_once_with("lab.events", "creationStagingInventory", operationId=str(operation))
    for key, value in (
        ("table_exists", 1),
        ("operation_id", str(uuid4())),
        ("registered_attempts", 4),
        ("attempts_with_files", True),
        ("missing_paths", -1),
        ("observed_bytes", 2**63),
        ("observed_files", 0),
        ("observed_files", 10_001),
        ("table_uuid", str(uuid4())),
        ("path", "unexpected"),
    ):
        with patch.object(NativeCatalog, "_inspect", return_value={**answer, key: value}), pytest.raises(ValueError):
            catalog.creation_staging_inventory("lab.events", operation)
    with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(ValueError):
        catalog.creation_staging_inventory("lab.events", "0" * 32)
    inspect.assert_not_called()
    for invalid in (
        NativeCatalog.rest("http://127.0.0.1:1", storage=local_storage(tmp_path)),
        NativeCatalog.local(tmp_path, logical_prefix="s3://fixture/"),
    ):
        with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(NotImplementedError):
            invalid.creation_staging_inventory("lab.events", operation)
        inspect.assert_not_called()
