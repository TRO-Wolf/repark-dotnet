"""Exercise publication and retry on a disposable catalog with late SQLite faults."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import pytest
from qengine import Session
from qengine.iceberg import IcebergConflict, NativeCatalog, WriteReceipt


@pytest.mark.parametrize(
    ("fault", "pending", "message"),
    [
        ("DELETE FROM qengine_iceberg_commits WHERE operation_id=OLD.operation_id", 0, "head or receipt"),
        ("UPDATE qengine_iceberg_commits SET row_count=7 WHERE operation_id=OLD.operation_id", 0, "head or receipt"),
        (
            "UPDATE qengine_iceberg_commits SET operation_family='other' WHERE operation_id=OLD.operation_id",
            0,
            "head or receipt",
        ),
        ("DELETE FROM qengine_iceberg_commits WHERE operation_id<>OLD.operation_id", 1, "Unexpected catalog writes"),
        ("UPDATE iceberg_tables SET metadata_location=previous_metadata_location", 1, "head or receipt"),
    ],
)
def test_late_catalog_change_rolls_back_and_allows_exact_retry(
    tmp_path: Path, fault: str, pending: int, message: str
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    name = "lab.events"
    target = "local." + name
    operation = uuid4()
    with Session() as session, closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        session.register_catalog("local", catalog)
        first = session.createDataFrame({"id": [1, 2]}).write.iceberg(
            target, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        previous = session.createDataFrame({"id": [3]}).write.iceberg(
            target, mode="append", expected_snapshot_id=first.snapshot_id, commit_id=uuid4()
        )
        before = catalog.metadata_inventory(name)
        update = session.createDataFrame({"id": [4, 4]})

        def submit() -> WriteReceipt:
            return update.write.iceberg(
                target, mode="append", expected_snapshot_id=previous.snapshot_id, commit_id=operation
            )

        db.execute(f"CREATE TRIGGER fault AFTER DELETE ON qengine_iceberg_write_staging BEGIN {fault}; END")
        with pytest.raises(IcebergConflict, match=message):
            submit()
        assert not db.execute(
            "SELECT 1 FROM qengine_iceberg_commits WHERE operation_id=?", (str(operation),)
        ).fetchone()
        assert db.execute("SELECT count(*) FROM qengine_iceberg_commits").fetchone() == (2,)
        observer = NativeCatalog.local(tmp_path)
        # Faults affecting historical state would fire again on private cleanup. Refuse that
        # second mutation and preserve its marker independently of the retry.
        before["activity"]["data_staging_attempts"] = pending
        assert observer.metadata_inventory(name) == before
        assert sorted(session.table(target).toArrow()["id"].to_pylist()) == [1, 2, 3]

        db.execute("DROP TRIGGER fault")
        success = submit()
        replay = submit()
        assert success.status == "committed" and replay.status == "replayed"
        assert success.snapshot_id == replay.snapshot_id and success.rows == replay.rows == 2
        assert observer.metadata_inventory(name)["activity"]["data_staging_attempts"] == pending
        assert sorted(session.table(target).toArrow()["id"].to_pylist()) == [1, 2, 3, 4, 4]
        old = session.read.iceberg(target, snapshot_id=previous.snapshot_id, reader="native")
        assert sorted(old.toArrow()["id"].to_pylist()) == [1, 2, 3]
