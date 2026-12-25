"""Native local catalog tests. All files and commits are private to a pytest run."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path
from threading import Barrier
from typing import Any, Literal, TypedDict
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session, _transport
from repark_dotnet import functions as F
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, WriteReceipt
from repark_dotnet.iceberg._types import CommitStatus

NAME = "lab.test.orders"
SCHEMA = pa.schema([("id", pa.int64()), ("label", pa.string())])


@pytest.mark.parametrize("ignore", [False, True])
def test_namespace_creation_preserves_prior_receipts_and_retries_cleanly(tmp_path: Path, ignore: bool) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab", "lab.test"])
    catalog.create_namespace("lab")
    operation = uuid4()
    previous = catalog.create_table("lab.seed", schema=SCHEMA, commit_id=operation)
    with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        db.execute(
            "CREATE TRIGGER fault BEFORE INSERT ON iceberg_namespace_properties BEGIN SELECT RAISE(IGNORE); END"
            if ignore
            else "CREATE TRIGGER fault AFTER INSERT ON iceberg_namespace_properties "
            "BEGIN DELETE FROM repark_iceberg_commits; END"
        )
    with pytest.raises(IcebergConflict):
        catalog.create_namespace("lab.test", if_not_exists=True)
    with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
        assert db.execute("SELECT namespace FROM iceberg_namespace_properties").fetchall() == [("lab",)]
        db.execute("DROP TRIGGER fault")
    reopened = NativeCatalog.local(tmp_path, write_namespaces=["lab", "lab.test"])
    replay = reopened.reconcile("lab.seed", operation)
    assert replay.status == "replayed" and replay.table_uuid == previous.table_uuid
    reopened.create_namespace("lab.test")
    reopened.create_namespace("lab.test", if_not_exists=True)
    assert reopened.create_table(NAME, schema=SCHEMA).status == "committed"


class _MergeOptions(TypedDict):
    keys: list[str]
    stamp_columns: list[str]
    expected_snapshot_id: int
    commit_id: UUID
    delete_missing_in: F.Column


def test_append_consumer_compatibility_import() -> None:
    from repark_dotnet.iceberg.pipeline import drain_appends
    from repark_dotnet.iceberg_pipeline import drain_appends as legacy_drain

    assert legacy_drain is drain_appends


@pytest.fixture
def lab(tmp_path: Path) -> Iterator[tuple[Session, NativeCatalog]]:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["test"])
    catalog.create_namespace("test")
    with Session(batch_size=2) as session:
        session.register_catalog("lab", catalog)
        yield session, catalog


def write(
    session: Session,
    mode: str,
    rows: Sequence[tuple[int | None, str | None]],
    base: int | None = None,
    operation: UUID | None = None,
) -> WriteReceipt:
    return session.createDataFrame(rows, SCHEMA).write.iceberg(
        NAME, mode=mode, expected_snapshot_id=base, commit_id=operation or uuid4()
    )


def test_read_snapshot_sql_and_lazy_projection(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    initial = write(session, "create", [(1, "α"), (2, None), (3, "γ")])
    pin = session.table(NAME)
    projected = session.read.iceberg(NAME, columns=["label"], predicate=F.col("id") > 1)
    before = session.sql(f"SELECT COUNT(*) AS n FROM {NAME} VERSION AS OF {initial.snapshot_id}")
    latest = write(session, "append", [(4, "δ")], initial.snapshot_id)
    assert latest.snapshot_id != initial.snapshot_id
    source = session._sources[pin._plan["name"]]
    assert source == str(catalog.root / "warehouse") and pin._plan["pin"]["snapshotId"] == initial.snapshot_id
    assert before.collect() == [{"n": 3}]
    assert pin.count() == 3
    assert pin.count() == 3
    assert session.table(NAME).count() == 4
    assert sorted(row["label"] or "" for row in projected.collect()) == ["", "γ"]
    pin.createOrReplaceTempView("earlier")
    assert session.sql("SELECT id FROM earlier ORDER BY id").collect() == [{"id": i} for i in (1, 2, 3)]
    with pytest.raises(QueryError, match="snapshot"):
        session.read.iceberg(NAME, snapshot_id=2**63 - 1)
    with pytest.raises(ValueError, match="only one"):
        session.read.iceberg(NAME, snapshot_id=latest.snapshot_id, ref="main")
    assert session.read.iceberg(NAME, ref="main").count() == 4
    assert session.read.iceberg(NAME, as_of_ms=catalog.inspect("test.orders")["history"][0].timestamp_ms).count() == 3


def test_field_ids_reordered_projection_and_new_column(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    base = write(session, "create", [(1, "old")])
    updated = catalog.evolve_schema(
        "test.orders",
        [{"op": "rename", "column": "label", "to": "renamed"}],
        expected_table_uuid=base.table_uuid,
        expected_snapshot_id=base.snapshot_id,
        expected_schema_id=0,
        commit_id=uuid4(),
    )
    for mode in ("arrow", "native"):
        rows = session.read.iceberg(NAME, columns=["renamed", "id"], reader=mode).toArrow()
        assert rows.schema.names == ["renamed", "id"]
        assert rows.to_pylist() == [{"renamed": "old", "id": 1}]
    assert session.read.iceberg(NAME, snapshot_id=base.snapshot_id).collect() == [{"label": "old", "id": 1}]
    catalog.evolve_schema(
        "test.orders",
        [{"op": "add", "column": "label", "type": "string"}],
        expected_table_uuid=base.table_uuid,
        expected_snapshot_id=base.snapshot_id,
        expected_schema_id=updated.schema_id,
        commit_id=uuid4(),
    )
    assert session.table(NAME).collect() == [{"id": 1, "renamed": "old", "label": None}]
    assert session.read.iceberg(NAME, reader="native").collect() == [{"id": 1, "renamed": "old", "label": None}]


@pytest.mark.parametrize("reader", ["native", "arrow"])
def test_nullable_dates_timestamps_and_filters(lab: tuple[Session, NativeCatalog], reader: str) -> None:
    session, catalog = lab
    data = pa.table(
        {
            "day": [date(2025, 11, 2), date(2025, 11, 3)],
            "wall": [datetime(2025, 11, 2, 1, 30), None],
            "instant": [datetime(2025, 11, 2, 5, 30, 1, 234, tzinfo=timezone.utc), None],
        }
    )
    catalog.create_table("test.orders", schema=data.schema)
    empty = session.read.iceberg(NAME, reader=reader)
    session.createDataFrame(data).write.iceberg(NAME, mode="append", expected_snapshot_id=None, commit_id=uuid4())
    assert empty.toArrow().schema.types == data.schema.types
    assert empty.count() == 0
    filtered = session.read.iceberg(
        NAME,
        reader=reader,
        columns=["instant", "wall"],
        predicate=(F.col("day") == date(2025, 11, 2)) & F.col("wall").isNotNull(),
    )
    assert filtered.toArrow().equals(data.select(["instant", "wall"]).slice(0, 1))


def test_staging_failure_and_unreferenced_views(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    initial = write(session, "create", [(1, "x")])
    bad = session.read.iceberg(NAME, max_stage_bytes=8)
    bad.createOrReplaceTempView("huge")
    session.createDataFrame({"v": [2]}).createOrReplaceTempView("small")
    assert session.sql("SELECT * FROM small").collect() == [{"v": 2}]
    # Local scans no longer stage Arrow IPC, even for an eight-byte staging quota.
    assert bad.collect() == [{"id": 1, "label": "x"}]
    source = session._sources[bad._plan["name"]]
    assert source == str(catalog.root / "warehouse")
    files = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError, match="limit|budget|exceed"):
        bad.write.iceberg(
            NAME, mode="append", expected_snapshot_id=initial.snapshot_id, commit_id=uuid4(), max_stage_bytes=8
        )
    assert files == set(catalog.root.rglob("*.parquet"))
    assert session.table(NAME).count() == 1


def test_conditional_writes_replay_and_identity(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    create = uuid4()
    first = write(session, "create", [(1, "a")], operation=create)
    operation = uuid4()
    second = write(session, "append", [(2, "b")], first.snapshot_id, operation)
    third = write(session, "overwrite", [(3, "c")], second.snapshot_id)
    assert len(catalog.inspect("test.orders")["history"]) == 3
    assert write(session, "create", [(1, "a")], operation=create).snapshot_id == first.snapshot_id
    retry = write(session, "append", [(2, "b")], first.snapshot_id, operation)
    assert retry.status == "replayed" and retry.snapshot_id == second.snapshot_id
    with pytest.raises(IcebergConflict):
        write(session, "append", [(2, "different")], first.snapshot_id, operation)
    with pytest.raises(IcebergConflict):
        write(session, "append", [(4, "d")], first.snapshot_id)
    assert write(session, "append", [], third.snapshot_id).status == "unchanged"
    assert session.table(NAME).collect() == [{"id": 3, "label": "c"}]
    assert len(catalog.inspect("test.orders")["history"]) == 3
    assert session.read.iceberg(NAME, snapshot_id=second.snapshot_id).count() == 2
    with pytest.raises(IcebergConflict):
        session.createDataFrame([], SCHEMA).write.iceberg(
            NAME, mode="append", expected_snapshot_id=third.snapshot_id, commit_id=uuid4(), expected_table_uuid=uuid4()
        )
    write(session, "overwrite", [], third.snapshot_id)
    assert session.table(NAME).count() == 0


def test_lost_commit_response_and_intervening_writer(
    lab: tuple[Session, NativeCatalog], monkeypatch: pytest.MonkeyPatch
) -> None:
    session, catalog = lab
    base = write(session, "create", [(1, None)])
    send = _transport.text_result
    operation = uuid4()

    def lose_response(request: dict[str, Any], **kwargs: Any) -> str:
        response = send(request, **kwargs)
        if request["action"] == "icebergWrite":
            raise TimeoutError("connection closed after commit")
        return response

    with monkeypatch.context() as m:
        m.setattr(_transport, "text_result", lose_response)
        with pytest.raises(CommitUnknown):
            write(session, "append", [(2, None)], base.snapshot_id, operation)
    landed = catalog.inspect("test.orders")["snapshot_id"]
    write(session, "append", [(3, None)], landed)
    assert write(session, "append", [(2, None)], base.snapshot_id, operation).snapshot_id == landed
    assert session.table(NAME).count() == 3


@pytest.mark.parametrize("same", [True, False])
def test_two_concurrent_appenders_only_commit_once(lab: tuple[Session, NativeCatalog], same: bool) -> None:
    session, catalog = lab
    base = write(session, "create", [(1, "a")])
    barrier = Barrier(2, timeout=20)
    operation = uuid4()

    def append(index: int) -> CommitStatus | Literal["conflict"]:
        with Session() as other:
            other.register_catalog("lab", catalog)
            barrier.wait()
            try:
                return write(
                    other, "append", [(2, "b")], base.snapshot_id, operation if same or index == 0 else uuid4()
                ).status
            except IcebergConflict:
                return "conflict"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(append, range(2)))
    assert sorted(results) == ["committed", "replayed" if same else "conflict"]
    assert len(catalog.inspect("test.orders")["history"]) == 2
    assert session.table(NAME).count() == 2


def test_readonly_default(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    session.register_catalog("ro", NativeCatalog.local(catalog.root))
    with pytest.raises(PermissionError):
        session.createDataFrame([], SCHEMA).write.iceberg(
            "ro.test.orders", mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )


def test_scoped_merge_preserves_stamps_and_replays(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    schema = pa.schema([("id", pa.int64()), ("value", pa.string()), ("stamp", pa.int64())])
    target = session.createDataFrame([(1, "a", 1), (2, "b", 1), (3, None, 1), (9, "outside", 1)], schema)
    base = target.write.iceberg(NAME, mode="create", expected_snapshot_id=None, commit_id=uuid4())
    assert base.snapshot_id is not None
    source = session.createDataFrame([(4, "d", 2), (2, None, 2), (1, "a", 2)], schema)
    args: _MergeOptions = {
        "keys": ["id"],
        "stamp_columns": ["stamp"],
        "expected_snapshot_id": base.snapshot_id,
        "commit_id": uuid4(),
        "delete_missing_in": F.col("id") < 5,
    }
    changed = source.write.merge_iceberg(NAME, **args)
    assert (changed.inserted, changed.updated, changed.deleted, changed.unchanged) == (1, 1, 1, 2)
    assert source.write.merge_iceberg(NAME, **args).write.status == "replayed"
    observed = session.table(NAME).orderBy("id").collect()
    assert [(r["id"], r["value"], r["stamp"]) for r in observed] == [
        (1, "a", 1),
        (2, None, 2),
        (4, "d", 2),
        (9, "outside", 1),
    ]
    assert changed.write.snapshot_id is not None
    args.update({"commit_id": uuid4(), "expected_snapshot_id": changed.write.snapshot_id})
    assert source.write.merge_iceberg(NAME, **args).write.status == "unchanged"
    assert len(catalog.inspect("test.orders")["history"]) == 2
    empty = session.createDataFrame([], schema)
    args["commit_id"] = uuid4()
    assert empty.write.merge_iceberg(NAME, **args).deleted == 3
    assert session.table(NAME).collect() == [{"id": 9, "value": "outside", "stamp": 1}]


def test_merge_rejects_ambiguous_keys_and_scope(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    first = write(session, "create", [(1, "before")])
    assert first.snapshot_id is not None
    for rows in ([(1, "a"), (1, "b")], [(None, "n")], [(8, "outside")]):
        with pytest.raises(ValueError, match="key|scope"):
            session.createDataFrame(rows, SCHEMA).write.merge_iceberg(
                NAME,
                keys=["id"],
                expected_snapshot_id=first.snapshot_id,
                commit_id=uuid4(),
                delete_missing_in=F.col("id") < 5,
            )
    assert len(catalog.inspect("test.orders")["history"]) == 1


def test_durable_intent_survives_table_recreation_and_noops(lab: tuple[Session, NativeCatalog]) -> None:
    session, catalog = lab
    create_id = uuid4()
    base = write(session, "create", [(1, "a")], operation=create_id)
    assert base.snapshot_id is not None
    operation = uuid4()
    write(session, "append", [], base.snapshot_id, operation)
    with pytest.raises(IcebergConflict):
        write(session, "append", [(2, "b")], base.snapshot_id, operation)
    source = session.createDataFrame([(1, "a")], SCHEMA)
    before = set(session._sources)
    scratch = set(Path(session._temp.name).iterdir())
    merge_id = uuid4()
    for _ in range(2):
        assert (
            source.write.merge_iceberg(
                NAME, keys=["id"], expected_snapshot_id=base.snapshot_id, commit_id=merge_id
            ).write.status
            == "unchanged"
        )
        assert set(session._sources) == before
        assert set(Path(session._temp.name).iterdir()) == scratch
    with pytest.raises(IcebergConflict):
        write(session, "append", [(2, "b")], base.snapshot_id, merge_id)
    # Simulate a foreign catalog writer dropping the pointer but retaining old receipts.
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db, db:
        db.execute("DELETE FROM iceberg_tables WHERE table_namespace='test' AND table_name='orders'")
    with pytest.raises(CommitUnknown):
        write(session, "create", [(1, "a")], operation=create_id)
    second = write(session, "create", [(1, "a")])
    with pytest.raises(IcebergConflict):
        write(session, "append", [], second.snapshot_id, operation)


def test_missing_history_cannot_repeat_submission(
    lab: tuple[Session, NativeCatalog], monkeypatch: pytest.MonkeyPatch
) -> None:
    session, catalog = lab
    base = write(session, "create", [(1, "a")])
    operation = uuid4()

    original = _transport.text_result

    def timeout(request: dict[str, Any], **kwargs: Any) -> str:
        if request["action"] == "icebergWrite":
            raise TimeoutError("ambiguous submit")
        return original(request, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(_transport, "text_result", timeout)
        with pytest.raises(CommitUnknown):
            write(session, "append", [(2, "b")], base.snapshot_id, operation)
    with pytest.raises(CommitUnknown, match="earlier submission"):
        write(session, "append", [(2, "b")], base.snapshot_id, operation)
    assert session.table(NAME).count() == 1
