from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from typing import Any, NoReturn, TypedDict, Unpack
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from qengine import QueryError, Session, _transport
from qengine import functions as F
from qengine.dataframe import DataFrame
from qengine.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, WriteReceipt, pipeline


class _DrainRequired(TypedDict):
    checkpoint: Path
    stream_id: UUID
    source_uuid: UUID
    target_uuid: UUID
    after_snapshot_id: int
    through_snapshot_id: int
    expected_snapshot_id: int | None
    transform_revision: str
    calendar_id: str


class _DrainOptions(_DrainRequired, total=False):
    max_stage_bytes: int
    transform: Callable[[DataFrame], DataFrame]


class _DrainChanges(TypedDict, total=False):
    max_stage_bytes: int
    through_snapshot_id: int
    transform_revision: str
    transform: Callable[[DataFrame], DataFrame]
    target_uuid: UUID
    checkpoint: Path


def append(catalog: NativeCatalog, values: list[int]) -> int:
    with Session() as session:
        session.register_catalog("local", catalog)
        snapshot = (
            session.createDataFrame({"id": values})
            .write.iceberg(
                "local.lab.log",
                mode="append",
                expected_snapshot_id=catalog.inspect("lab.log")["snapshot_id"],
                commit_id=uuid4(),
            )
            .snapshot_id
        )
        assert snapshot is not None
        return snapshot


def read_target(catalog: NativeCatalog) -> list[int]:
    with Session() as session:
        session.register_catalog("local", catalog)
        return sorted(session.table("local.lab.out").toArrow()["id"].to_pylist())


@pytest.fixture
def lab(tmp_path: Path) -> tuple[NativeCatalog, _DrainOptions]:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    schema = pa.schema([("id", pa.int64())])
    source = catalog.create_table("lab.log", schema=schema)
    target = catalog.create_table("lab.out", schema=schema)
    first = append(catalog, [1])
    through = append(catalog, [2, 2, 3])
    assert first is not None and through is not None
    options: _DrainOptions = {
        "checkpoint": tmp_path / "progress",
        "stream_id": uuid4(),
        "source_uuid": UUID(source.table_uuid),
        "target_uuid": UUID(target.table_uuid),
        "after_snapshot_id": first,
        "through_snapshot_id": through,
        "expected_snapshot_id": None,
        "transform_revision": "v1",
        "calendar_id": "test-calendar",
    }
    return catalog, options


def drain(catalog: NativeCatalog, options: _DrainOptions, **changes: Unpack[_DrainChanges]) -> WriteReceipt:
    request: _DrainOptions = {**options, **changes}
    with Session() as session:
        session.register_catalog("local", catalog)
        try:
            return pipeline.drain_appends(session, "local.lab.log", "local.lab.out", **request)
        finally:
            assert not session._sources


def test_two_drainers_and_empty_epoch(lab: tuple[NativeCatalog, _DrainOptions]) -> None:
    catalog, options = lab
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.map(lambda _: drain(catalog, options), range(2))
    assert a.snapshot_id == b.snapshot_id and {a.status, b.status} == {"committed", "replayed"}
    assert read_target(catalog) == [2, 2, 3]
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db:
        (location,) = db.execute("SELECT metadata_location FROM iceberg_tables WHERE table_name='out'").fetchone()
    from urllib.parse import unquote, urlsplit

    metadata = json.loads(Path(unquote(urlsplit(location).path)).read_bytes())
    summary = metadata["snapshots"][-1]["summary"]
    assert summary["qengine.after"] == str(options["after_snapshot_id"])
    assert summary["qengine.calendar-id"] == "test-calendar"
    assert len(summary.get("qengine.plan-sha256") or "") == 64
    through = append(catalog, [4])
    assert through is not None
    with pytest.raises(IcebergConflict):
        drain(catalog, options, through_snapshot_id=through)
    options.update(
        {
            "after_snapshot_id": options["through_snapshot_id"],
            "through_snapshot_id": through,
            "expected_snapshot_id": a.snapshot_id,
            "transform": lambda frame: frame.filter(F.col("id") > 50),
        }
    )
    empty = drain(catalog, options)
    assert empty.status == "unchanged" and empty.rows == 0 and empty.snapshot_id == a.snapshot_id
    assert drain(catalog, options) == empty
    assert len(catalog.snapshots("lab.out")) == 1
    assert catalog.metadata_inventory("lab.out")["activity"]["epoch_staging_attempts"] == 0


def test_crash_before_cursor_does_not_repeat_transform(
    lab: tuple[NativeCatalog, _DrainOptions], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    catalog, options = lab

    def crash(*args: object) -> NoReturn:
        raise OSError("cursor fault")

    with monkeypatch.context() as m:
        m.setattr(pipeline, "_advance", crash)
        with pytest.raises(OSError, match="cursor fault"):
            drain(catalog, options)
    reopened = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    with pytest.raises(IcebergConflict):
        drain(reopened, options, transform_revision="v2")
    receipt = drain(reopened, options, transform=lambda _: pytest.fail("must reconcile before evaluating"))
    assert receipt.status == "replayed" and receipt.rows == 3
    assert reopened.reconcile("lab.out", receipt.commit_id) == receipt
    with pytest.raises(IcebergConflict):
        reopened.reconcile("lab.log", receipt.commit_id)
    with pytest.raises(CommitUnknown):
        reopened.reconcile("lab.out", uuid4())
    with pytest.raises(PermissionError):
        NativeCatalog.local(tmp_path).reconcile("lab.out", receipt.commit_id)
    through = append(catalog, [4])
    assert through is not None
    options.update(
        {
            "after_snapshot_id": options["through_snapshot_id"],
            "through_snapshot_id": through,
            "expected_snapshot_id": receipt.snapshot_id,
        }
    )
    assert drain(reopened, options).rows == 1
    assert read_target(reopened) == [2, 2, 3, 4]


def test_unknown_submission_and_stale_base_fail_closed(
    lab: tuple[NativeCatalog, _DrainOptions], monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog, options = lab
    with pytest.raises(IcebergConflict):
        drain(catalog, options, target_uuid=uuid4(), checkpoint=options["checkpoint"].parent / "other")

    original = _transport.text_result

    def lost(request: dict[str, Any], **kwargs: Any) -> str:
        if request["action"] == "icebergWrite":
            raise OSError("before remote acceptance")
        return original(request, **kwargs)

    monkeypatch.setattr(_transport, "text_result", lost)
    with pytest.raises(CommitUnknown):
        drain(catalog, options)
    with pytest.raises(CommitUnknown, match="No matching Iceberg receipt"):
        drain(catalog, options)
    assert not catalog.snapshots("lab.out")


def test_damaged_cursor_or_intent_never_advances(lab: tuple[NativeCatalog, _DrainOptions], tmp_path: Path) -> None:
    catalog, options = lab
    receipt = drain(catalog, options)
    cursor = options["checkpoint"] / "progress.json"
    valid = cursor.read_bytes()
    cursor.write_bytes(valid.replace(b'"source":', b'"source":1'))
    with pytest.raises(CommitUnknown, match="checksum"):
        drain(catalog, options)
    cursor.write_bytes(valid)
    intent = options["checkpoint"] / f"{receipt.commit_id}.json"
    intent.write_bytes(intent.read_bytes().replace(b'"revision":"v1"', b'"revision":"v2"'))
    with pytest.raises(CommitUnknown, match="checksum"):
        drain(catalog, options)
    assert len(catalog.snapshots("lab.out")) == 1


def _intent(options: _DrainOptions) -> Path:
    return next(path for path in options["checkpoint"].glob("*.json") if len(path.stem) == 36)


def test_proven_stage_rejection_recovers_once_after_restart(lab: tuple[NativeCatalog, _DrainOptions]) -> None:
    catalog, options = lab
    for _ in range(2):
        with pytest.raises(QueryError, match="staging byte limit"):
            drain(catalog, options, max_stage_bytes=1)
        assert catalog.metadata_inventory("lab.out")["activity"]["epoch_staging_attempts"] == 0
    record = _intent(options)
    original = json.loads(record.read_bytes())
    assert not (options["checkpoint"] / "progress.json").exists()
    assert not catalog.snapshots("lab.out")
    reopened = NativeCatalog.local(catalog.root, write_namespaces=["lab"])
    with pytest.raises(IcebergConflict, match="transform"):
        drain(reopened, options, transform=lambda frame: frame.filter(F.col("id") > 2))
    with pytest.raises(IcebergConflict, match="parameters"):
        drain(reopened, options, transform_revision="v2")
    assert json.loads(record.read_bytes()) == original
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.map(lambda _: drain(reopened, options), range(2))
    assert a.commit_id == b.commit_id == original["epoch"]["commit"]
    assert a.snapshot_id == b.snapshot_id and {a.status, b.status} == {"committed", "replayed"}
    assert len(reopened.snapshots("lab.out")) == 1 and read_target(reopened) == [2, 2, 3]
    assert json.loads(record.read_bytes())["attempt"] != original["attempt"]
    assert reopened.metadata_inventory("lab.out")["activity"]["epoch_staging_attempts"] == 0
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db:
        assert db.execute("SELECT COUNT(*) FROM qengine_iceberg_epoch_rejections").fetchone() == (0,)


@pytest.mark.parametrize("reject_again", [False, True])
def test_damaged_rejection_ledger_cannot_advance_or_authorize_another_attempt(
    lab: tuple[NativeCatalog, _DrainOptions], reject_again: bool
) -> None:
    catalog, options = lab
    before = catalog.metadata_inventory("lab.out")
    with pytest.raises(QueryError, match="staging byte limit"):
        drain(catalog, options, max_stage_bytes=1)
    rejected = json.loads(_intent(options).read_bytes())
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db:
        db.execute(
            "CREATE TRIGGER fault AFTER INSERT ON qengine_iceberg_epoch_rejections "
            "BEGIN DELETE FROM qengine_iceberg_epoch_rejections WHERE attempt_id<>NEW.attempt_id; END"
            if reject_again
            else "CREATE TRIGGER fault BEFORE DELETE ON qengine_iceberg_epoch_rejections "
            "BEGIN SELECT RAISE(IGNORE); END"
        )
    with pytest.raises(IcebergConflict):
        if reject_again:
            drain(catalog, options, max_stage_bytes=1)
        else:
            drain(catalog, options)
    saved = json.loads(_intent(options).read_bytes())
    operation = saved["epoch"]["commit"]
    assert operation == rejected["epoch"]["commit"] and saved["attempt"] != rejected["attempt"]
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db:
        db.execute("DROP TRIGGER fault")
        assert db.execute("SELECT operation_id,attempt_id FROM qengine_iceberg_epoch_rejections").fetchall() == [
            (operation, rejected["attempt"])
        ]
        assert not db.execute("SELECT 1 FROM qengine_iceberg_commits WHERE operation_id=?", (operation,)).fetchone()
    reopened = NativeCatalog.local(catalog.root, write_namespaces=["lab"])
    assert reopened.metadata_inventory("lab.out") == before
    with pytest.raises(CommitUnknown):
        drain(reopened, options, transform=lambda _: pytest.fail("prior rejection cannot authorize a new attempt"))
    assert json.loads(_intent(options).read_bytes()) == saved
    assert not reopened.snapshots("lab.out") and not (options["checkpoint"] / "progress.json").exists()


def test_epoch_retirement_failure_preserves_staging_without_authorizing_retry(
    lab: tuple[NativeCatalog, _DrainOptions],
) -> None:
    catalog, options = lab
    before = catalog.metadata_inventory("lab.out")
    with pytest.raises(QueryError, match="staging byte limit"):
        drain(catalog, options, max_stage_bytes=1)
    rejected = json.loads(_intent(options).read_bytes())
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db:
        db.execute(
            "CREATE TRIGGER refuse BEFORE DELETE ON qengine_iceberg_write_staging "
            "WHEN OLD.kind='epoch' BEGIN SELECT RAISE(IGNORE); END"
        )
    with pytest.raises(IcebergConflict):
        drain(catalog, options)

    saved = json.loads(_intent(options).read_bytes())
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db:
        db.execute("DROP TRIGGER refuse")
        [(directory, operation, base)] = db.execute(
            "SELECT attempt_id,operation_id,base_sha256 FROM qengine_iceberg_write_staging WHERE kind='epoch'"
        )
        # Retirement failure must also roll back the deletion of the earlier rejection.
        assert db.execute("SELECT operation_id,attempt_id FROM qengine_iceberg_epoch_rejections").fetchall() == [
            (operation, rejected["attempt"])
        ]
        assert not db.execute("SELECT 1 FROM qengine_iceberg_commits WHERE operation_id=?", (operation,)).fetchone()
    assert operation == saved["epoch"]["commit"] == rejected["epoch"]["commit"]
    assert saved["attempt"] != rejected["attempt"] and directory not in (operation, saved["attempt"])
    assert base == before["metadata_sha256"]
    reopened = NativeCatalog.local(catalog.root, write_namespaces=["lab"])
    pending = reopened.metadata_inventory("lab.out")
    assert pending["metadata_sha256"] == base
    assert pending["activity"] == {**before["activity"], "epoch_staging_attempts": 1}
    assert reopened.metadata_inventory("lab.log")["activity"]["epoch_staging_attempts"] == 0
    for private in (directory, operation, saved["attempt"], str(catalog.root)):
        assert private not in json.dumps(pending)
    with pytest.raises(CommitUnknown):
        drain(reopened, options, transform=lambda _: pytest.fail("staging cannot authorize a retry"))
    assert json.loads(_intent(options).read_bytes()) == saved
    assert not reopened.snapshots("lab.out") and not (options["checkpoint"] / "progress.json").exists()


def test_unknown_retry_cannot_reuse_previous_attempt_proof(
    lab: tuple[NativeCatalog, _DrainOptions], monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog, options = lab
    with pytest.raises(QueryError, match="staging byte limit"):
        drain(catalog, options, max_stage_bytes=1)
    actual = _transport.text_result
    dispatched: list[str] = []

    def lose_write(request: dict[str, Any], **kwargs: Any) -> str:
        if request["action"] == "icebergWrite":
            dispatched.append(request["epochAttemptId"])
            raise OSError("possible submission")
        return actual(request, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(_transport, "text_result", lose_write)
        with pytest.raises(CommitUnknown):
            drain(catalog, options)
    assert dispatched == [json.loads(_intent(options).read_bytes())["attempt"]]
    with pytest.raises(CommitUnknown):
        drain(catalog, options, transform=lambda _: pytest.fail("cannot dispatch on stale proof"))
    assert not catalog.snapshots("lab.out") and not (options["checkpoint"] / "progress.json").exists()


def test_legacy_intents_reconcile_only(lab: tuple[NativeCatalog, _DrainOptions]) -> None:
    catalog, options = lab
    receipt = drain(catalog, options)
    record = _intent(options)
    saved = json.loads(record.read_bytes())
    del saved["attempt"], saved["attemptSha256"]
    record.write_text(json.dumps(saved))
    replay = drain(catalog, options, transform=lambda _: pytest.fail("legacy epoch was already committed"))
    assert replay.status == "replayed" and replay.snapshot_id == receipt.snapshot_id


def test_damaged_rejection_proof_does_not_allow_retry(
    lab: tuple[NativeCatalog, _DrainOptions], monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog, options = lab
    with pytest.raises(QueryError, match="staging byte limit"):
        drain(catalog, options, max_stage_bytes=1)
    actual = _transport.text_result

    def wrong_attempt(request: dict[str, Any], **kwargs: Any) -> str:
        response = actual(request, **kwargs)
        if request["action"] == "icebergEpochRejection":
            proof = json.loads(response)
            assert proof["rejected"] is True
            proof["attemptId"] = str(uuid4())
            return json.dumps(proof)
        return response

    monkeypatch.setattr(_transport, "text_result", wrong_attempt)
    with pytest.raises(CommitUnknown):
        drain(catalog, options)
    record = _intent(options)
    saved = json.loads(record.read_bytes())
    saved["attempt"] = str(uuid4())
    record.write_text(json.dumps(saved))
    with pytest.raises(CommitUnknown, match="checksum"):
        drain(catalog, options)
    assert not catalog.snapshots("lab.out")


def test_epoch_preflight_rejects_bad_labels_and_remote_target_before_checkpoint(
    lab: tuple[NativeCatalog, _DrainOptions],
) -> None:
    catalog, options = lab
    for label in ("   ", "bad\x00label", "x" * 1025):
        with pytest.raises(ValueError, match="epoch label"):
            drain(catalog, options, transform_revision=label)
    remote = NativeCatalog.rest(
        uri="http://127.0.0.1:1", warehouse="sandbox", storage={"kind": "s3"}, write_namespaces=["lab"]
    )
    with pytest.raises(NotImplementedError, match="local"):
        drain(remote, options)
    assert not options["checkpoint"].exists()
