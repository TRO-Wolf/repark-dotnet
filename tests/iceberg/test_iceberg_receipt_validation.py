"""Receipt contracts fail closed before advancing an append consumer's cursor."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from repark_dotnet import Session, _transport
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, WriteReceipt, pipeline
from repark_dotnet.iceberg._dotnet_receipts import _decode_receipt, _merge_lookup
from repark_dotnet.iceberg._types import CompactionReceipt, MergeReceipt, PartitionReceipt, SchemaReceipt

_OPERATION = "00000000-0000-4000-8000-000000000001"
_TABLE = "00000000-0000-4000-8000-000000000002"
_CONTEXT = "a" * 64
_DATA: dict[str, object] = {
    "kind": "data",
    "operationId": _OPERATION,
    "tableUuid": _TABLE,
    "snapshotId": 1,
    "rows": 2,
    "unchanged": False,
    "replayed": False,
}


def _respond(monkeypatch: pytest.MonkeyPatch, value: object) -> None:
    monkeypatch.setattr(_transport, "text_result", lambda _: json.dumps(value))


@pytest.mark.parametrize("action", ["icebergWrite", "icebergReconcile"])
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("operationId", "00000000-0000-4000-8000-000000000003"),
        ("operationId", 1),
        ("tableUuid", "00000000-0000-4000-8000-000000000004"),
        ("tableUuid", "not-a-uuid"),
        ("tableUuid", "00000000-0000-0000-0000-000000000000"),
        ("tableUuid", None),
        ("snapshotId", -7),
        ("snapshotId", 0),
        ("snapshotId", True),
        ("snapshotId", 1.0),
        ("snapshotId", "1"),
        ("snapshotId", 2**63),
        ("snapshotId", None),
        ("rows", -1),
        ("rows", True),
        ("rows", 2**63),
        ("rows", "2"),
        ("unchanged", 0),
        ("unchanged", True),
        ("replayed", "false"),
        ("kind", "schema"),
        ("kind", "unrecognized"),
        ("kind", []),
        ("contextSha256", False),
        ("contextSha256", "broken"),
        ("inputFiles", -1),
        ("inputFiles", True),
        ("inputFiles", 1),
        ("outputFiles", 2**31),
        ("inserted", 1),  # A truncated optional count group cannot be trusted.
    ],
)
def test_invalid_initial_and_reconciled_data_receipts(
    action: str, field: str, value: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _respond(monkeypatch, {**_DATA, field: value})
    with pytest.raises(CommitUnknown):
        _decode_receipt(
            {"action": action, "remote": {}, "expectedTableUuid": _TABLE, "expectedReceiptKind": "data"}, _OPERATION
        )


@pytest.mark.parametrize("action", ["icebergWrite", "icebergReconcile"])
@pytest.mark.parametrize("field", list(_DATA))
def test_missing_required_receipt_fields(action: str, field: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _respond(monkeypatch, {key: value for key, value in _DATA.items() if key != field})
    with pytest.raises(CommitUnknown):
        _decode_receipt({"action": action, "remote": {}}, _OPERATION)


@pytest.mark.parametrize("action", ["icebergWrite", "icebergReconcile"])
@pytest.mark.parametrize("wire", ["", '{"operationId":', "null", "[]", "true", '"receipt"', "1"])
def test_missing_or_truncated_receipts(action: str, wire: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_transport, "text_result", lambda _: wire)
    with pytest.raises(CommitUnknown):
        _decode_receipt({"action": action, "remote": {}}, _OPERATION)


@pytest.mark.parametrize("action", ["icebergWrite", "icebergReconcile"])
def test_epoch_context_is_required_and_must_match(action: str, monkeypatch: pytest.MonkeyPatch) -> None:
    request = {"action": action, "remote": {}}
    _respond(monkeypatch, _DATA)
    with pytest.raises(CommitUnknown):
        _decode_receipt(request, _OPERATION, _CONTEXT)
    _respond(monkeypatch, {**_DATA, "contextSha256": "b" * 64})
    with pytest.raises(IcebergConflict):
        _decode_receipt(request, _OPERATION, _CONTEXT)
    _respond(monkeypatch, {**_DATA, "contextSha256": _CONTEXT})
    assert _decode_receipt(request, _OPERATION, _CONTEXT) == WriteReceipt(_TABLE, 1, _OPERATION, 2, "committed")


@pytest.mark.parametrize("replayed", [False, True])
@pytest.mark.parametrize("snapshot", [None, 1])
def test_legacy_and_empty_data_receipts_remain_valid(
    snapshot: int | None, replayed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    _respond(monkeypatch, {**_DATA, "snapshotId": snapshot, "rows": 0, "unchanged": True, "replayed": replayed})
    assert _decode_receipt({"action": "icebergWrite", "mode": "append", "remote": {}}, _OPERATION) == WriteReceipt(
        _TABLE, snapshot, _OPERATION, 0, "unchanged"
    )
    _respond(monkeypatch, {**_DATA, "snapshotId": None, "rows": 0, "replayed": replayed})
    for request in (
        {"action": "icebergWrite", "mode": "createEmpty", "remote": {}},
        {"action": "icebergCreateEmpty", "remote": {}},
        {"action": "icebergReconcile"},
    ):
        receipt = _decode_receipt(request, _OPERATION)
        assert receipt == WriteReceipt(_TABLE, None, _OPERATION, 0, "replayed" if replayed else "committed")


@pytest.mark.parametrize("action", ["icebergWrite", "icebergReconcile"])
def test_valid_legacy_data_receipt_without_extensions(action: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _respond(monkeypatch, _DATA)
    assert _decode_receipt({"action": action, "remote": {}}, _OPERATION) == WriteReceipt(
        _TABLE, 1, _OPERATION, 2, "committed"
    )


@pytest.mark.parametrize(("field", "value"), [("snapshotId", 1), ("rows", 1), ("unchanged", True)])
def test_empty_creation_cannot_fabricate_a_snapshot_or_rows(
    field: str, value: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _respond(monkeypatch, {**_DATA, "snapshotId": None, "rows": 0, field: value})
    with pytest.raises(CommitUnknown):
        _decode_receipt({"action": "icebergWrite", "mode": "createEmpty", "remote": {}}, _OPERATION)


@pytest.mark.parametrize("action", ["icebergWrite", "icebergReconcile"])
@pytest.mark.parametrize(("snapshot", "unchanged"), [(None, True), (2, True), (1, False)])
def test_epoch_receipts_respect_the_known_base(
    action: str, snapshot: int | None, unchanged: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    _respond(
        monkeypatch,
        {
            **_DATA,
            "snapshotId": snapshot,
            "rows": 0 if unchanged else 2,
            "unchanged": unchanged,
            "contextSha256": _CONTEXT,
        },
    )
    request: dict[str, Any] = {
        "action": action,
        "mode": "append",
        "expectedSnapshotId": 1,
        "requireExpectedSnapshot": True,
        "root": ".",
        "catalog": "test",
        "writeNamespaces": ["lab"],
        "identifier": ["lab", "target"],
        "operationId": _OPERATION,
    }
    with pytest.raises(CommitUnknown):
        _decode_receipt(request, _OPERATION, _CONTEXT)


@pytest.mark.parametrize("action", ["icebergWrite", "icebergReconcile"])
def test_committed_epoch_requires_a_snapshot_even_with_zero_rows(action: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _respond(monkeypatch, {**_DATA, "snapshotId": None, "rows": 0, "contextSha256": _CONTEXT})
    with pytest.raises(CommitUnknown):
        _decode_receipt({"action": action, "remote": {}}, _OPERATION, _CONTEXT)


@pytest.mark.parametrize("kind", ["schema", "partition", "compaction", "merge"])
def test_unchanged_typed_receipts_allow_empty_and_preserved_snapshots(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = {**_DATA, "kind": kind, "rows": 0, "snapshotId": None, "unchanged": True, "replayed": True}
    raw.update(inputFiles=0, outputFiles=0, inserted=0, updated=0, deleted=0, unchangedRows=0)
    _respond(monkeypatch, raw)
    receipt = _decode_receipt({"action": "icebergReconcile"}, _OPERATION)
    write = receipt.write if isinstance(receipt, MergeReceipt) else receipt
    assert write.snapshot_id is None and write.status == "unchanged"


@pytest.mark.parametrize("action", ["icebergRowMutation", "icebergReconcile"])
def test_sql_merge_count_invariant_when_family_is_known(action: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _respond(monkeypatch, {**_DATA, "inserted": 0, "updated": 0, "deleted": 0, "unchangedRows": 0})
    with pytest.raises(CommitUnknown):
        _decode_receipt({"action": action, "mode": "sqlMerge", "remote": {}}, _OPERATION)


@pytest.mark.parametrize("kind", ["schema", "partition", "compaction", "merge"])
@pytest.mark.parametrize("action", ["initial", "icebergReconcile"])
def test_typed_receipts_and_empty_metadata_are_preserved(
    kind: str, action: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    initial = {
        "schema": "icebergEvolve",
        "partition": "icebergPartition",
        "compaction": "icebergCompact",
        "merge": "icebergMerge",
    }
    raw = {**_DATA, "kind": kind}
    if kind in {"schema", "partition"}:
        raw.update(snapshotId=None)
        expected: object = (SchemaReceipt if kind == "schema" else PartitionReceipt)(
            _TABLE, None, _OPERATION, 2, "committed"
        )
    elif kind == "compaction":
        raw.update(inputFiles=2, outputFiles=1)
        expected = CompactionReceipt(_TABLE, 1, _OPERATION, 2, 2, 1, "committed")
    else:
        raw.update(inserted=1, updated=0, deleted=1, unchangedRows=1)
        expected = MergeReceipt(WriteReceipt(_TABLE, 1, _OPERATION, 2, "committed"), 1, 0, 1, 1)
    _respond(monkeypatch, raw)
    assert (
        _decode_receipt({"action": initial[kind] if action == "initial" else action, "remote": {}}, _OPERATION)
        == expected
    )


@pytest.mark.parametrize("kind", ["schema", "partition", "compaction", "merge"])
@pytest.mark.parametrize("action", ["initial", "icebergReconcile"])
@pytest.mark.parametrize("malformation", ["count_type", "count_range", "missing_count", "invariant"])
def test_typed_receipt_counts_are_validated_on_both_paths(
    kind: str, action: str, malformation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    initial = {
        "schema": "icebergEvolve",
        "partition": "icebergPartition",
        "compaction": "icebergCompact",
        "merge": "icebergMerge",
    }
    raw: dict[str, object] = {**_DATA, "kind": kind}
    raw.update(inputFiles=2 if kind == "compaction" else 0, outputFiles=1 if kind == "compaction" else 0)
    raw.update(inserted=1 if kind == "merge" else 0, updated=0, deleted=0, unchangedRows=1 if kind == "merge" else 0)
    field = "inputFiles" if kind == "compaction" else "inserted" if kind == "merge" else "rows"
    if malformation == "count_type":
        raw[field] = True
    elif malformation == "count_range":
        raw[field] = 2 ** (63 if kind == "merge" else 31)
    elif malformation == "missing_count":
        raw.pop(field)
    else:
        raw.update(outputFiles=3) if kind == "compaction" else raw.update(inserted=5)
    _respond(monkeypatch, raw)
    with pytest.raises(CommitUnknown):
        _decode_receipt({"action": initial[kind] if action == "initial" else action, "remote": {}}, _OPERATION)


@pytest.mark.parametrize("snapshot", [-7, 0, True, 2**63])
def test_guarded_merge_reuses_receipt_validation(snapshot: object, monkeypatch: pytest.MonkeyPatch) -> None:
    _respond(
        monkeypatch,
        {
            "operationId": _OPERATION,
            "tableUuid": _TABLE,
            "status": "committed",
            "receipt": {**_DATA, "snapshotId": snapshot},
        },
    )
    with pytest.raises(CommitUnknown):
        _merge_lookup({"action": "icebergLookupMerge"}, _OPERATION, _TABLE)


@pytest.mark.parametrize("phase", ["initial", "reconcile"])
def test_negative_snapshot_reply_preserves_real_drain_cursor_and_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    catalog = NativeCatalog.local(tmp_path / "catalog", write_namespaces=["lab"])
    catalog.create_namespace("lab")
    checkpoint = tmp_path / "checkpoint"
    with Session() as session:
        session.register_catalog("local", catalog)
        first = session.createDataFrame({"id": [1]}).write.iceberg(
            "local.lab.source", mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        target = session.createDataFrame({"id": [9]}).write.iceberg(
            "local.lab.target", mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        second = session.createDataFrame({"id": [2]}).write.iceberg(
            "local.lab.source", mode="append", expected_snapshot_id=first.snapshot_id, commit_id=uuid4()
        )
        assert first.snapshot_id is not None and second.snapshot_id is not None
        options: dict[str, Any] = {
            "checkpoint": checkpoint,
            "stream_id": uuid4(),
            "source_uuid": first.table_uuid,
            "target_uuid": target.table_uuid,
            "after_snapshot_id": first.snapshot_id,
            "through_snapshot_id": second.snapshot_id,
            "expected_snapshot_id": target.snapshot_id,
            "transform_revision": "v1",
        }

        def drain() -> WriteReceipt:
            return pipeline.drain_appends(session, "local.lab.source", "local.lab.target", **options)

        previous = drain()
        cursor = checkpoint / "progress.json"
        valid_cursor = cursor.read_bytes()
        third = session.createDataFrame({"id": [3]}).write.iceberg(
            "local.lab.source", mode="append", expected_snapshot_id=second.snapshot_id, commit_id=uuid4()
        )
        options.update(
            after_snapshot_id=second.snapshot_id,
            through_snapshot_id=third.snapshot_id,
            expected_snapshot_id=previous.snapshot_id,
        )
        native = _transport.text_result

        def corrupt(request: dict[str, Any], **kwargs: Any) -> str:
            response = native(request, **kwargs)
            if request["action"] == ("icebergWrite" if phase == "initial" else "icebergReconcile"):
                return json.dumps({**json.loads(response), "snapshotId": -7})
            return response

        if phase == "reconcile":

            def lost(request: dict[str, Any], **kwargs: Any) -> str:
                response = native(request, **kwargs)
                if request["action"] == "icebergWrite":
                    raise OSError("lost successful acknowledgement")
                return response

            with monkeypatch.context() as patch:
                patch.setattr(_transport, "text_result", lost)
                with pytest.raises(CommitUnknown):
                    drain()
        with monkeypatch.context() as patch:
            patch.setattr(_transport, "text_result", corrupt)
            with pytest.raises(CommitUnknown):
                drain()
        assert cursor.read_bytes() == valid_cursor
        actual = catalog.inspect("lab.target")["snapshot_id"]
        assert actual is not None and actual > 0 and actual != previous.snapshot_id
        assert len(catalog.snapshots("lab.target")) == 3
        assert sorted(session.table("local.lab.target").toArrow()["id"].to_pylist()) == [2, 3, 9]
        recovered = drain()
        assert recovered.snapshot_id == actual and recovered.rows == 1 and recovered.status == "replayed"
        assert json.loads(cursor.read_bytes())["progress"]["target"] == actual
        assert drain() == recovered
        assert len(catalog.snapshots("lab.target")) == 3
