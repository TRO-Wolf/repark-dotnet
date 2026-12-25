"""Protocol safety checks bypass the Python statement validation and use only a disposable catalog."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from repark_dotnet import QueryError, _transport
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog
from repark_dotnet.spark.sql import SparkSession


def test_row_mutation_host_rejects_downgrades_and_incomplete_guards(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.range(3).writeTo("lab.sales.orders").using("iceberg").create()
        before = catalog.inspect("sales.orders")
        base: dict[str, Any] = spark._session._request("icebergRowMutation", spark.range(1)._frame._plan)
        base.update(catalog._write_settings("sales"))
        base.update(
            identifier=["sales", "orders"],
            mode="delete",
            predicate="true",
            expectedSnapshotId=before["snapshot_id"],
            requireExpectedSnapshot=True,
            expectedTableUuid=before["uuid"],
            expectedSchemaId=before["schema_id"],
            expectedSpecId=before["spec_id"],
        )
        malformed = [
            {**base, "version": 2},
            {**base, "mode": "overwrite"},
            {**base, "predicate": None},
            {**base, "predicate": "true LIMIT 1"},
            {**base, "predicate": "true; DELETE FROM lab.sales.orders"},
            {**base, "predicate": "other.id = 1"},
            {**base, "remote": {}},
            {**base, "mergeRebindTargetSnapshot": True},
            {**base, "action": "icebergWriteChecked", "mergeRebindTargetSnapshot": False},
            {**base, "remote": {}, "mode": "sqlMerge", "mergeRebindTargetSnapshot": None},
            {**base, "remote": {}, "mode": "sqlMerge", "mergeRebindTargetSnapshot": "true"},
            {**base, "action": "icebergWrite", "mode": "overwrite"},
            {**base, "action": "icebergWriteChecked", "mode": "overwrite"},
        ]
        for missing in (
            "expectedTableUuid",
            "expectedSnapshotId",
            "requireExpectedSnapshot",
            "expectedSchemaId",
            "expectedSpecId",
        ):
            malformed.append({key: value for key, value in base.items() if key != missing})
        for request in malformed:
            operation = uuid4()
            with pytest.raises(QueryError):
                _transport.text_result({**request, "operationId": str(operation)})
            with pytest.raises(CommitUnknown, match="No matching Iceberg receipt"):
                catalog.reconcile("sales.orders", operation)
        assert catalog.inspect("sales.orders") == before
        assert spark.table("lab.sales.orders").count() == 3


def test_merge_staging_recovery_requires_local_grant_and_explicit_boolean(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    operation = uuid4()
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.range(3).writeTo("lab.sales.orders").create()
        head = catalog.inspect("sales.orders")
        with pytest.raises(PermissionError):
            NativeCatalog.local(tmp_path).recover_merge_staging("sales.orders", operation, apply=True)
        with pytest.raises(TypeError, match="boolean"):
            catalog.recover_merge_staging("sales.orders", operation, apply=1)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            catalog.recover_merge_staging("sales.orders", "bad-uuid")
        settings: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergRecoverMergeStaging",
            "identifier": ["sales", "orders"],
            "operationId": str(operation),
            "options": {},
            **catalog._write_settings("sales"),
        }
        invalid_settings: list[dict[str, object]] = [
            {"apply": "true"},
            {"apply": None},
            {"writeNamespaces": []},
            {"version": 2},
        ]
        for invalid in invalid_settings:
            with pytest.raises(QueryError):
                _transport.text_result({**settings, **invalid})
        preview = catalog.recover_merge_staging(("sales", "orders"), operation)
        assert preview.table_uuid == head["uuid"] and preview.operation_id == str(operation)
        assert not preview.applied and preview.examined_attempts == preview.deleted_files == 0
        assert catalog.inspect("sales.orders") == head


def test_promotion_inventory_is_scoped_and_read_only(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    operation = uuid4()
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.range(2).writeTo("lab.sales.orders").create()
        head = catalog.inspect("sales.orders")
        uuid = head["uuid"]
        result = catalog.inspect_merge_promotion("sales.orders", str(operation), expected_table_uuid=uuid)
        assert result.operation_id == str(operation) and result.table_uuid == result.current_table_uuid == uuid
        assert result.table_identity_matches and result.catalog_state_stable
        assert not result.attempts and not result.fenced and result.receipt_state == "no_receipt"
        with pytest.raises(PermissionError):
            NativeCatalog.local(tmp_path).inspect_merge_promotion("sales.orders", operation, expected_table_uuid=uuid)
        settings: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergInspectMergePromotion",
            "options": {},
            "identifier": ["sales", "orders"],
            "operationId": str(operation),
            "expectedTableUuid": uuid,
            **catalog._write_settings("sales"),
        }
        for key, value in (("apply", True), ("expectedTableUuid", None), ("version", 2)):
            with pytest.raises(QueryError):
                _transport.text_result({**settings, key: value})
        assert catalog.inspect("sales.orders") == head


@pytest.mark.parametrize("reserve", [False, True], ids=["fence", "reservation"])
def test_guarded_fence_rejects_missing_authority_or_identity(tmp_path: Path, reserve: bool) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    operation = uuid4()
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.range(1).writeTo("lab.sales.orders").create()
        head = catalog.inspect("sales.orders")
        readonly = NativeCatalog.local(tmp_path)
        ungranted = readonly.reserve_merge if reserve else readonly.fence_merge
        guarded = catalog.reserve_merge if reserve else catalog.fence_merge
        with pytest.raises(PermissionError):
            ungranted("sales.orders", operation, expected_table_uuid=head["uuid"])
        with pytest.raises(IcebergConflict):
            guarded("sales.orders", operation, expected_table_uuid=uuid4())
        settings: dict[str, Any] = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": "icebergReserveMerge" if reserve else "icebergFenceMerge",
            "options": {},
            "identifier": ["sales", "orders"],
            "operationId": str(operation),
            "expectedTableUuid": head["uuid"],
            **catalog._write_settings("sales"),
        }
        for key, value in (("apply", False), ("expectedTableUuid", None), ("writeNamespaces", []), ("version", 2)):
            with pytest.raises(QueryError):
                _transport.text_result({**settings, key: value})
        assert catalog.inspect("sales.orders") == head
        state = catalog.inspect_merge_promotion("sales.orders", operation, expected_table_uuid=head["uuid"])
        assert not state.fenced and state.receipt_state == "no_receipt"


def test_unverifiable_fence_response_never_dispatches_an_unscoped_fence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    operation, table = uuid4(), uuid4()
    replies: list[object] = [
        {"operationId": str(uuid4()), "tableUuid": str(table), "status": "fenced", "receipt": None},
        {"operationId": str(operation), "tableUuid": str(table), "status": "already-committed", "receipt": None},
        QueryError("host_failed", "Interrupted"),
    ]
    called: list[str] = []

    def reply(request: Mapping[str, Any]) -> str:
        called.append(request["action"])
        value = replies.pop(0)
        if isinstance(value, Exception):
            raise value
        return json.dumps(value)

    monkeypatch.setattr(_transport, "text_result", reply)
    for _ in range(len(replies)):
        with pytest.raises(CommitUnknown, match=str(operation)):
            catalog.fence_merge("sales.orders", operation, expected_table_uuid=table)
    assert called == ["icebergFenceMerge"] * 3


def test_ambiguous_reservation_response_never_dispatches_a_write_or_fence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    operation, table = uuid4(), uuid4()
    basic = {"operationId": str(operation), "tableUuid": str(table), "status": "reserved", "receipt": None}
    replies: list[object] = [
        {**basic, "tableUuid": str(uuid4())},
        {**basic, "status": "unknown"},
        {**basic, "status": "already-committed"},
        {**basic, "receipt": {"rows": 42}},
        {**basic, "status": "already-committed", "receipt": {"kind": "schema"}},
        QueryError("deadline_exceeded", "Interrupted"),
    ]
    actions: list[str] = []

    def reply(request: Mapping[str, Any]) -> str:
        actions.append(request["action"])
        result = replies.pop(0)
        if isinstance(result, Exception):
            raise result
        return json.dumps(result)

    monkeypatch.setattr(_transport, "text_result", reply)
    for _ in range(len(replies)):
        with pytest.raises(CommitUnknown, match=str(operation)):
            catalog.reserve_merge("sales.orders", operation, expected_table_uuid=table)
    assert actions == ["icebergReserveMerge"] * 6


def test_lookup_is_read_only_for_absence_reservation_fence_and_receipt(tmp_path: Path) -> None:
    from hashlib import sha256

    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    name = "sales.orders"
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.range(2).writeTo("lab.sales.orders").create()
        table = catalog.inspect(name)["uuid"]
        operation = uuid4()

        def files() -> dict[Path, bytes]:
            return {p: sha256(p.read_bytes()).digest() for p in tmp_path.rglob("*") if p.is_file()}

        def check(status: str) -> None:
            before = files()
            lookup = catalog.lookup_merge(name, operation, expected_table_uuid=table)
            assert (lookup.table_uuid, lookup.operation_id, lookup.status) == (table, str(operation), status)
            assert lookup.receipt is None
            assert files() == before

        check("absent")
        before = files()
        assert catalog.lookup_merge(name, operation, expected_table_uuid=uuid4()).status == "conflict"
        with pytest.raises(PermissionError):
            NativeCatalog.local(tmp_path).lookup_merge(name, operation, expected_table_uuid=table)
        assert files() == before
        catalog.reserve_merge(name, operation, expected_table_uuid=table)
        check("reserved")
        catalog.fence_merge(name, operation, expected_table_uuid=table)
        check("fenced")

        other = uuid4()
        spark.range(3).createOrReplaceTempView("incoming")
        spark.sql(
            "MERGE INTO lab.sales.orders t USING incoming s ON t.id=s.id WHEN NOT MATCHED THEN INSERT *",
            commit_id=other,
            expected_table_uuid=table,
        )
        expected = catalog.reconcile(name, other)
        before = files()
        observed = catalog.lookup_merge(name, other, expected_table_uuid=table)
        assert observed.status == "committed" and observed.receipt == expected
        assert files() == before


def test_malformed_lookup_acknowledgements_cannot_mutate_or_fabricate_a_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    operation, table = uuid4(), uuid4()
    base = {"operationId": str(operation), "tableUuid": str(table), "status": "committed", "receipt": None}
    messages = [base, {**base, "status": "already-committed"}, {**base, "status": "absent", "tableUuid": str(uuid4())}]
    actions: list[str] = []

    def fake(request: Mapping[str, Any]) -> str:
        actions.append(request["action"])
        return json.dumps(messages.pop())

    monkeypatch.setattr(_transport, "text_result", fake)
    for _ in range(len(messages)):
        with pytest.raises(CommitUnknown):
            catalog.lookup_merge("sales.orders", operation, expected_table_uuid=table)
    assert actions == ["icebergLookupMerge"] * 3


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("operationId", "00000000-0000-4000-8000-000000000001"),
        ("tableUuid", "00000000-0000-4000-8000-000000000002"),
        ("snapshotId", None),
        ("snapshotId", True),
        ("snapshotId", 0),
        ("snapshotId", 2**63),
        ("rows", -1),
        ("rows", False),
        ("rows", 2**63),
        ("unchanged", "false"),
        ("replayed", 0),
        ("kind", "schema"),
    ],
)
def test_invalid_remote_merge_receipt_leaves_outcome_unknown(
    field: str, value: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    from repark_dotnet.iceberg._dotnet_receipts import _receipt

    operation, table_uuid = str(uuid4()), str(uuid4())
    request = {"action": "icebergRowMutation", "mode": "sqlMerge", "remote": {}, "expectedTableUuid": table_uuid}
    response: dict[str, object] = {
        "kind": "data",
        "operationId": operation,
        "tableUuid": table_uuid,
        "snapshotId": 1,
        "rows": 1,
        "unchanged": False,
        "replayed": False,
    }
    response[field] = value
    requests: list[dict[str, Any]] = []

    def respond(message: dict[str, Any]) -> str:
        requests.append(message)
        return json.dumps(response)

    monkeypatch.setattr(_transport, "text_result", respond)
    with pytest.raises(CommitUnknown):
        _receipt(request, operation)
    assert requests == [request]
