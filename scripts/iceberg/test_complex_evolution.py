"""Complex schema additions and safe nullability changes on isolated synthetic tables."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import (
    Catalog,
    CommitUnknown,
    IcebergConflict,
    NativeCatalog,
    SchemaChange,
    SchemaField,
    SchemaReceipt,
    SchemaStruct,
    SchemaType,
    SnapshotField,
    SnapshotValueType,
)
from repark_dotnet.spark.sql import SparkSession

NAME, TABLE = "ns.complex_evolution", "lab.ns.complex_evolution"
AUDIT: SchemaStruct = {
    "type": "struct",
    "fields": [
        {"name": "status", "type": "string", "required": True},
        {
            "name": "readings",
            "type": {
                "type": "list",
                "element": {"type": "map", "key": "string", "value": {"type": "list", "element": "long"}},
            },
        },
    ],
}
AUDIT_ARROW = pa.struct(
    [
        pa.field("status", pa.string(), nullable=False),
        ("readings", pa.list_(pa.map_(pa.string(), pa.list_(pa.int64())))),
    ]
)


def schema(*, evolved: bool) -> pa.Schema:
    profile = [pa.field("code", pa.int32(), nullable=evolved)]
    item = [pa.field("sku", pa.string(), nullable=False)]
    value = [pa.field("total", pa.int32(), nullable=False)]
    if evolved:
        for fields in (profile, item, value):
            fields.append(pa.field("audit", AUDIT_ARROW))
    fields = [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("profile", pa.struct(profile)),
        pa.field("items", pa.list_(pa.field("element", pa.struct(item), nullable=evolved))),
        pa.field("lookup", pa.map_(pa.string(), pa.field("value", pa.struct(value), nullable=evolved))),
    ]
    if evolved:
        fields.append(pa.field("audit", AUDIT_ARROW))
    return pa.schema(fields)


def batch(*, evolved: bool, appended: bool = False) -> pa.Table:
    audit = {"status": "ok", "readings": [None, [], [("x", [1, None]), ("empty", []), ("null", None)]]}
    if appended:
        rows = [
            {
                "id": 4,
                "profile": {"code": None, "audit": audit},
                "items": [None, {"sku": "new", "audit": audit}],
                "lookup": [("missing", None), ("present", {"total": 7, "audit": audit})],
                "audit": audit,
            },
            {"id": 5, "profile": None, "items": [], "lookup": [], "audit": {"status": "empty", "readings": []}},
        ]
    else:
        rows = [
            {"id": 0, "profile": None, "items": None, "lookup": None},
            {"id": 1, "profile": {"code": 1}, "items": [], "lookup": []},
            {"id": 2, "profile": {"code": 2}, "items": [{"sku": "a"}], "lookup": [("west", {"total": 3})]},
            {
                "id": 3,
                "profile": {"code": 3},
                "items": [{"sku": "b"}, {"sku": "c"}],
                "lookup": [("east", {"total": 4})],
            },
        ]
    return pa.Table.from_pylist(rows, schema=schema(evolved=evolved))


@pytest.fixture
def catalog(tmp_path: Path) -> NativeCatalog:
    lab = Catalog.local(tmp_path, name="lab", write_namespaces=["ns"])
    lab.create_namespace("ns")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", lab)
        spark.createDataFrame(batch(evolved=False)).writeTo(TABLE).using("iceberg").create()
    return lab


def changes() -> list[SchemaChange]:
    result: list[SchemaChange] = [
        {"op": "add", "column": column, "type": AUDIT}
        for column in ("audit", "profile.audit", "items.element.audit", "lookup.value.audit")
    ]
    result.extend(
        {"op": "make_optional", "column": column} for column in ("profile.code", "items.element", "lookup.value")
    )
    return result


def evolve(catalog: NativeCatalog, packet: list[SchemaChange], op: UUID, *, schema_id: int = 0) -> SchemaReceipt:
    info = catalog.inspect(NAME)
    return catalog.evolve_schema(
        NAME,
        packet,
        expected_table_uuid=info["uuid"],
        expected_snapshot_id=catalog.snapshots(NAME)[0]["snapshot_id"],
        expected_schema_id=schema_id,
        commit_id=op,
    )


def all_fields(fields: tuple[SnapshotField, ...]) -> list[tuple[int, bool]]:
    result: list[tuple[int, bool]] = []

    def visit(value: SnapshotValueType) -> None:
        if isinstance(value, str):
            return
        if value["kind"] == "struct":
            result.extend(all_fields(value["fields"]))
        elif value["kind"] == "list":
            result.append((value["element_id"], value["element_required"]))
            visit(value["element_type"])
        else:
            result.extend([(value["key_id"], True), (value["value_id"], value["value_required"])])
            visit(value["key_type"])
            visit(value["value_type"])

    for field in fields:
        result.append((field["field_id"], field["required"]))
        visit(field["type"])
    return result


@pytest.mark.parametrize("readers", [1, 4])
def test_complex_additions_fill_historical_nulls_append_and_replay(catalog: NativeCatalog, readers: int) -> None:
    before = catalog.inspect_snapshot(NAME)
    pin = before["pin"]["snapshot_id"]
    assert pin is not None
    old_fields = all_fields(before["current_schema"]["fields"])
    old_ids = {field_id for field_id, _ in old_fields}
    files, history = catalog.files(NAME), catalog.snapshots(NAME)
    op, packet = uuid4(), changes()
    with Session(batch_size=2, parquet_parallelism=readers) as engine:
        engine.register_catalog("lab", catalog)
        bound = engine.read.iceberg(TABLE)
        receipt = evolve(catalog, packet, op)
        assert (receipt.schema_id, receipt.snapshot_id, receipt.status) == (1, pin, "committed")
        assert catalog.files(NAME) == files and catalog.snapshots(NAME) == history
        current = catalog.inspect_snapshot(NAME)["current_schema"]
        ids = [field_id for field_id, _ in all_fields(current["fields"])]
        assert len(ids) == len(set(ids)) and old_ids <= set(ids)
        assert sorted(set(ids) - old_ids) == list(range(max(old_ids) + 1, max(ids) + 1))
        assert catalog.inspect_snapshot(NAME, snapshot_id=pin)["schema"] == before["schema"]
        assert bound.toArrow().equals(batch(evolved=False))
        assert engine.read.iceberg(TABLE).orderBy("id").toArrow().equals(batch(evolved=True))
        engine.createDataFrame(batch(evolved=True, appended=True)).write.iceberg(
            TABLE, mode="append", expected_snapshot_id=pin, expected_schema_id=1, commit_id=uuid4()
        )
        expected = pa.concat_tables([batch(evolved=True), batch(evolved=True, appended=True)])
        assert engine.read.iceberg(TABLE).orderBy("id").toArrow().equals(expected)
        assert engine.read.iceberg(TABLE, snapshot_id=pin).toArrow().equals(batch(evolved=False))
    # Receipt lookup precedes stale-head checks, including after data and schema commits.
    reopened = Catalog.local(catalog.root, name="lab", write_namespaces=["ns"])
    assert reopened.evolve_schema(
        NAME,
        packet,
        expected_table_uuid=receipt.table_uuid,
        expected_snapshot_id=pin,
        expected_schema_id=0,
        commit_id=op,
    ) == replace(receipt, status="replayed")
    assert reopened.reconcile(NAME, op) == replace(receipt, status="replayed")
    with pytest.raises(IcebergConflict):
        reopened.evolve_schema(
            NAME,
            [{"op": "add", "column": "audit", "type": "long"}],
            expected_table_uuid=receipt.table_uuid,
            expected_snapshot_id=pin,
            expected_schema_id=0,
            commit_id=op,
        )


@pytest.mark.parametrize(
    "descriptor",
    [
        {"type": "struct", "fields": []},
        {"type": "struct", "fields": [{"id": 42, "name": "code", "type": "long"}]},
        {"type": "struct", "fields": [{"name": "code", "type": "long", "required": "true"}]},
        {"type": "struct", "fields": [{"name": "code", "type": "long", "initial-default": 9}]},
        {"type": "list", "element-id": 42, "element": "long"},
        {"type": "map", "key": "string", "value": "long", "key-required": False},
        {"type": "map", "key": {"type": "list", "element": "string"}, "value": "long"},
    ],
)
def test_invalid_complex_packets_leave_no_files_or_receipts(catalog: NativeCatalog, descriptor: SchemaType) -> None:
    before = catalog.inspect_snapshot(NAME)
    metadata_files = set(catalog.root.rglob("*.metadata.json"))
    op = uuid4()
    with pytest.raises(ValueError):
        evolve(
            catalog,
            [{"op": "add", "column": "good", "type": AUDIT}, {"op": "add", "column": "bad", "type": descriptor}],
            op,
        )
    assert catalog.inspect_snapshot(NAME) == before
    assert set(catalog.root.rglob("*.metadata.json")) == metadata_files
    with pytest.raises(CommitUnknown):
        catalog.reconcile(NAME, op)


def test_nullability_relaxation_is_one_way_and_preserves_noop_receipts(catalog: NativeCatalog) -> None:
    before = set(catalog.root.rglob("*.metadata.json"))
    for packet in (
        [{"op": "make_optional", "column": "lookup.key"}],
        [{"op": "make_required", "column": "profile"}],
        [{"op": "make_optional", "column": "profile.code"}, {"op": "drop", "column": "profile"}],
    ):
        with pytest.raises(ValueError):
            evolve(catalog, packet, uuid4())  # type: ignore[arg-type]
    assert set(catalog.root.rglob("*.metadata.json")) == before
    first = evolve(catalog, [{"op": "make_optional", "column": "profile.code"}], uuid4())
    op = uuid4()
    noop = evolve(catalog, [{"op": "make_optional", "column": "profile.code"}], op, schema_id=first.schema_id)
    assert noop.status == "unchanged" and noop.schema_id == first.schema_id
    assert catalog.reconcile(NAME, op) == noop


def test_complex_descriptor_replay_normalizes_defaults_and_object_order(catalog: NativeCatalog) -> None:
    first: SchemaType = {
        "type": "list",
        "element": {"type": "struct", "fields": [{"name": "code", "type": "decimal( 9 , 2 )"}]},
    }
    normalized_fields: list[SchemaField] = [{"required": False, "type": "decimal(9,2)", "name": "code"}]
    second: SchemaType = {
        "element": {"fields": normalized_fields, "type": "struct"},
        "element-required": False,
        "type": "list",
    }
    op = uuid4()
    receipt = evolve(catalog, [{"op": "add", "column": "extra", "type": first}], op)
    assert evolve(catalog, [{"op": "add", "column": "extra", "type": json.dumps(second, indent=2)}], op) == replace(
        receipt, status="replayed"
    )
    with pytest.raises(IcebergConflict):
        evolve(catalog, [{"op": "add", "column": "extra", "type": first}], uuid4())


def test_required_child_of_new_optional_subtree_is_checked_when_present(catalog: NativeCatalog) -> None:
    receipt = evolve(catalog, changes(), uuid4())
    invalid = pa.Table.from_pylist(
        [{"id": 10, "profile": None, "items": [], "lookup": [], "audit": {"status": None, "readings": []}}],
        schema=schema(evolved=True),
    )
    with Session() as engine:
        engine.register_catalog("lab", catalog)
        with pytest.raises((ValueError, QueryError), match="[Rr]equired|[Nn]ull"):
            engine.createDataFrame(invalid).write.iceberg(
                TABLE,
                mode="append",
                expected_snapshot_id=receipt.snapshot_id,
                expected_schema_id=receipt.schema_id,
                commit_id=uuid4(),
            )
    assert len(catalog.snapshots(NAME)) == 1
