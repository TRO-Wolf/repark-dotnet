"""Metadata-only nested evolution on isolated local Iceberg v2 tables."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from _nested_evolution import CHANGES, NAME, TABLE, batch
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog, CommitUnknown, IcebergConflict, NativeCatalog, SchemaChange, SchemaReceipt
from repark_dotnet.spark.sql import SparkSession


@pytest.fixture
def catalog(tmp_path: Path) -> NativeCatalog:
    lab = Catalog.local(tmp_path, name="lab", write_namespaces=["ns"])
    lab.create_namespace("ns")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", lab)
        spark.createDataFrame(batch(0, 12, evolved=False)).writeTo(TABLE).using("iceberg").create()
    return lab


def evolve(catalog: NativeCatalog, pin: int, changes: list[SchemaChange], op: UUID) -> SchemaReceipt:
    return catalog.evolve_schema(
        NAME,
        changes,
        expected_table_uuid=catalog.inspect(NAME)["uuid"],
        expected_snapshot_id=pin,
        expected_schema_id=0,
        commit_id=op,
    )


def test_nested_changes_keep_field_identity_and_historical_values(catalog: NativeCatalog) -> None:
    pin = catalog.inspect(NAME)["snapshot_id"]
    assert pin is not None
    before = catalog.inspect_snapshot(NAME)["schema"]
    files, history = catalog.files(NAME), catalog.snapshots(NAME)
    op = uuid4()
    with Session(batch_size=3, parquet_parallelism=4) as engine:
        engine.register_catalog("lab", catalog)
        pinned = engine.read.iceberg(TABLE)
        receipt = evolve(catalog, pin, CHANGES, op)
        assert (receipt.status, receipt.schema_id, receipt.snapshot_id) == ("committed", 1, pin)
        assert catalog.files(NAME) == files and catalog.snapshots(NAME) == history
        assert catalog.inspect_snapshot(NAME, snapshot_id=pin)["schema"] == before
        fields = catalog.inspect_snapshot(NAME)["current_schema"]["fields"]
        assert [f["field_id"] for f in fields] == [1, 2, 5, 9, 15]
        buyer, items, lookup, counts = [f["type"] for f in fields[1:]]
        assert not isinstance(buyer, str) and buyer["kind"] == "struct"
        assert [f["field_id"] for f in buyer["fields"]] == [3, 18]
        assert not isinstance(items, str) and items["kind"] == "list" and items["element_id"] == 6
        item = items["element_type"]
        assert not isinstance(item, str) and item["kind"] == "struct"
        assert [f["field_id"] for f in item["fields"]] == [8, 19, 7]
        assert not isinstance(lookup, str) and lookup["kind"] == "map"
        assert (lookup["key_id"], lookup["value_id"]) == (10, 11)
        entry = lookup["value_type"]
        assert not isinstance(entry, str) and entry["kind"] == "struct"
        assert [f["field_id"] for f in entry["fields"]] == [13, 12]
        scores = entry["fields"][0]["type"]
        assert not isinstance(scores, str) and scores["kind"] == "list" and scores["element_id"] == 14
        assert not isinstance(counts, str) and counts["kind"] == "map" and counts["value_id"] == 17
        assert pinned.toArrow().equals(batch(0, 12, evolved=False))
        assert engine.read.iceberg(TABLE).toArrow().equals(batch(0, 12, evolved=True))
        engine.createDataFrame(batch(12, 16, evolved=True)).write.iceberg(
            TABLE, mode="append", expected_snapshot_id=pin, expected_schema_id=1, commit_id=uuid4()
        )
        assert engine.read.iceberg(TABLE).orderBy("id").toArrow().equals(batch(0, 16, evolved=True))
        assert engine.read.iceberg(TABLE, snapshot_id=pin).toArrow().equals(batch(0, 12, evolved=False))
        assert evolve(catalog, pin, CHANGES, op).status == "replayed"
        assert catalog.reconcile(NAME, op) == replace(receipt, status="replayed")
        with pytest.raises(IcebergConflict):
            evolve(catalog, pin, CHANGES[:-1], op)
        assert len(catalog.snapshots(NAME)) == 2


def test_invalid_nested_packets_leave_no_revision_or_receipt(catalog: NativeCatalog, tmp_path: Path) -> None:
    pin = catalog.inspect(NAME)["snapshot_id"]
    assert pin is not None
    original = set(tmp_path.rglob("*.metadata.json"))
    invalid: list[SchemaChange] = [
        {"op": "drop", "column": "lookup.key"},
        {"op": "promote", "column": "counts.key", "type": "long"},
        {"op": "drop", "column": "items.element"},
        {"op": "rename", "column": "items.element.sku", "to": "qty"},
        {"op": "move_before", "column": "lookup.value.label", "relative_to": "customer.code"},
        {"op": "add", "column": "items.extra", "type": "string"},
        {"op": "promote", "column": "lookup.value.scores.element", "type": "string"},
    ]
    for bad in invalid:
        op = uuid4()
        with pytest.raises(ValueError):
            evolve(catalog, pin, [{"op": "add", "column": "customer.extra", "type": "string"}, bad], op)
        with pytest.raises(CommitUnknown):
            catalog.reconcile(NAME, op)
    assert set(tmp_path.rglob("*.metadata.json")) == original
    assert catalog.inspect(NAME)["schema_id"] == 0
    assert evolve(catalog, pin, [{"op": "move_first", "column": "customer.code"}], uuid4()).status == "unchanged"
    assert set(tmp_path.rglob("*.metadata.json")) == original


def test_concurrent_nested_edits_publish_one_revision(catalog: NativeCatalog) -> None:
    pin = catalog.inspect(NAME)["snapshot_id"]
    assert pin is not None

    def attempt(name: str) -> str:
        try:
            return evolve(
                catalog, pin, [{"op": "add", "column": f"items.element.{name}", "type": "long"}], uuid4()
            ).status
        except IcebergConflict:
            return "conflict"

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(attempt, ["left", "right"])) == ["committed", "conflict"]
    assert catalog.inspect(NAME)["schema_id"] == 1
    assert len(catalog.snapshots(NAME)) == 1
    with Session() as engine:
        engine.register_catalog("lab", catalog)
        items = engine.read.iceberg(TABLE).toArrow().schema.field("items").type.value_type
        assert items.names in (["qty", "sku", "left"], ["qty", "sku", "right"])


def test_nested_change_limit_preserves_all_sibling_scopes(tmp_path: Path) -> None:
    lab = Catalog.local(tmp_path, name="lab", write_namespaces=["ns"])
    lab.create_namespace("ns")
    child = pa.struct([("code", pa.int32()), ("retired", pa.string())])
    names = [f"group_{i}" for i in range(256)]
    created = lab.create_table(NAME, schema=pa.schema([(name, child) for name in names]))
    changes: list[SchemaChange] = []
    for name in names:
        changes.extend(
            [
                {"op": "rename", "column": f"{name}.code", "to": "number"},
                {"op": "promote", "column": f"{name}.code", "type": "long"},
                {"op": "drop", "column": f"{name}.retired"},
                {"op": "add", "column": f"{name}.extra", "type": "string"},
            ]
        )

    def commit(packet: list[SchemaChange]) -> SchemaReceipt:
        return lab.evolve_schema(
            NAME,
            packet,
            expected_table_uuid=created.table_uuid,
            expected_snapshot_id=None,
            expected_schema_id=0,
            commit_id=uuid4(),
        )

    with pytest.raises(ValueError, match="1024"):
        commit([*changes, {"op": "add", "column": "overflow", "type": "string"}])
    assert lab.inspect(NAME)["schema_id"] == 0
    assert commit(changes).schema_id == 1
    fields = lab.inspect_snapshot(NAME)["current_schema"]["fields"]
    assert len(fields) == len(names)
    for index, field in enumerate(fields):
        assert field["field_id"] == index * 3 + 1
        value = field["type"]
        assert not isinstance(value, str) and value["kind"] == "struct"
        number, extra = value["fields"]
        assert (number["field_id"], number["name"], number["type"]) == (index * 3 + 2, "number", "long")
        assert (extra["field_id"], extra["name"], extra["type"]) == (769 + index, "extra", "string")
    assert not lab.snapshots(NAME) and not list(tmp_path.rglob("*.parquet"))
