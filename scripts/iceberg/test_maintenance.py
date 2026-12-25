"""Conditional maintenance contracts against a disposable native SQLite Iceberg catalog."""

from __future__ import annotations

import sqlite3
from collections import Counter
from collections.abc import Iterator
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from typing import Any, TypedDict
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from repark_dotnet import Session, _transport
from repark_dotnet.iceberg import (
    CommitUnknown,
    IcebergConflict,
    IcebergFileInfo,
    NativeCatalog,
    SchemaChange,
    SchemaReceipt,
)

NAME = "lab.events"
SCHEMA = pa.schema(
    [("id", pa.int32()), ("rate", pa.float32()), ("amount", pa.decimal128(6, 2)), ("label", pa.string())]
)


class _MaintenanceBase(TypedDict):
    expected_table_uuid: str
    expected_snapshot_id: int | None
    expected_schema_id: int
    commit_id: UUID


def rows(*values: tuple[int, str | None]) -> pa.Table:
    return pa.Table.from_pylist(
        [{"id": n, "rate": n / 4, "amount": Decimal(n).scaleb(-2), "label": value} for n, value in values],
        schema=SCHEMA,
    )


def append(catalog: NativeCatalog, data: pa.Table) -> None:
    with Session() as session:
        session.register_catalog("local", catalog)
        session.createDataFrame(data).write.iceberg(
            "local." + NAME,
            mode="append",
            expected_snapshot_id=catalog.inspect(NAME)["snapshot_id"],
            commit_id=uuid4(),
        )


def read(catalog: NativeCatalog, snapshot_id: int | None = None) -> pa.Table:
    with Session() as session:
        session.register_catalog("local", catalog)
        return session.read.iceberg("local." + NAME, snapshot_id=snapshot_id, reader="native").toArrow()


def metadata_location(catalog: NativeCatalog) -> str:
    """Observe the authoritative pointer without bypassing native file/schema inspection."""
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as database:
        row = database.execute(
            "SELECT metadata_location FROM iceberg_tables WHERE catalog_name=? AND table_namespace=? AND table_name=?",
            (catalog.name, "lab", "events"),
        ).fetchone()
    assert row is not None and isinstance(row[0], str)
    return row[0]


@pytest.fixture
def lab(tmp_path: Path) -> Iterator[NativeCatalog]:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    catalog.create_table(NAME, schema=SCHEMA)
    append(catalog, rows((1, "α"), (2, None)))
    append(catalog, rows((3, "γ"), (3, "γ")))
    yield catalog


def expected(catalog: NativeCatalog, commit_id: UUID | None = None) -> _MaintenanceBase:
    info = catalog.inspect(NAME)
    return {
        "expected_table_uuid": info["uuid"],
        "expected_snapshot_id": info["snapshot_id"],
        "expected_schema_id": info["schema_id"],
        "commit_id": commit_id or uuid4(),
    }


def files(catalog: NativeCatalog, snapshot_id: int | None = None) -> dict[str, IcebergFileInfo]:
    result = catalog.files(NAME, snapshot_id=snapshot_id)
    assert all(file["content"] == 0 and file["file_format"] == "PARQUET" for file in result)
    return {file["file_path"]: file for file in result}


def test_evolve_schema_preserves_ids_types_history_and_name_reuse(lab: NativeCatalog) -> None:
    original = lab.inspect(NAME)
    pinned = original["snapshot_id"]
    assert pinned is not None
    original_fields = lab.inspect_snapshot(NAME)["current_schema"]["fields"]
    original_ids = {field["name"]: field["field_id"] for field in original_fields}
    original_files = set(files(lab))
    changes: list[SchemaChange] = [
        {"op": "rename", "column": "label", "to": "note"},
        {"op": "move_first", "column": "label"},
        {"op": "promote", "column": "id", "type": "long"},
        {"op": "promote", "column": "rate", "type": "double"},
        {"op": "promote", "column": "amount", "type": "decimal(10,2)"},
        {"op": "add", "column": "status", "type": "string"},
        {"op": "move_after", "column": "status", "relative_to": "label"},
    ]
    base = expected(lab)
    receipt = lab.evolve_schema(NAME, changes, **base)
    assert receipt.status == "committed"
    assert receipt.schema_id != base["expected_schema_id"]
    assert receipt.snapshot_id == pinned
    assert lab.inspect(NAME)["history"] == original["history"]
    assert set(files(lab)) == original_files
    fields = lab.inspect_snapshot(NAME)["current_schema"]["fields"]
    assert [field["name"] for field in fields] == ["note", "status", "id", "rate", "amount"]
    assert [field["field_id"] for field in fields[2:]] == [original_ids[n] for n in ("id", "rate", "amount")]
    assert fields[0]["field_id"] == original_ids["label"]
    assert fields[1]["field_id"] > max(original_ids.values())
    assert [field["type"] for field in fields[2:]] == ["long", "double", "decimal(10,2)"]
    arrow = read(lab).sort_by("id")
    assert arrow.schema.field("id").type == pa.int64()
    assert arrow.schema.field("rate").type == pa.float64()
    assert arrow.schema.field("amount").type == pa.decimal128(10, 2)
    assert arrow["amount"].to_pylist() == [Decimal("0.01"), Decimal("0.02"), Decimal("0.03"), Decimal("0.03")]
    assert arrow["note"].to_pylist() == ["α", None, "γ", "γ"]
    assert arrow["status"].null_count == 4
    assert read(lab, pinned).schema.names == SCHEMA.names
    drop_add: list[SchemaChange] = [
        {"op": "drop", "column": "note"},
        {"op": "add", "column": "note", "type": "string"},
    ]
    lab.evolve_schema(NAME, drop_add, **expected(lab))
    reused = lab.inspect_snapshot(NAME)["current_schema"]["fields"]
    assert next(field["field_id"] for field in reused if field["name"] == "note") > fields[1]["field_id"]
    assert read(lab)["note"].null_count == 4
    recovered = lab.reconcile(NAME, base["commit_id"])
    assert isinstance(recovered, SchemaReceipt) and recovered.schema_id == receipt.schema_id
    assert lab.evolve_schema(NAME, changes, **base).status == "replayed"
    with pytest.raises(IcebergConflict, match="different (operation|intent)"):
        lab.evolve_schema(NAME, drop_add, **base)


@pytest.mark.parametrize("column,new_type", [("amount", "decimal(9,3)"), ("id", "string")])
def test_schema_change_rejects_unqualified_promotions_atomically(
    lab: NativeCatalog, column: str, new_type: str
) -> None:
    base = expected(lab)
    bad: list[SchemaChange] = [
        {"op": "add", "column": "extra", "type": "string"},
        {"op": "promote", "column": column, "type": new_type},
    ]
    version = metadata_location(lab)
    with pytest.raises(ValueError, match="Unsupported Iceberg promotion"):
        lab.evolve_schema(NAME, bad, **base)
    assert metadata_location(lab) == version
    with pytest.raises(CommitUnknown, match="No matching Iceberg receipt"):
        lab.reconcile(NAME, base["commit_id"])


def test_schema_noop_and_lost_response(lab: NativeCatalog, monkeypatch: pytest.MonkeyPatch) -> None:
    base = expected(lab)
    location = metadata_location(lab)
    unchanged = lab.evolve_schema(NAME, [{"op": "move_first", "column": "id"}], **base)
    assert unchanged.status == "unchanged"
    assert lab.reconcile(NAME, base["commit_id"]) == unchanged
    assert metadata_location(lab) == location
    base = expected(lab)
    original = _transport.text_result

    def lose_response(request: dict[str, Any], **kwargs: Any) -> str:
        reply = original(request, **kwargs)
        if request["action"] == "icebergEvolve":
            raise TimeoutError("discard the committed acknowledgement")
        return reply

    change: list[SchemaChange] = [{"op": "rename", "column": "label", "to": "note"}]
    with monkeypatch.context() as patch:
        patch.setattr(_transport, "text_result", lose_response)
        with pytest.raises(CommitUnknown):
            lab.evolve_schema(NAME, change, **base)
    visible = lab.inspect_snapshot(NAME)["current_schema"]
    recovered = lab.reconcile(NAME, base["commit_id"])
    assert isinstance(recovered, SchemaReceipt) and recovered.schema_id == visible["schema_id"]
    assert lab.evolve_schema(NAME, change, **base).status == "replayed"


def test_compaction_rewrites_only_small_files_and_preserves_duplicate_rows(lab: NativeCatalog) -> None:
    small = files(lab)
    append(lab, rows(*[(100 + n, str(uuid4())) for n in range(200)]))
    original = lab.inspect(NAME)
    snapshot = original["snapshot_id"]
    assert snapshot is not None
    original_files = set(files(lab))
    large = original_files - set(small)
    base = expected(lab)
    threshold = max(file["file_size_in_bytes"] for file in small.values())
    before = read(lab)
    receipt = lab.compact(NAME, small_file_bytes=threshold, **base)
    assert (receipt.status, receipt.input_files, receipt.output_files, receipt.rows) == ("committed", 2, 1, 4)
    fresh = lab.inspect_snapshot(NAME)
    tip = fresh["snapshot"]
    assert tip is not None
    assert tip["operation"] == "replace"
    assert tip["parent_snapshot_id"] == snapshot
    assert set(files(lab)) & original_files == large
    assert len(files(lab)) == 2
    assert read(lab, snapshot).equals(before)
    assert Counter(map(tuple, (row.values() for row in read(lab).to_pylist()))) == Counter(
        map(tuple, (row.values() for row in before.to_pylist()))
    )
    assert lab.reconcile(NAME, base["commit_id"]).snapshot_id == receipt.snapshot_id
    assert lab.compact(NAME, small_file_bytes=threshold, **base).status == "replayed"
    assert lab.compact(NAME, small_file_bytes=1, **expected(lab)).status == "unchanged"


def test_compaction_rejects_limits_before_a_commit(lab: NativeCatalog) -> None:
    paths = set(files(lab))
    location = metadata_location(lab)
    with pytest.raises(ValueError, match="max_input_bytes or max_rows"):
        lab.compact(NAME, small_file_bytes=8192, max_rows=3, **expected(lab))
    with pytest.raises(ValueError, match="max_decoded_bytes"):
        lab.compact(NAME, small_file_bytes=8192, max_decoded_bytes=1, **expected(lab))
    assert metadata_location(lab) == location
    assert set(files(lab)) == paths


@pytest.mark.parametrize("mode", ["schema", "compact"])
def test_maintenance_loses_to_concurrent_append(lab: NativeCatalog, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    paths = set(files(lab))
    original = _transport.text_result

    def append_before_maintenance(request: dict[str, Any], **kwargs: Any) -> str:
        if request["action"] in {"icebergEvolve", "icebergCompact"}:
            with monkeypatch.context() as patch:
                patch.setattr(_transport, "text_result", original)
                append(lab, rows((4, "winner")))
                return original(request, **kwargs)
        return original(request, **kwargs)

    base = expected(lab)
    monkeypatch.setattr(_transport, "text_result", append_before_maintenance)
    with pytest.raises(IcebergConflict, match="changed|expected base"):
        if mode == "schema":
            lab.evolve_schema(NAME, [{"op": "rename", "column": "label", "to": "note"}], **base)
        else:
            lab.compact(NAME, small_file_bytes=8192, **base)
    tip = lab.inspect_snapshot(NAME)["snapshot"]
    assert tip is not None and tip["operation"] == "append"
    assert set(files(lab)) > paths
    assert read(lab).num_rows == 5
    assert lab.inspect(NAME)["schema_id"] == base["expected_schema_id"]
    with pytest.raises(CommitUnknown, match="No matching"):
        lab.reconcile(NAME, base["commit_id"])


def test_compaction_lost_response_reconciles_after_later_append(
    lab: NativeCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    base = expected(lab)
    original = _transport.text_result

    def lose_response(request: dict[str, Any], **kwargs: Any) -> str:
        reply = original(request, **kwargs)
        if request["action"] == "icebergCompact":
            raise TimeoutError("discard the committed acknowledgement")
        return reply

    with monkeypatch.context() as patch:
        patch.setattr(_transport, "text_result", lose_response)
        with pytest.raises(CommitUnknown):
            lab.compact(NAME, small_file_bytes=8192, **base)
    rewrite = lab.inspect(NAME)["snapshot_id"]
    assert rewrite is not None
    append(lab, rows((4, "later")))
    assert lab.reconcile(NAME, base["commit_id"]).snapshot_id == rewrite
    assert lab.compact(NAME, small_file_bytes=8192, **base).status == "replayed"
    assert len(lab.snapshots(NAME)) == 4
    assert len(files(lab)) == 2
    assert read(lab).num_rows == 5
