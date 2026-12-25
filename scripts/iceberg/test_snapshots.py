"""Read-only native snapshot introspection against isolated Iceberg v2 metadata."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from typing import Any, NoReturn, TypedDict, cast

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, _transport
from repark_dotnet.iceberg import NativeCatalog, SnapshotInspection, SnapshotSchema

NAME = "lab.events"
_Lab = tuple[NativeCatalog, Path]


class _Selectors(TypedDict, total=False):
    snapshot_id: int | None
    ref: str | None
    as_of_ms: int | None


@pytest.fixture
def lab(tmp_path: Path) -> _Lab:
    # Base the metadata on the independently serialized Java export. Deliberately omit
    # every manifest and data file, so any accidental data scan fails immediately.
    fixture = Path(__file__).resolve().parents[2] / "tests/fixtures/iceberg/v2-deletes/metadata/v3.metadata.json"
    metadata = json.loads(fixture.read_bytes())
    root = tmp_path / "warehouse"
    root.mkdir()
    path = root / "inspection.metadata.json"
    metadata["location"] = root.as_uri()
    metadata["last-sequence-number"] = 3
    metadata["last-updated-ms"] = 400
    metadata["metadata-log"] = []
    metadata["current-schema-id"] = 1
    metadata["schemas"][0]["fields"][1]["name"] = "label"
    current = deepcopy(metadata["schemas"][0])
    current["schema-id"] = 1
    current["fields"][1]["name"] = "renamed"
    metadata["schemas"].append(current)
    metadata["snapshots"] = [
        {
            "snapshot-id": i,
            "sequence-number": i,
            "timestamp-ms": i * 100,
            **({"parent-snapshot-id": 1} if i > 1 else {}),
            "schema-id": 0,
            "manifest-list": (root / f"missing-{i}.avro").as_uri(),
            "summary": {"operation": "append", "total-records": str(i)},
        }
        for i in (1, 2, 3)
    ]
    metadata["snapshot-log"] = [{"snapshot-id": i, "timestamp-ms": 100 * i} for i in (1, 2)]
    metadata["current-snapshot-id"] = 2
    metadata["refs"] = {
        "main": {"snapshot-id": 2, "type": "branch"},
        "original": {"snapshot-id": 1, "type": "tag", "max-ref-age-ms": 1000},
        "audit": {"snapshot-id": 3, "type": "branch", "min-snapshots-to-keep": 2},
    }
    path.write_text(json.dumps(metadata))
    with closing(sqlite3.connect(tmp_path / "catalog.db")) as db, db:
        db.execute("CREATE TABLE iceberg_tables(catalog_name,table_namespace,table_name,metadata_location)")
        db.execute("INSERT INTO iceberg_tables VALUES ('repark','lab','events',?)", (path.as_uri(),))
    return NativeCatalog.local(tmp_path), path


def test_history_includes_branch_snapshots_current_lineage_and_normalized_refs(lab: _Lab) -> None:
    catalog, _ = lab
    rows = catalog.snapshots(NAME)
    assert [row["snapshot_id"] for row in rows] == [1, 2, 3]
    assert [row["is_current"] for row in rows] == [False, True, False]
    assert [row["is_current_ancestor"] for row in rows] == [True, True, False]
    assert [row["parent_snapshot_id"] for row in rows] == [None, 1, 1]
    assert [row["parent_retained"] for row in rows] == [None, True, True]
    assert all(row["lineage_complete"] and row["schema_available"] for row in rows)
    assert [[ref["name"] for ref in row["refs"]] for row in rows] == [["original"], ["main"], ["audit"]]
    assert rows[0]["refs"][0]["type"] == "tag"
    assert rows[0]["refs"][0]["max_ref_age_ms"] == 1000
    assert rows[2]["refs"][0]["min_snapshots_to_keep"] == 2
    assert len(catalog.inspect(NAME)["history"]) == 2 and len(rows) == 3
    assert rows[0]["operation"] == "append"
    assert rows[0]["summary"]["total-records"] == 1
    rows[0]["summary"]["total-records"] = -999
    rows[0]["refs"][0]["name"] = "changed"
    assert catalog.snapshots(NAME)[0]["summary"]["total-records"] == 1
    assert catalog.snapshots(NAME)[0]["refs"][0]["name"] == "original"


def test_selection_pins_historical_and_current_schema_after_schema_only_evolution(lab: _Lab) -> None:
    catalog, _ = lab
    current = catalog.inspect_snapshot(NAME)
    explicit = catalog.inspect_snapshot(NAME, snapshot_id=2)
    assert current["pin"]["snapshot_id"] == explicit["pin"]["snapshot_id"] == 2
    assert current["pin"]["schema_id"] == 1 and explicit["pin"]["schema_id"] == 0
    assert current["schema_source"] == "current" and not current["explicit"]
    assert explicit["schema_source"] == "snapshot" and explicit["explicit"]
    assert explicit["current_schema"] == current["schema"]
    assert [field["name"] for field in current["schema"]["fields"]] == ["id", "renamed"]
    assert [field["name"] for field in explicit["schema"]["fields"]] == ["id", "label"]
    assert explicit["ancestors"] == (1,)
    branch = catalog.inspect_snapshot(NAME, ref="audit")
    assert branch["pin"]["snapshot_id"] == 3 and branch["selector"] == "ref"
    assert branch["ancestors"] == (1,)
    # Spark branch reads use the current schema. Tags use the pinned snapshot's schema.
    assert catalog.inspect_snapshot(NAME, ref="main")["pin"] == current["pin"]
    assert catalog.inspect_snapshot(NAME, ref="original")["schema"] == explicit["schema"]
    assert catalog.inspect_snapshot(NAME, as_of_ms=100)["pin"]["snapshot_id"] == 1
    assert catalog.inspect_snapshot(NAME, as_of_ms=999)["pin"]["snapshot_id"] == 2
    assert catalog.inspect_snapshot(NAME, as_of_ms=200)["selector"] == "as_of_ms"


def test_empty_table_inspection_has_a_schema_but_no_snapshot(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    catalog.create_table(NAME, schema=pa.schema([("id", pa.int64())]))
    assert catalog.snapshots(NAME) == ()
    result = catalog.inspect_snapshot(NAME)
    assert result["pin"]["snapshot_id"] is None
    assert result["snapshot"] is None and result["ancestors"] == () and result["lineage_complete"]
    assert result["schema"] == result["current_schema"]
    assert result["schema"]["schema_id"] == catalog.inspect(NAME)["schema_id"]
    selectors: tuple[_Selectors, ...] = ({"ref": "main"}, {"snapshot_id": 1}, {"as_of_ms": 0})
    for arguments in selectors:
        with pytest.raises(QueryError, match="snapshot|history"):
            catalog.inspect_snapshot(NAME, **arguments)


def test_inspection_is_read_only_and_omits_storage_paths_secrets_docs_and_defaults(lab: _Lab) -> None:
    catalog, path = lab
    secret = "s3://secret-bucket/private?token=private-token"
    metadata = json.loads(path.read_bytes())
    for snapshot in metadata["snapshots"]:
        snapshot["summary"].update({"total-records": "7", "custom.token": secret, "source-path": secret})
    for schema in metadata["schemas"]:
        for field in schema["fields"]:
            field.update({"doc": secret, "initial-default": secret, "write-default": secret})
    metadata["properties"] = {"s3.secret-access-key": secret}
    path.write_text(json.dumps(metadata))
    before = path.read_bytes()
    history = catalog.snapshots(NAME)
    result: SnapshotInspection = catalog.inspect_snapshot(NAME)
    serialized = json.dumps({"history": history, "inspection": result})
    assert secret not in serialized and path.as_uri() not in serialized
    assert "manifest" not in serialized and "properties" not in serialized
    assert "doc" not in serialized and "default" not in serialized
    assert history[-1]["summary"] == {"total-records": 7}
    assert before == path.read_bytes()
    # A diagnostic view of a default never enables that unsupported default on the data path.
    with pytest.raises(QueryError, match="defaults"):
        catalog.files(NAME)


def test_expired_parents_truncate_valid_lineage_and_expired_asof_does_not_fall_back(lab: _Lab) -> None:
    catalog, path = lab
    metadata = json.loads(path.read_bytes())
    del metadata["snapshots"][0]
    del metadata["refs"]["original"]
    path.write_text(json.dumps(metadata))
    history = catalog.snapshots(NAME)
    assert len(history) == 2
    assert all(row["parent_snapshot_id"] == 1 and row["parent_retained"] is False for row in history)
    assert not any(row["lineage_complete"] for row in history)
    assert catalog.inspect_snapshot(NAME)["ancestors"] == ()
    assert not catalog.inspect_snapshot(NAME)["lineage_complete"]
    with pytest.raises(QueryError, match="expired"):
        catalog.inspect_snapshot(NAME, as_of_ms=100)


def test_missing_recorded_schema_fails_explicit_selection_but_absent_schema_id_follows_pyiceberg(lab: _Lab) -> None:
    catalog, path = lab
    metadata = json.loads(path.read_bytes())
    del metadata["schemas"][0]
    path.write_text(json.dumps(metadata))
    assert not any(row["schema_available"] for row in catalog.snapshots(NAME))
    assert catalog.inspect_snapshot(NAME)["schema"]["schema_id"] == 1
    with pytest.raises(QueryError, match="Historical.*schema is unavailable"):
        catalog.inspect_snapshot(NAME, snapshot_id=2)
    for snapshot in metadata["snapshots"]:
        del snapshot["schema-id"]
    path.write_text(json.dumps(metadata))
    result = catalog.inspect_snapshot(NAME, snapshot_id=2)
    assert result["schema_source"] == "current_fallback"
    assert result["schema"] == result["current_schema"]


@pytest.mark.parametrize(
    "arguments",
    [
        {"snapshot_id": 1, "ref": "main"},
        {"snapshot_id": True},
        {"snapshot_id": 0},
        {"snapshot_id": -(2**63)},
        {"snapshot_id": 2**63},
        {"snapshot_id": "1"},
        {"ref": ""},
        {"ref": False},
        {"as_of_ms": True},
        {"as_of_ms": 1.2},
        {"as_of_ms": 2**63},
    ],
)
def test_invalid_selectors_fail_before_catalog_access(
    lab: _Lab, monkeypatch: pytest.MonkeyPatch, arguments: dict[str, object]
) -> None:
    catalog, _ = lab

    def forbidden(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("Invalid selector loaded catalog metadata")

    monkeypatch.setattr(_transport, "text_result", forbidden)
    with pytest.raises(ValueError):
        catalog.inspect_snapshot(NAME, **cast(_Selectors, arguments))


@pytest.mark.parametrize("selector", ["id", "ref", "time"])
def test_unknown_selectors_are_safe(lab: _Lab, selector: str) -> None:
    catalog, _ = lab
    arguments = {"id": {"snapshot_id": 2**63 - 1}, "ref": {"ref": "secret://token"}, "time": {"as_of_ms": -1}}[selector]
    with pytest.raises(QueryError) as error:
        catalog.inspect_snapshot(NAME, **cast(_Selectors, arguments))
    assert "secret" not in str(error.value)


@pytest.mark.parametrize(
    "mode",
    [
        "self-cycle",
        "cycle",
        "duplicate",
        "current",
        "schema",
        "duplicate-schema",
        "ref",
        "timestamp",
        "sequence",
        "parent",
        "log",
        "summary",
    ],
)
def test_malformed_metadata_fails_safely(lab: _Lab, mode: str) -> None:

    catalog, path = lab
    metadata = json.loads(path.read_bytes())
    snapshots = metadata["snapshots"]
    if mode == "self-cycle":
        snapshots[-1]["parent-snapshot-id"] = 3
    elif mode == "cycle":
        snapshots[0]["parent-snapshot-id"] = 2
    elif mode == "duplicate":
        snapshots.append(snapshots[0])
    elif mode == "current":
        metadata["current-snapshot-id"] = 2**63 - 1
    elif mode == "schema":
        metadata["current-schema-id"] = 999
    elif mode == "duplicate-schema":
        metadata["schemas"].append(metadata["schemas"][0])
    elif mode == "ref":
        metadata["refs"]["bad"] = {"snapshot-id": 2**63 - 1, "type": "tag"}
    elif mode in ("timestamp", "sequence", "parent"):
        field = {"timestamp": "timestamp-ms", "sequence": "sequence-number", "parent": "parent-snapshot-id"}[mode]
        snapshots[0][field] = "s3://secret/token"
    elif mode == "log":
        metadata["snapshot-log"][0]["snapshot-id"] = True
    elif mode == "summary":
        snapshots[0]["summary"]["total-records"] = "s3://secret/token"
    path.write_text(json.dumps(metadata))
    with pytest.raises(QueryError) as error:
        catalog.snapshots(NAME)
    assert "s3://" not in str(error.value)


def test_nested_schema_normalization_keeps_ids_but_no_custom_text(lab: _Lab) -> None:
    catalog, path = lab
    metadata = json.loads(path.read_bytes())
    metadata["last-column-id"] = 7

    def field(number: int, name: str, kind: object) -> dict[str, Any]:
        return {"id": number, "name": name, "required": False, "type": kind, "doc": "private-path"}

    metadata["schemas"][1]["fields"] = [
        field(1, "obj", {"type": "struct", "fields": [field(2, "value", "long")]}),
        field(3, "items", {"type": "list", "element-id": 4, "element-required": False, "element": "string"}),
        field(
            5,
            "map",
            {"type": "map", "key-id": 6, "key": "string", "value-id": 7, "value-required": True, "value": "long"},
        ),
    ]
    path.write_text(json.dumps(metadata))
    result: SnapshotSchema = catalog.inspect_snapshot(NAME)["schema"]
    assert result["fields"][0]["type"] == {
        "kind": "struct",
        "fields": ({"field_id": 2, "name": "value", "required": False, "type": "long"},),
    }
    assert result["fields"][1]["type"] == {
        "kind": "list",
        "element_id": 4,
        "element_required": False,
        "element_type": "string",
    }
    assert result["fields"][2]["type"] == {
        "kind": "map",
        "key_id": 6,
        "key_type": "string",
        "value_id": 7,
        "value_required": True,
        "value_type": "long",
    }
    assert "private-path" not in json.dumps(result)


def test_long_retained_lineage_is_iterative_and_tied_asof_uses_log_order(lab: _Lab) -> None:
    catalog, path = lab
    metadata = json.loads(path.read_bytes())
    metadata["snapshots"] = [
        {
            **metadata["snapshots"][0],
            "snapshot-id": i,
            "sequence-number": i,
            **({"parent-snapshot-id": i - 1} if i > 1 else {}),
        }
        for i in range(1, 2501)
    ]
    metadata["snapshot-log"] = [{"snapshot-id": i, "timestamp-ms": 100} for i in range(1, 2501)]
    metadata.update({"current-snapshot-id": 2500, "last-sequence-number": 2500, "refs": {}})
    path.write_text(json.dumps(metadata))
    history = catalog.snapshots(NAME)
    assert len(history) == 2500 and all(row["lineage_complete"] for row in history)
    assert catalog.inspect_snapshot(NAME, as_of_ms=100)["pin"]["snapshot_id"] == 2500
    assert len(catalog.inspect_snapshot(NAME)["ancestors"]) == 2499
