"""Synthetic name mappings across native evolution and independent PyArrow files."""

from __future__ import annotations

import json
import sqlite3
import struct
from contextlib import closing
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session
from repark_dotnet.iceberg import NativeCatalog, SchemaChange

_TABLE = "lab.sales.mapped"
_NAME = "sales.mapped"
_PROPERTY = "schema.name-mapping.default"


def _metadata_path(root: Path) -> Path:
    with closing(sqlite3.connect(root / "catalog.db")) as db:
        row = db.execute(
            "SELECT metadata_location FROM iceberg_tables WHERE table_namespace='sales' AND table_name='mapped'"
        ).fetchone()
    assert row is not None
    return Path(unquote(urlparse(row[0]).path))


def _mapping(fields: list[dict[str, Any]]) -> list[dict[str, Any]]:
    def entry(field_id: int, name: str, field_type: object) -> dict[str, Any]:
        result: dict[str, Any] = {"field-id": field_id, "names": [name]}
        if isinstance(field_type, dict):
            if field_type["type"] == "struct":
                result["fields"] = _mapping(field_type["fields"])
            elif field_type["type"] == "list":
                result["fields"] = [entry(field_type["element-id"], "element", field_type["element"])]
            else:
                result["fields"] = [
                    entry(field_type["key-id"], "key", field_type["key"]),
                    entry(field_type["value-id"], "value", field_type["value"]),
                ]
        return result

    return [entry(field["id"], field["name"], field["type"]) for field in fields]


def _evolve(catalog: NativeCatalog, changes: list[SchemaChange]) -> None:
    before = catalog.inspect(_NAME)
    catalog.evolve_schema(
        _NAME,
        changes,
        expected_table_uuid=before["uuid"],
        expected_snapshot_id=before["snapshot_id"],
        expected_schema_id=before["schema_id"],
        commit_id=uuid4(),
    )


@pytest.mark.parametrize("compliant_list", [False, True])
def test_pyarrow_legacy_nested_names_keep_ids_after_rename_and_historical_reads(
    tmp_path: Path, compliant_list: bool
) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    code = pa.struct([("code", pa.string())])
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("label", pa.string()),
            ("details", code),
            ("items", pa.list_(code)),
            ("lookup", pa.map_(pa.string(), code)),
            ("wide", pa.string()),
        ]
    )
    rows: list[dict[str, Any]] = [
        {
            "id": row,
            "label": f"root-{row}",
            "details": None if row % 3 == 0 else {"code": f"struct-{row}"},
            "items": None if row % 5 == 0 else [None, {"code": f"list-{row}"}],
            "lookup": None if row % 7 == 0 else [("k", {"code": f"map-{row}"})],
            "wide": f"{row % 5}:" + "synthetic-payload-" * 2048,
        }
        for row in range(64)
    ]
    data = pa.Table.from_pylist(rows, schema=schema)
    with Session(batch_size=7) as engine:
        engine.register_catalog("lab", catalog)
        created = engine.createDataFrame(data).write.iceberg(
            _TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        metadata_path = _metadata_path(tmp_path)
        metadata = json.loads(metadata_path.read_text())
        metadata["properties"][_PROPERTY] = json.dumps(_mapping(metadata["schemas"][0]["fields"]))
        metadata_path.write_text(json.dumps(metadata))

        # The replacement contains the exact same values and row count. Padding before
        # its footer preserves the manifest's file length without changing chunk offsets.
        path = Path(unquote(urlparse(catalog.files(_NAME)[0]["file_path"]).path))
        length = path.stat().st_size
        replacement = tmp_path / "independent-pyarrow.parquet"
        pq.write_table(
            data,
            replacement,
            compression="zstd",
            use_dictionary=False,
            row_group_size=16,
            store_schema=False,
            use_compliant_nested_type=compliant_list,
        )
        raw = replacement.read_bytes()
        assert len(raw) < length
        footer = len(raw) - 8 - struct.unpack("<i", raw[-8:-4])[0]
        path.write_bytes(raw[:footer] + bytes(length - len(raw)) + raw[footer:])
        assert "field_id=-1" in str(pq.ParquetFile(path).schema)
        pinned = engine.table(_TABLE)
        assert pinned.orderBy("id").collect() == data.to_pylist()
        _evolve(
            catalog,
            [
                {"op": "rename", "column": "label", "to": "note"},
                {"op": "rename", "column": "details", "to": "profile"},
                {"op": "rename", "column": "details.code", "to": "label"},
                {"op": "rename", "column": "items.element.code", "to": "label"},
                {"op": "rename", "column": "lookup.value.code", "to": "label"},
            ],
        )
        current = engine.table(_TABLE)
        expected = [
            {
                "id": row["id"],
                "note": row["label"],
                "profile": None if row["details"] is None else {"label": row["details"]["code"]},
                "items": None if row["items"] is None else [None, {"label": row["items"][1]["code"]}],
                "lookup": None if row["lookup"] is None else [("k", {"label": row["lookup"][0][1]["code"]})],
                "wide": row["wide"],
            }
            for row in rows
        ]
        assert current.orderBy("id").collect() == expected
        assert pinned.orderBy("id").collect() == data.to_pylist()
        assert engine.read.iceberg(_TABLE, snapshot_id=created.snapshot_id).orderBy("id").collect() == data.to_pylist()
        before = catalog.inspect(_NAME)
        files = set(tmp_path.rglob("*metadata.json"))
        with pytest.raises(ValueError, match="Cannot reassign"):
            _evolve(catalog, [{"op": "add", "column": "label", "type": "string"}])
        assert catalog.inspect(_NAME) == before
        assert set(tmp_path.rglob("*metadata.json")) == files


def test_partial_mapping_reserves_dropped_names_and_keeps_snapshot_schema(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with Session() as engine:
        engine.register_catalog("lab", catalog)
        created = engine.createDataFrame({"id": [1], "label": ["original"]}).write.iceberg(
            _TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        path = _metadata_path(tmp_path)
        metadata = json.loads(path.read_text())
        metadata["properties"][_PROPERTY] = "[]"
        path.write_text(json.dumps(metadata))
        pinned = engine.table(_TABLE)
        _evolve(catalog, [{"op": "drop", "column": "label"}])
        result = json.loads(_metadata_path(tmp_path).read_text())
        assert json.loads(result["properties"][_PROPERTY]) == [{"field-id": 2, "names": ["label"]}]
        assert engine.table(_TABLE).collect() == [{"id": 1}]
        assert pinned.collect() == [{"id": 1, "label": "original"}]
        assert engine.read.iceberg(_TABLE, snapshot_id=created.snapshot_id).collect() == pinned.collect()
        before = catalog.inspect(_NAME)
        with pytest.raises(ValueError, match="Cannot reassign"):
            _evolve(catalog, [{"op": "add", "column": "label", "type": "string"}])
        assert catalog.inspect(_NAME) == before
