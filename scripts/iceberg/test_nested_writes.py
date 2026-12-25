"""Native nested Iceberg write, retry and abort checks on disposable file catalogs."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import Catalog, IcebergConflict, WriteReceipt

TABLE = "lab.ns.events"
NAME = "ns.events"
DETAIL = pa.struct([("amount", pa.decimal128(12, 2)), ("at", pa.timestamp("us")), ("blob", pa.binary())])
SCHEMA = pa.schema(
    [("id", pa.int64()), ("items", pa.list_(DETAIL)), ("tags", pa.map_(pa.string(), pa.list_(pa.int64())))]
)
ITEM: dict[str, object] = {"amount": Decimal("-1.23"), "at": datetime(2024, 2, 29, 1, 2, 3, 4), "blob": b"\x00\xff"}
ROWS: list[dict[str, object]] = [
    {"id": 0, "items": None, "tags": None},
    {"id": 1, "items": [], "tags": []},
    {"id": 2, "items": [None, ITEM], "tags": [("雪", [1, None]), ("z", None)]},
]


def test_nested_replay_checks_logical_values(tmp_path: Path) -> None:
    catalog = Catalog.local(tmp_path, name="lab", write_namespaces=["ns"])
    catalog.create_namespace("ns")
    data = pa.Table.from_pylist(ROWS, schema=SCHEMA)
    with Session() as session:
        session.register_catalog("lab", catalog)
        base = session.createDataFrame(data.slice(0, 1)).write.iceberg(
            TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert base.snapshot_id is not None
        operation = uuid4()

        def attempt(table: pa.Table, width: int = 1) -> WriteReceipt:
            frame = session.createDataFrame(table.to_reader(max_chunksize=width))
            return frame.write.iceberg(TABLE, mode="append", expected_snapshot_id=base.snapshot_id, commit_id=operation)

        receipt = attempt(data.slice(1), 2)
        assert receipt.status == "committed" and receipt.rows == 2
        inventory = set(tmp_path.rglob("*.parquet"))
        history = catalog.snapshots(NAME)
        assert len(history) == 2
        result = attempt(data.slice(1))
        assert result.status == "replayed" and result.snapshot_id == receipt.snapshot_id
        for replacement in (
            [dict(ROWS[1], items=None), ROWS[2]],
            [ROWS[1], dict(ROWS[2], items=[None, dict(ITEM, blob=b"")])],
            [ROWS[1], dict(ROWS[2], tags=[("y", [1, None]), ("z", None)])],
            [ROWS[1], dict(ROWS[2], tags=[("雪", [1, None]), ("z", [])])],
        ):
            with pytest.raises(IcebergConflict):
                attempt(pa.Table.from_pylist(replacement, schema=SCHEMA))
        assert set(tmp_path.rglob("*.parquet")) == inventory
        assert catalog.snapshots(NAME) == history
        assert catalog.reconcile(NAME, operation).snapshot_id == receipt.snapshot_id
        assert session.read.iceberg(TABLE).orderBy("id").toArrow().equals(data)
        assert session.read.iceberg(TABLE, snapshot_id=base.snapshot_id).toArrow().equals(data.slice(0, 1))


def test_nested_invalid_append_is_atomic_and_correctable(tmp_path: Path) -> None:
    catalog = Catalog.local(tmp_path, name="lab", write_namespaces=["ns"])
    catalog.create_namespace("ns")
    target = pa.struct([pa.field("code", pa.int64(), nullable=False), ("added", pa.string())])
    schema = pa.schema([("detail", target), ("tags", pa.map_(pa.string(), pa.int64()))])
    source = schema.set(0, pa.field("detail", pa.struct([("code", pa.int32())])))
    catalog.create_table(NAME, schema=schema)
    operation = uuid4()
    first = {"detail": None, "tags": None}
    valid: dict[str, object] = {"detail": {"code": 42}, "tags": [("a", 1), ("b", None)]}
    with Session() as session:
        session.register_catalog("lab", catalog)

        def append(last: dict[str, object]) -> WriteReceipt:
            data = pa.Table.from_pylist([first, last], schema=source)
            frame = session.createDataFrame(data.to_reader(max_chunksize=1))
            return frame.write.iceberg(TABLE, mode="append", expected_snapshot_id=None, commit_id=operation)

        for invalid, reason in (
            (dict(valid, detail={"code": None}), "code"),
            (dict(valid, tags=[("a", 1), ("a", 2)]), "unique"),
        ):
            with pytest.raises(QueryError, match=reason):
                append(invalid)
            assert catalog.snapshots(NAME) == ()
            assert not list(tmp_path.rglob("*.parquet"))
        assert append(valid).status == "committed"
        assert session.read.iceberg(TABLE).toArrow().equals(pa.Table.from_pylist([first, valid], schema=schema))
