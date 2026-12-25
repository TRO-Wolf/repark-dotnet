"""Exercise schema receipts and nested reads across installed 0.60 and 0.61 wheels.

Run under scripts/iceberg/offline.sh with the new interpreter and pass
--other-python /path/to/old/venv/bin/python. All catalogs and rows are disposable.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict
from uuid import uuid4

import pyarrow as pa
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog, IcebergConflict, NativeCatalog, SchemaChange, SchemaReceipt

NAME = "ns.events"
TABLE = "local." + NAME
TOP: list[SchemaChange] = [{"op": "rename", "column": "lines", "to": "items"}]
NESTED: list[SchemaChange] = [
    {"op": "rename", "column": "items.element.qty", "to": "quantity"},
    {"op": "promote", "column": "items.element.qty", "type": "long"},
    {"op": "add", "column": "items.element.label", "type": "string"},
]


class Base(TypedDict):
    expected_table_uuid: str
    expected_snapshot_id: int
    expected_schema_id: int
    commit_id: str


def original() -> pa.Table:
    schema = pa.schema([("lines", pa.list_(pa.struct([("qty", pa.int32())])))])
    return pa.Table.from_pylist([{"lines": v} for v in (None, [], [None, {"qty": 42}])], schema=schema)


def create(catalog: NativeCatalog) -> Base:
    catalog.create_namespace("ns")
    with Session() as session:
        session.register_catalog("local", catalog)
        receipt = session.createDataFrame(original()).write.iceberg(
            TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
    assert receipt.snapshot_id is not None
    base: Base = {
        "expected_table_uuid": receipt.table_uuid,
        "expected_snapshot_id": receipt.snapshot_id,
        "expected_schema_id": 0,
        "commit_id": str(uuid4()),
    }
    result = catalog.evolve_schema(NAME, TOP, **base)
    assert result.status == "committed"
    return base


def check(catalog: NativeCatalog, base: Base, nested_id: str | None) -> None:
    before = catalog.inspect_snapshot(NAME)
    result = catalog.evolve_schema(NAME, TOP, **base)
    assert result.status == "replayed"
    try:
        catalog.evolve_schema(NAME, [{"op": "rename", "column": "lines", "to": "other"}], **base)
    except IcebergConflict:
        pass
    else:
        raise AssertionError("Different schema changes reused the same receipt")
    if nested_id:
        receipt = catalog.reconcile(NAME, nested_id)
        assert isinstance(receipt, SchemaReceipt) and receipt.schema_id == 2
    with Session() as session:
        session.register_catalog("local", catalog)
        pinned = session.read.iceberg(TABLE, snapshot_id=base["expected_snapshot_id"]).toArrow()
        assert pinned.equals(original())
        current = session.read.iceberg(TABLE).toArrow()
        if nested_id:
            assert current["items"].to_pylist() == [None, [], [None, {"quantity": 42, "label": None}]]
            assert current.schema.field("items").type.value_type.field("quantity").type == pa.int64()
        else:
            assert current.equals(original().rename_columns(["items"]))
    assert catalog.inspect_snapshot(NAME) == before and len(catalog.snapshots(NAME)) == 1


def local(root: Path) -> NativeCatalog:
    return Catalog.local(root / "warehouse", name="local", write_namespaces=["ns"])


def qualify(other: Path) -> None:
    peer = [str(other.absolute()), "-I", str(Path(__file__).resolve())]
    with TemporaryDirectory(prefix="iceberg-schema-replay-") as temp:
        root = Path(temp)
        output = subprocess.check_output([*peer, "_create"], cwd=root, text=True, timeout=90)
        old, base = json.loads(output)
        if old == version("repark-dotnet"):
            raise ValueError("Use two different installed versions")
        catalog = local(root)
        check(catalog, base, None)
        operation = str(uuid4())
        result = catalog.evolve_schema(
            NAME,
            NESTED,
            expected_table_uuid=base["expected_table_uuid"],
            expected_snapshot_id=base["expected_snapshot_id"],
            expected_schema_id=1,
            commit_id=operation,
        )
        assert result.schema_id == 2
        subprocess.run(
            [*peer, "_check"], cwd=root, text=True, input=json.dumps([base, operation]), check=True, timeout=90
        )
    with TemporaryDirectory(prefix="iceberg-schema-replay-") as temp:
        root = Path(temp)
        base = create(local(root))
        subprocess.run([*peer, "_check"], cwd=root, text=True, input=json.dumps([base, None]), check=True, timeout=90)
    print(json.dumps({"old": old, "new": version("repark-dotnet"), "top_level_replays": 2, "nested_read": True}))


if __name__ == "__main__":
    if sys.argv[1:] == ["_create"]:
        Path("warehouse").mkdir(mode=0o700)
        print(json.dumps([version("repark-dotnet"), create(local(Path.cwd()))]))
    elif sys.argv[1:] == ["_check"]:
        check(local(Path.cwd()), *json.load(sys.stdin))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--other-python", type=Path, required=True)
        qualify(parser.parse_args().other_python)
