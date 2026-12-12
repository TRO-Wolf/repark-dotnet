"""Exercise append recovery in both directions across two installed QEngine wheels.

Run with scripts/iceberg/offline.sh NEW_PYTHON scripts/iceberg/qualify_write_replay.py
--other-python OLD_PYTHON. Only disposable local catalogs and synthetic data are used.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from dataclasses import asdict
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict
from uuid import uuid4

import pyarrow as pa
from qengine import Session
from qengine.iceberg import Catalog, IcebergConflict, WriteReceipt
from qengine.spark.sql import SparkSession

ROWS = 25_003
IDENTIFIER = "checks.events"
TABLE = "lab." + IDENTIFIER


class Operation(TypedDict):
    base: int
    commit_id: str
    state: str
    writer: str


def fixture() -> pa.Table:
    ids = range(ROWS)
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int64()),
            "zone": pa.array([i % 4 for i in ids], type=pa.int32()),
            "event_time": pa.array([i * 1_000_003 for i in ids], type=pa.timestamp("us")),
            "label": pa.array([None if i % 7 == 0 else "" if i % 3 == 0 else f"雪-{i}" for i in ids]),
            "payload": pa.array(
                [None if i % 11 == 0 else b"" if i % 5 == 0 else b"\xff\x00" + i.to_bytes(4, "little") for i in ids]
            ),
            "price": pa.array([None if i % 13 == 0 else -0.0 if i % 17 == 0 else i / 8 for i in ids]),
            "amount": pa.array([Decimal(i - 10_000).scaleb(-2) for i in ids], type=pa.decimal128(12, 2)),
        }
    )


def state(catalog: Catalog, operation: str) -> str:
    receipt = catalog.reconcile(IDENTIFIER, operation)
    if not isinstance(receipt, WriteReceipt) or receipt.rows != ROWS - 3:
        raise RuntimeError("Committed append receipt changed")
    files = sorted(catalog.files(IDENTIFIER), key=lambda file: file["file_path"])
    document = [catalog.inspect(IDENTIFIER), files, asdict(receipt)]
    return hashlib.sha256(json.dumps(document, sort_keys=True, default=asdict).encode()).hexdigest()


def publish(root: Path, partitioned: bool) -> Operation:
    data = fixture()
    catalog = Catalog.local(root, name="lab", write_namespaces=["checks"])
    catalog.create_namespace("checks")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        writer = spark.createDataFrame(data.slice(0, 3)).writeTo(TABLE).using("iceberg")
        if partitioned:
            writer = writer.partitionedBy("zone")
        writer.create()
    base = catalog.inspect(IDENTIFIER)["snapshot_id"]
    if base is None:
        raise RuntimeError("Create did not publish a snapshot")
    commit = str(uuid4())
    with Session() as session:
        session.register_catalog("lab", catalog)
        rows = session.createDataFrame(data.slice(3).to_reader(max_chunksize=4093))
        result = rows.write.iceberg(TABLE, mode="append", expected_snapshot_id=base, commit_id=commit)
        if result.status != "committed" or result.snapshot_id == base:
            raise RuntimeError("Initial append failed")
    return {"base": base, "commit_id": commit, "state": state(catalog, commit), "writer": version("qengine")}


def replay(root: Path, operation: Operation) -> str:
    data = fixture()
    catalog = Catalog.local(root, name="lab", write_namespaces=["checks"])
    commit = operation["commit_id"]
    if state(catalog, commit) != operation["state"]:
        raise RuntimeError("Different starting inventory, history or receipt")
    with Session() as session:
        session.register_catalog("lab", catalog)

        def retry(batch: pa.Table) -> WriteReceipt:
            rows = session.createDataFrame(batch.to_reader(max_chunksize=997))
            return rows.write.iceberg(TABLE, mode="append", expected_snapshot_id=operation["base"], commit_id=commit)

        replayed = retry(data.slice(3))
        if replayed.status != "replayed" or replayed.snapshot_id != catalog.inspect(IDENTIFIER)["snapshot_id"]:
            raise RuntimeError("Identical append did not replay")
        changed = data.slice(3)
        payloads = changed.column("payload").to_pylist()
        payloads[-1] = b"changed"
        try:
            retry(changed.set_column(changed.schema.get_field_index("payload"), "payload", pa.array(payloads)))
        except IcebergConflict:
            pass
        else:
            raise RuntimeError("A changed payload reused the operation ID")
        actual = session.table(TABLE).toArrow().select(data.column_names).sort_by("id")
        if not actual.equals(data) or state(catalog, commit) != operation["state"]:
            raise RuntimeError("Replay changed rows, inventory, history or receipt")
    return version("qengine")


def qualify(peer: Path) -> list[dict[str, object]]:
    reports: list[dict[str, object]] = []
    # Keep the venv symlink intact. Resolving it would invoke the base interpreter.
    interpreter = peer.absolute()
    script = Path(__file__).resolve()
    for partitioned in (False, True):
        for first, second in ((Path(sys.executable), interpreter), (interpreter, Path(sys.executable))):
            with TemporaryDirectory(prefix="iceberg-replay-") as folder:
                published = subprocess.check_output(
                    [first, "-I", script, "_publish", str(int(partitioned))], cwd=folder, text=True, timeout=180
                )
                reader = subprocess.check_output(
                    [second, "-I", script, "_replay"], cwd=folder, input=published, text=True, timeout=180
                )
                writer = json.loads(published)["writer"]
                if reader.strip() == writer:
                    raise ValueError("Cross-version verification requires distinct installed versions")
                reports.append({"writer": writer, "reader": reader.strip(), "partitioned": partitioned, "rows": ROWS})
    return reports


if __name__ == "__main__":
    if sys.argv[1:] in (["_publish", "0"], ["_publish", "1"]):
        warehouse = Path.cwd() / "warehouse"
        warehouse.mkdir(mode=0o700)
        print(json.dumps(publish(warehouse, sys.argv[2] == "1")))
    elif sys.argv[1:] == ["_replay"]:
        print(replay(Path.cwd() / "warehouse", json.load(sys.stdin)))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--other-python", type=Path, required=True)
        print(json.dumps(qualify(parser.parse_args().other_python)))
