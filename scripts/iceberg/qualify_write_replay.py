"""Exercise append recovery in both directions across two installed RePark wheels.

Run with scripts/iceberg/offline.sh NEW_PYTHON scripts/iceberg/qualify_write_replay.py
--other-python OLD_PYTHON. By default, the installed versions must differ.
Use --compare-hosts for development builds identified by distinct bundled CLI
digests. Only disposable local catalogs and synthetic data are used.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import subprocess
import sys
from dataclasses import asdict
from decimal import Decimal
from importlib.metadata import distribution, version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict
from uuid import uuid4

import pyarrow as pa
import repark_dotnet
from repark_dotnet import Session, _transport
from repark_dotnet.iceberg import Catalog, IcebergConflict, WriteReceipt
from repark_dotnet.spark.sql import SparkSession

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
    return {"base": base, "commit_id": commit, "state": state(catalog, commit), "writer": version("repark-dotnet")}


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
    return version("repark-dotnet")


def _host_digest() -> str:
    """Identify the installed executable before comparing development builds."""
    package = Path(repark_dotnet.__file__).resolve().parent
    host = package / "_bin" / ("RePark.Cli.exe" if os.name == "nt" else "RePark.Cli")
    if (
        os.environ.get("REPARK_CLI")
        or os.environ.get("QENGINE_CLI")
        or not package.is_relative_to(Path(sys.prefix).resolve())
    ):
        raise ValueError("Expected an installed RePark wheel without a CLI override")
    if not host.is_file() or _transport._host_command() != [str(host)]:
        raise ValueError("Expected the bundled native executable")
    dist = distribution("repark-dotnet")
    matches = [entry for entry in dist.files or () if entry.as_posix() == f"repark_dotnet/_bin/{host.name}"]
    if len(matches) != 1 or not host.samefile(matches[0].locate()):
        raise ValueError("Expected one installed native host in the wheel manifest")
    recorded = matches[0].hash
    with host.open("rb") as handle:
        digest = hashlib.file_digest(handle, "sha256")
    encoded = base64.urlsafe_b64encode(digest.digest()).decode("ascii").rstrip("=")
    if recorded is None or recorded.mode != "sha256" or recorded.value != encoded:
        raise ValueError("Bundled executable differs from the installed wheel manifest")
    return digest.hexdigest()


def qualify(peer: Path, *, compare_hosts: bool = False) -> list[dict[str, object]]:
    reports: list[dict[str, object]] = []
    # Keep the venv symlink intact. Resolving it would invoke the base interpreter.
    interpreter = peer.absolute()
    script = Path(__file__).resolve()
    current = Path(sys.executable)
    hosts: dict[Path, str] = {}
    if compare_hosts:
        for executable in (current, interpreter):
            digest = subprocess.check_output([executable, "-I", script, "_host"], text=True, timeout=60).strip()
            if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                raise ValueError("Invalid installed host digest")
            hosts[executable] = digest
        if hosts[current] == hosts[interpreter]:
            raise ValueError("Cross-build verification requires distinct native hosts")
    for partitioned in (False, True):
        for first, second in ((current, interpreter), (interpreter, current)):
            with TemporaryDirectory(prefix="iceberg-replay-") as folder:
                published = subprocess.check_output(
                    [first, "-I", script, "_publish", str(int(partitioned))], cwd=folder, text=True, timeout=180
                )
                reader = subprocess.check_output(
                    [second, "-I", script, "_replay"], cwd=folder, input=published, text=True, timeout=180
                )
                writer = json.loads(published)["writer"]
                if not compare_hosts and reader.strip() == writer:
                    raise ValueError("Cross-version verification requires distinct installed versions")
                report: dict[str, object] = {
                    "writer": writer,
                    "reader": reader.strip(),
                    "partitioned": partitioned,
                    "rows": ROWS,
                }
                if compare_hosts:
                    report.update(writer_host_sha256=hosts[first], reader_host_sha256=hosts[second])
                reports.append(report)
    return reports


if __name__ == "__main__":
    if sys.argv[1:] in (["_publish", "0"], ["_publish", "1"]):
        warehouse = Path.cwd() / "warehouse"
        warehouse.mkdir(mode=0o700)
        print(json.dumps(publish(warehouse, sys.argv[2] == "1")))
    elif sys.argv[1:] == ["_host"]:
        print(_host_digest())
    elif sys.argv[1:] == ["_replay"]:
        print(replay(Path.cwd() / "warehouse", json.load(sys.stdin)))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--other-python", type=Path, required=True)
        parser.add_argument("--compare-hosts", action="store_true", help="Require distinct installed CLI digests")
        args = parser.parse_args()
        print(json.dumps(qualify(args.other_python, compare_hosts=args.compare_hosts)))
