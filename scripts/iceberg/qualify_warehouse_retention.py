"""Measure cumulative local Iceberg history in one disposable warehouse.

Run under offline.sh with an installed wheel. Only the new report path, number
of cycles and batch size are configurable. No existing table or root is accepted.
"""

from __future__ import annotations

import argparse
import json
import signal
from collections import Counter
from dataclasses import replace
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Any, TextIO
from unittest.mock import patch
from uuid import UUID, uuid4

import pyarrow as pa
from qualify_mixed_soak import epoch_deadline, save
from repark_dotnet import Session, _transport
from repark_dotnet.iceberg import CommitUnknown, CompactionReceipt, MetadataInventory, NativeCatalog, RetentionInventory

NAME = "lab.events"
TABLE = "local." + NAME


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def catalog_at(root: Path) -> NativeCatalog:
    return NativeCatalog.local(root, write_namespaces=["lab"])


def compact(catalog: NativeCatalog, table_uuid: str, base: int, schema: int, operation: UUID) -> CompactionReceipt:
    return catalog.compact(
        NAME,
        expected_table_uuid=table_uuid,
        expected_snapshot_id=base,
        expected_schema_id=schema,
        commit_id=operation,
        small_file_bytes=8 << 20,
        max_input_bytes=32 << 20,
        max_output_bytes=32 << 20,
        max_decoded_bytes=32 << 20,
        max_rows=100_000,
        max_input_files=3,
    )


def interrupt_compaction(root: Path, table_uuid: str, base: int, schema: int, operation: UUID) -> CompactionReceipt:
    """Drop a successful reply at the Python boundary, then reconcile from a fresh catalog."""
    send = _transport.text_result
    replies = 0

    def lose_reply(request: dict[str, Any], **kwargs: Any) -> str:
        nonlocal replies
        result = send(request, **kwargs)
        if request["action"] == "icebergCompact":
            replies += 1
            raise TimeoutError("discard committed compaction acknowledgement")
        return result

    try:
        with patch.object(_transport, "text_result", lose_reply):
            compact(catalog_at(root), table_uuid, base, schema, operation)
    except CommitUnknown:
        require(replies == 1, "Expected exactly one lost acknowledgement")
    else:
        raise RuntimeError("Compaction did not surface the lost acknowledgement")
    receipt = catalog_at(root).reconcile(NAME, operation)
    if not isinstance(receipt, CompactionReceipt) or receipt.snapshot_id is None:
        raise RuntimeError("Missing durable compaction receipt")
    require(
        receipt.table_uuid == table_uuid and receipt.commit_id == str(operation) and receipt.status == "replayed",
        "Compaction receipt identity mismatch",
    )
    return receipt


def verify_rows(reader: Session, snapshot: int | None, distinct: int) -> None:
    values = reader.read.iceberg(TABLE, snapshot_id=snapshot, reader="native").toArrow()["id"].to_pylist()
    require(Counter(values) == Counter({i: 2 for i in range(distinct)}), "Missing, duplicate or partial rows")


def measure(root: Path, inventory: RetentionInventory, cycle: int) -> dict[str, int]:
    """Cross-check the native snapshot union against the generated warehouse's physical files."""
    paths = [path for path in (root / "warehouse").rglob("*") if path.is_file()]
    parquet = [path for path in paths if path.suffix == ".parquet"]
    metadata = [path for path in paths if path.name.endswith(".metadata.json")]
    manifests = [path for path in paths if path.suffix == ".avro"]
    current, history = inventory["current"], inventory["history_only"]
    require(
        inventory["snapshot_count"] == cycle * 3
        and inventory["file_visits"] == cycle * 6 - 2
        and current["data_files"] == 1
        and history["data_files"] == cycle * 3 - 1
        and not any(inventory["other_heads"].values())
        and current["delete_files"] == history["delete_files"] == 0,
        "Unexpected file retention or snapshot count",
    )
    require(
        len(parquet) == cycle * 3
        and sum(p.stat().st_size for p in parquet) == current["data_bytes"] + history["data_bytes"],
        "Native retention inventory differs from generated physical files",
    )
    return {
        "parquet_files": len(parquet),
        "metadata_files": len(metadata),
        "metadata_bytes": sum(p.stat().st_size for p in metadata),
        "avro_files": len(manifests),
        "avro_bytes": sum(p.stat().st_size for p in manifests),
        "warehouse_bytes": sum(p.stat().st_size for p in paths),
    }


def verify_metadata(catalog: NativeCatalog, last: dict[str, Any], first: int) -> MetadataInventory:
    """Compare the final reachability totals with the independent physical census."""
    retained = last["inventory"]
    result = catalog.metadata_inventory(
        NAME, pinned_snapshot_ids=[first], expected_metadata_sha256=retained["metadata_sha256"]
    )
    require(
        result["table_uuid"] == retained["table_uuid"]
        and result["snapshot_id"] == retained["snapshot_id"]
        and result["snapshot_count"] == retained["snapshot_count"]
        and result["metadata_sha256"] == retained["metadata_sha256"]
        and result["previous_metadata_files"] + 1 == last["metadata_files"]
        and result["previous_metadata_bytes"] + result["current_metadata_bytes"] == last["metadata_bytes"],
        "Metadata revisions differ from the generated warehouse",
    )
    groups = (result["current"], result["pinned"], result["history_only"])
    require(
        not any(result["other_heads"].values())
        and not any(result["previous_only"].values())
        and result["current"]["manifest_lists"] == result["pinned"]["manifest_lists"] == 1
        and sum(group["manifest_lists"] for group in groups) == result["snapshot_count"]
        and sum(group["manifest_lists"] + group["data_manifests"] + group["delete_manifests"] for group in groups)
        == last["avro_files"]
        and sum(
            group["manifest_list_bytes"] + group["data_manifest_bytes"] + group["delete_manifest_bytes"]
            for group in groups
        )
        == last["avro_bytes"],
        "Manifest totals differ from the generated warehouse",
    )
    return result


def exercise(root: Path, cycles: int, rows: int, report: dict[str, Any], output: Path, stream: TextIO) -> None:
    catalog = catalog_at(root)
    catalog.create_namespace("lab")
    table = catalog.create_table(NAME, schema=pa.schema([("id", pa.int64())]))
    identity = table.table_uuid
    schema = catalog.inspect(NAME)["schema_id"]
    head: int | None = None
    retained: dict[int, int] = {}
    operations: list[tuple[int, UUID, CompactionReceipt]] = []
    for cycle in range(1, cycles + 1):
        with epoch_deadline(180), Session() as session:
            session.register_catalog("local", catalog_at(root))
            for batch in (2 * cycle - 2, 2 * cycle - 1):
                ids = list(range(batch * rows, (batch + 1) * rows)) * 2
                receipt = session.createDataFrame({"id": ids}).write.iceberg(
                    TABLE, mode="append", expected_snapshot_id=head, commit_id=uuid4()
                )
                if receipt.snapshot_id is None or receipt.snapshot_id in retained:
                    raise RuntimeError("Append did not advance the table")
                require(
                    receipt.status == "committed"
                    and receipt.table_uuid == identity
                    and receipt.rows == len(ids)
                    and catalog.reconcile(NAME, receipt.commit_id) == replace(receipt, status="replayed"),
                    "Append receipt mismatch",
                )
                head = receipt.snapshot_id
                retained[head] = (batch + 1) * rows
            if head is None:
                raise RuntimeError("Missing base for compaction")
            operation = uuid4()
            result = interrupt_compaction(root, identity, head, schema, operation)
            operations.append((head, operation, result))
            if result.snapshot_id is None or result.snapshot_id in retained:
                raise RuntimeError("Compaction did not advance the table")
            require(
                (result.input_files, result.output_files, result.rows) == (2 if cycle == 1 else 3, 1, cycle * rows * 4),
                "Unexpected compaction counts",
            )
            head = result.snapshot_id
            retained[head] = cycle * rows * 2
            verify_rows(session, next(iter(retained)), rows)
            verify_rows(session, None, retained[head])
            fresh = catalog_at(root)
            inventory = fresh.retention_inventory(NAME)
            require(inventory["snapshot_id"] == head and inventory["table_uuid"] == identity, "Head identity changed")
            report["cycles"].append(
                {"cycle": cycle, "rows": result.rows, "inventory": inventory, **measure(root, inventory, cycle)}
            )
            save(output, report, stream)
    # Deliberately replay old operations after newer heads have committed.
    for base, operation, result in operations:
        require(compact(catalog, identity, base, schema, operation) == result, "Replay changed the original receipt")
    require(catalog.retention_inventory(NAME) == report["cycles"][-1]["inventory"], "Replay mutated the table")
    report["metadata_inventory"] = verify_metadata(catalog, report["cycles"][-1], next(iter(retained)))
    with Session() as reader:
        reader.register_catalog("local", catalog_at(root))
        files: dict[str, int] = {}
        for snapshot, distinct in retained.items():
            verify_rows(reader, snapshot, distinct)
            for file in catalog.files(NAME, snapshot_id=snapshot):
                path, size = file["file_path"], file["file_size_in_bytes"]
                require(files.setdefault(path, size) == size, "Inconsistent size for shared file")
    actual = {p.as_uri(): p.stat().st_size for p in (root / "warehouse").rglob("*.parquet")}
    require(files == actual, "Snapshot paths do not match the physical Parquet inventory")
    report.update(replayed_compactions=len(operations), verified_snapshots=len(retained), unique_files=len(files))


def run(output: Path, cycles: int, rows: int) -> dict[str, Any]:
    if not 1 <= cycles <= 100 or not 1 <= rows <= 250:
        raise ValueError("Use 1..100 cycles and 1..250 unique IDs per append")
    report: dict[str, Any] = {
        "repark_version": version("repark-dotnet"),
        "requested_cycles": cycles,
        "ids_per_append": rows,
        "cycles": [],
        "status": "running",
    }
    started = monotonic()
    with output.open("x+", encoding="utf-8") as stream:
        work: Path | None = None
        try:
            save(output, report, stream)
            with TemporaryDirectory(prefix="iceberg-retention-") as directory:
                work = Path(directory)
                exercise(work, cycles, rows, report, output, stream)
            require(not work.exists(), "Warehouse cleanup incomplete")
            report["status"] = "passed"
        except BaseException as error:
            report.update(status="failed", error=type(error).__name__)
            raise
        finally:
            report.update(
                elapsed_seconds=monotonic() - started, cleanup_complete=work is not None and not work.exists()
            )
            save(output, report, stream)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--cycles", type=int, default=30)
    parser.add_argument("--rows-per-append", type=int, default=128, help="Distinct IDs, each written twice")
    args = parser.parse_args()
    # The resource supervisor uses SIGTERM. Let the fixture and report unwind.
    previous = signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        result = run(args.report, args.cycles, args.rows_per_append)
    finally:
        signal.signal(signal.SIGTERM, previous)
    print(json.dumps({k: v for k, v in result.items() if k != "cycles"}, allow_nan=False))


if __name__ == "__main__":
    main()
