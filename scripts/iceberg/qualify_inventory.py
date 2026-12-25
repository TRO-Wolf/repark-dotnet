"""Verify a pinned inventory using an isolated, generated Iceberg table."""

from __future__ import annotations

import hashlib
import json
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

import pyarrow as pa
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog


def inventory_summary(
    catalog: Catalog,
    table: str,
    *,
    snapshot_id: int,
    table_uuid: str,
    manifest_sha256: str,
    data_files: int,
    data_records: int,
    delete_files: int,
    page_size: int,
) -> dict[str, object]:
    """Require an independent pin and totals before accepting the completed stream."""
    proof = catalog.snapshot_proof(table, snapshot_id=snapshot_id)
    if (
        proof["table_uuid"] != table_uuid
        or proof["snapshot_id"] != snapshot_id
        or proof["manifest_list_sha256"] != manifest_sha256
    ):
        raise ValueError("Snapshot identity or manifest-list digest differs from the supplied baseline")
    counts = [0, 0, 0]
    records = [0, 0, 0]
    digest = hashlib.sha256()
    page_count = 0
    started = perf_counter()
    with catalog.file_pages(table, snapshot_id=snapshot_id, page_size=page_size) as pages:
        if (pages.table_uuid, pages.snapshot_id, pages.metadata_sha256) != (
            table_uuid,
            snapshot_id,
            proof["metadata_sha256"],
        ):
            raise ValueError("Table revision changed between proof and inventory")
        for page in pages:
            page_count += 1
            for file in page:
                content = file["content"]
                if content not in (0, 1, 2):
                    raise ValueError("Unexpected Iceberg file content")
                counts[content] += 1
                records[content] += file["record_count"]
                digest.update(json.dumps(file, sort_keys=True, separators=(",", ":")).encode())
                digest.update(b"\n")
    elapsed = perf_counter() - started
    if sum(counts) != proof["manifest_added_files"] + proof["manifest_existing_files"]:
        raise ValueError("Inventory file count differs from the pinned manifest list")
    if (counts[0], records[0], counts[1] + counts[2]) != (data_files, data_records, delete_files):
        raise ValueError("Inventory data files, physical records or delete files differ from the supplied baseline")
    return {
        "repark_version": version("repark-dotnet"),
        "table_uuid": table_uuid,
        "snapshot_id": snapshot_id,
        "metadata_sha256": pages.metadata_sha256,
        "manifest_list_sha256": manifest_sha256,
        "manifest_counts": proof["manifest_counts"],
        "data_files": counts[0],
        "data_records_before_deletes": records[0],
        "position_delete_files": counts[1],
        "equality_delete_files": counts[2],
        "page_size": page_size,
        "pages": page_count,
        "inventory_sha256": digest.hexdigest(),
        "inventory_seconds": elapsed,
    }


def generated_inventory(root: Path) -> dict[str, object]:
    """Count three independently committed files without contacting a remote provider."""
    catalog = Catalog.local(root, write_namespaces=["demo"])
    catalog.create_namespace("demo")
    with Session() as session:
        session.register_catalog("local", catalog)
        for batch in range(3):
            table = pa.table({"id": list(range(batch * 8, (batch + 1) * 8))})
            session.createDataFrame(table).write.iceberg(
                "local.demo.events",
                mode="create" if batch == 0 else "append",
                expected_snapshot_id=None if batch == 0 else catalog.inspect("demo.events")["snapshot_id"],
                commit_id=uuid4(),
            )
    snapshot = catalog.inspect("demo.events")["snapshot_id"]
    assert snapshot is not None
    proof = catalog.snapshot_proof("demo.events", snapshot_id=snapshot)
    return inventory_summary(
        catalog,
        "demo.events",
        snapshot_id=snapshot,
        table_uuid=proof["table_uuid"],
        manifest_sha256=proof["manifest_list_sha256"],
        data_files=3,
        data_records=24,
        delete_files=0,
        page_size=2,
    )


if __name__ == "__main__":
    import argparse

    argparse.ArgumentParser(description=__doc__).parse_args()
    with TemporaryDirectory() as directory:
        print(json.dumps(generated_inventory(Path(directory) / "catalog"), indent=2))
