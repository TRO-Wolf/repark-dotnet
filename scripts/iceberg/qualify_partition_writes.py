"""Opt-in local Iceberg writer qualification; no scale trial runs on import.

Examples (run under the installed wheel being qualified)::

    python scripts/iceberg/qualify_partition_writes.py --output /tmp/small.json
    python scripts/iceberg/qualify_partition_writes.py --rows 1M --output /tmp/one-million.json
    python scripts/iceberg/qualify_partition_writes.py --rows 10M --output /tmp/ten-million.json
    python scripts/iceberg/qualify_partition_writes.py --rows 100M --output /tmp/hundred-million.json

Use --inventory files for a 0.50 baseline. Every size uses one create, the same
long warehouse layout, and an east-quarter overwrite. Timings exclude fixture
construction, checks and replay from the first overwrite measurement. Run large
trials explicitly under scripts/ci/watch_resources.py to measure resources.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import signal
import sys
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory, gettempdir, mkdtemp
from time import perf_counter
from typing import Literal, Protocol, TextIO, TypedDict, cast
from uuid import uuid4

from repark_dotnet.iceberg import Catalog, IcebergFileInfo, TableInspection, WriteReceipt
from repark_dotnet.spark.sql import DataFrame, SparkSession
from repark_dotnet.spark.sql import functions as F

TABLE = "qualification.ns.partition_writes"
IDENTIFIER = "ns.partition_writes"
LEGACY_BATCH_ROWS = 8192
SCALE_ROWS = 1_000_000
# Keep these identical at every scale: long names must not be hidden by moving
# the 100M warehouse to a shorter path, as the archived 0.50 drill did.
WAREHOUSE_PARTS = (
    "warehouse-with-representative-long-object-names",
    "native-iceberg-bounded-partition-writer-qualification",
    "same-layout-for-one-ten-and-one-hundred-million-rows",
)


class RegionStats(TypedDict):
    count: int
    sum: int
    min: int
    max: int


class FilePages(Protocol):
    """The 0.51 interface, kept structural so 0.50 can run --inventory files."""

    @property
    def table_uuid(self) -> str: ...

    @property
    def snapshot_id(self) -> int | None: ...

    def __enter__(self) -> FilePages: ...

    def __exit__(self, *args: object) -> None: ...

    def __iter__(self) -> Iterator[tuple[IcebergFileInfo, ...]]: ...


class PagedCatalog(Protocol):
    def file_pages(self, identifier: str, *, snapshot_id: int | None = None, page_size: int = 8) -> FilePages: ...


InventoryMode = Literal["pages", "files"]


@dataclass(frozen=True)
class Inventory:
    files: tuple[IcebergFileInfo, ...]
    page_count: int
    table_uuid: str
    snapshot_id: int

    def summary(self) -> dict[str, object]:
        ordered = sorted(self.files, key=lambda file: file["file_path"])
        return {
            "table_uuid": self.table_uuid,
            "snapshot_id": self.snapshot_id,
            "file_count": len(self.files),
            "page_count": self.page_count,
            "record_count": sum(file["record_count"] for file in self.files),
            "file_bytes": sum(file["file_size_in_bytes"] for file in self.files),
            "max_file_rows": max((file["record_count"] for file in self.files), default=0),
            "file_inventory_sha256": hashlib.sha256(json.dumps(ordered, sort_keys=True).encode()).hexdigest(),
        }


def require(condition: object, message: str) -> None:
    """Checks must remain active even when the caller uses python -O."""
    if not condition:
        raise RuntimeError(message)


def parse_rows(value: str) -> int:
    normalized = value.upper().replace("_", "")
    try:
        rows = int(normalized[:-1]) * 1_000_000 if normalized.endswith("M") else int(normalized)
    except ValueError:
        raise argparse.ArgumentTypeError("rows must be an integer or a count such as 1M, 10M or 100M") from None
    if not 4 <= rows <= 100_000_000 or rows % 4:
        raise argparse.ArgumentTypeError("rows must be a multiple of four between 4 and 100,000,000")
    return rows


def expected_stats(rows: int, *, replaced: bool) -> dict[str, RegionStats]:
    quarter = rows // 4
    bounds = {"east": (rows, rows + quarter) if replaced else (0, quarter), "west": (quarter, rows)}
    return {
        region: {"count": hi - lo, "sum": (hi + lo - 1) * (hi - lo) // 2, "min": lo, "max": hi - 1}
        for region, (lo, hi) in bounds.items()
    }


def check_stats(frame: DataFrame, expected: dict[str, RegionStats], label: str) -> dict[str, RegionStats]:
    grouped = (
        frame.groupBy("region")
        .agg(F.count("*").alias("n"), F.sum("id").alias("s"), F.min("id").alias("lo"), F.max("id").alias("hi"))
        .collect()
    )
    actual: dict[str, RegionStats] = {
        str(row.region): {"count": int(row.n), "sum": int(row.s), "min": int(row.lo), "max": int(row.hi)}
        for row in grouped
    }
    require(len(grouped) == len(actual) and actual == expected, f"{label}: {actual!r} != {expected!r}")
    return actual


def file_map(files: Sequence[IcebergFileInfo]) -> dict[str, IcebergFileInfo]:
    result = {file["file_path"]: file for file in files}
    require(len(result) == len(files), "Inventory contains duplicate physical paths")
    require(
        all(file["content"] == 0 and file["record_count"] > 0 for file in files),
        "Expected nonempty data files only",
    )
    return result


def read_inventory(
    catalog: Catalog, pin: TableInspection, mode: InventoryMode, page_size: int, *, compare_legacy: bool
) -> Inventory:
    snapshot = pin["snapshot_id"]
    require(snapshot is not None, "Expected a committed snapshot")
    if snapshot is None:
        raise RuntimeError("Missing snapshot")
    files: list[IcebergFileInfo] = []
    page_count = 0
    if mode == "pages":
        with cast(PagedCatalog, catalog).file_pages(IDENTIFIER, snapshot_id=snapshot, page_size=page_size) as pages:
            require((pages.table_uuid, pages.snapshot_id) == (pin["uuid"], snapshot), "Inventory pin changed")
            for page in pages:
                require(0 < len(page) <= page_size, "Invalid inventory page size")
                page_count += 1
                files.extend(page)
            require((pages.table_uuid, pages.snapshot_id) == (pin["uuid"], snapshot), "Inventory pin changed")
        require(page_count >= (len(files) + page_size - 1) // page_size, "Inventory page count is inconsistent")
        if len(files) > page_size:
            require(page_count > 1, "Expected multiple inventory pages")
    else:
        files.extend(catalog.files(IDENTIFIER, snapshot_id=snapshot))
        page_count = int(bool(files))
    actual = file_map(files)
    if compare_legacy and mode == "pages":
        require(actual == file_map(catalog.files(IDENTIFIER, snapshot_id=snapshot)), "files() and pages disagree")
    return Inventory(tuple(files), page_count, pin["uuid"], snapshot)


def check_reuse(before: Inventory, after: Inventory, rows: int) -> dict[str, int]:
    old = file_map(before.files)
    current = file_map(after.files)
    reused = old.keys() & current.keys()
    require(all(old[path] == current[path] for path in reused), "Retained file metadata changed")
    retained_rows = sum(old[path]["record_count"] for path in reused)
    removed_rows = sum(old[path]["record_count"] for path in old.keys() - reused)
    added_rows = sum(current[path]["record_count"] for path in current.keys() - reused)
    require(retained_rows == rows * 3 // 4, "Untouched physical files were rewritten or dropped")
    require(removed_rows == added_rows == rows // 4, "Replacement files have incorrect row counts")
    require(sum(file["record_count"] for file in old.values()) == rows, "Initial inventory row count differs")
    require(sum(file["record_count"] for file in current.values()) == rows, "Current inventory row count differs")
    return {
        "reused_files": len(reused),
        "rows_on_reused_files": retained_rows,
        "removed_files": len(old.keys() - reused),
        "added_files": len(current.keys() - reused),
    }


def check_consolidation(before: Inventory, after: Inventory, rows: int) -> None:
    old_paths = file_map(before.files)
    replacement = [file for file in after.files if file["file_path"] not in old_paths]
    require(
        len(before.files) < (rows + LEGACY_BATCH_ROWS - 1) // LEGACY_BATCH_ROWS, "Create did not consolidate batches"
    )
    require(
        len(replacement) < (rows // 4 + LEGACY_BATCH_ROWS - 1) // LEGACY_BATCH_ROWS,
        "Overwrite did not consolidate batches",
    )
    require(
        any(file["record_count"] > LEGACY_BATCH_ROWS for file in before.files)
        and any(file["record_count"] > LEGACY_BATCH_ROWS for file in replacement),
        "Expected files containing multiple input batches",
    )


@contextmanager
def owned_work(parent: Path, keep: bool) -> Iterator[Path]:
    if keep:
        yield Path(mkdtemp(prefix="repark-iceberg-partition-qualification-", dir=parent))
    else:
        with TemporaryDirectory(prefix="repark-iceberg-partition-qualification-", dir=parent) as root:
            yield Path(root)


def qualify(work: Path, rows: int, mode: InventoryMode, page_size: int, report: dict[str, object]) -> None:
    warehouse = work.joinpath(*WAREHOUSE_PARTS)
    warehouse.mkdir(parents=True)
    report["warehouse"] = str(warehouse)
    report["warehouse_path_characters"] = len(str(warehouse))
    timings: dict[str, float] = {}
    report["seconds"] = timings
    compare_legacy = rows < SCALE_ROWS
    report["legacy_inventory_comparison"] = compare_legacy and mode == "pages"
    consolidation = rows >= SCALE_ROWS and mode == "pages"
    report["consolidation_checked"] = consolidation

    def phase(name: str) -> float:
        report["phase"] = name
        print(f"{name}: {rows:,} starting rows", file=sys.stderr, flush=True)
        return perf_counter()

    with SparkSession.builder.create() as spark:
        catalog = Catalog.local(warehouse, write_namespaces=["ns"])
        catalog.create_namespace("ns")
        spark.register_catalog("qualification", catalog)
        frame = spark.range(rows).withColumn("region", F.when(F.col("id") < rows // 4, "east").otherwise("west"))
        started = phase("create")
        frame.writeTo(TABLE).partitionedBy("region").create()
        timings["create"] = perf_counter() - started
        before_pin = catalog.inspect(IDENTIFIER)
        require(len(before_pin["history"]) == 1, "Create must publish exactly one snapshot")
        old_frame = spark.table(TABLE)
        started = phase("initial_inventory")
        before = read_inventory(catalog, before_pin, mode, page_size, compare_legacy=compare_legacy)
        timings["initial_inventory"] = perf_counter() - started
        report["before_inventory"] = before.summary()
        started = phase("initial_verification")
        report["before"] = check_stats(old_frame, expected_stats(rows, replaced=False), "Initial snapshot")
        timings["initial_verification"] = perf_counter() - started

        operation = uuid4()
        report["commit_id"] = str(operation)
        replacement = spark.range(rows, rows + rows // 4).withColumn("region", F.lit("east"))
        writer = replacement.writeTo(TABLE).option("repark.commit-id", operation)
        started = phase("overwrite")
        writer.overwritePartitions()
        timings["overwrite"] = perf_counter() - started
        after_pin = catalog.inspect(IDENTIFIER)
        require(after_pin["uuid"] == before_pin["uuid"], "Overwrite changed table identity")
        require(
            len(after_pin["history"]) == 2 and after_pin["snapshot_id"] != before_pin["snapshot_id"],
            "Quarter overwrite must publish exactly one additional snapshot",
        )
        current_frame = spark.table(TABLE)
        started = phase("current_inventory")
        after = read_inventory(catalog, after_pin, mode, page_size, compare_legacy=compare_legacy)
        historical = read_inventory(catalog, before_pin, mode, page_size, compare_legacy=False)
        require(file_map(historical.files) == file_map(before.files), "Historical inventory pin changed")
        timings["current_inventory"] = perf_counter() - started
        report["after_inventory"] = after.summary()
        report["reuse"] = check_reuse(before, after, rows)
        if consolidation:
            check_consolidation(before, after, rows)
        started = phase("snapshot_verification")
        check_stats(old_frame, expected_stats(rows, replaced=False), "Old DataFrame pin after overwrite")
        report["after"] = check_stats(current_frame, expected_stats(rows, replaced=True), "Current snapshot")
        timings["snapshot_verification"] = perf_counter() - started

        receipt = catalog.reconcile(IDENTIFIER, operation)
        if not isinstance(receipt, WriteReceipt):
            raise RuntimeError("Expected a write receipt")
        require(
            receipt.rows == rows // 4
            and receipt.snapshot_id == after_pin["snapshot_id"]
            and receipt.table_uuid == after_pin["uuid"]
            and receipt.commit_id == str(operation),
            "Reconciliation does not identify the quarter overwrite",
        )
        started = phase("replay")
        writer.overwritePartitions()
        timings["replay"] = perf_counter() - started
        require(catalog.inspect(IDENTIFIER) == after_pin, "Replay changed table history or identity")
        require(catalog.reconcile(IDENTIFIER, operation) == receipt, "Replay changed the durable receipt")
        started = phase("replay_verification")
        replay = read_inventory(catalog, after_pin, mode, page_size, compare_legacy=False)
        require(file_map(replay.files) == file_map(after.files), "Replay changed physical file inventory")
        check_stats(old_frame, expected_stats(rows, replaced=False), "Old DataFrame pin after replay")
        check_stats(current_frame, expected_stats(rows, replaced=True), "Current DataFrame pin after replay")
        check_stats(spark.table(TABLE), expected_stats(rows, replaced=True), "Fresh current head after replay")
        timings["replay_verification"] = perf_counter() - started
        report["receipt"] = asdict(receipt)
        report["history_entries"] = len(after_pin["history"])
        report["scratch_bytes"] = sum(path.stat().st_size for path in work.rglob("*") if path.is_file())


def write_report(output: TextIO, report: dict[str, object]) -> None:
    json.dump(report, output, indent=2, sort_keys=True)
    output.write("\n")
    output.flush()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--rows", type=parse_rows, default=8192, help="Starting rows; 1M, 10M, 100M or a small multiple of 4"
    )
    parser.add_argument("--output", type=Path, required=True, help="New JSON report path (never overwritten)")
    parser.add_argument(
        "--work-root", type=Path, default=Path(gettempdir()), help="Existing parent for a private workspace"
    )
    parser.add_argument("--keep-work", action="store_true", help="Retain only this run's private workspace")
    parser.add_argument(
        "--inventory", choices=("pages", "files"), default="pages", help="Use files only for 0.50 baselines"
    )
    parser.add_argument("--page-size", type=int, default=8, help="Inventory page size (default: 8)")
    args = parser.parse_args(argv)
    if not args.work_root.is_dir() or not args.output.parent.is_dir():
        parser.error("work-root and the output parent must already be directories")
    if not 1 <= args.page_size <= 10_000:
        parser.error("page-size must be between 1 and 10000")
    if args.inventory == "pages" and not hasattr(Catalog, "file_pages"):
        parser.error("file_pages requires 0.51; use --inventory files for a 0.50 baseline")
    try:
        output = args.output.open("x", encoding="utf-8")
    except OSError as error:
        parser.error(f"cannot reserve new output file: {error}")
    started = perf_counter()
    report: dict[str, object] = {
        "version": 1,
        "status": "running",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "repark_version": version("repark-dotnet"),
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "dotnet_processor_count": os.environ.get("DOTNET_PROCESSOR_COUNT"),
        "rows": args.rows,
        "replacement_rows": args.rows // 4,
        "inventory_api": args.inventory,
        "page_size": args.page_size if args.inventory == "pages" else None,
        "single_create": True,
        "retained_workspace": None,
    }
    code = 0

    def terminate(*args: object) -> None:
        raise InterruptedError("Partition qualification interrupted")

    previous_handler = signal.signal(signal.SIGTERM, terminate)
    with output:
        try:
            with owned_work(args.work_root, args.keep_work) as work:
                report["retained_workspace"] = str(work) if args.keep_work else None
                qualify(work, args.rows, cast(InventoryMode, args.inventory), args.page_size, report)
            report["status"] = "passed"
            report["phase"] = "complete"
        except (Exception, KeyboardInterrupt) as error:
            code = 130 if isinstance(error, KeyboardInterrupt) else 1
            report["status"] = "failed"
            report["error"] = {"type": type(error).__name__, "message": str(error)}
            print(f"Qualification failed: {error}", file=sys.stderr, flush=True)
        finally:
            report["elapsed_seconds"] = perf_counter() - started
            write_report(output, report)
            signal.signal(signal.SIGTERM, previous_handler)
    print(json.dumps({"status": report["status"], "output": str(args.output.resolve())}), flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
