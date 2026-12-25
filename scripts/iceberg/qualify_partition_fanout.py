"""Opt-in, create-only Iceberg partition fanout comparison for installed wheels.

Run the same command under each wheel, using a new report path each time::

    python scripts/iceberg/qualify_partition_fanout.py --rows 1000000 --partitions 128 --output /tmp/fanout-128.json

Repeat explicitly with 512 and 1024 partitions. The default is a tiny smoke run.
Use --payload utf8 for nullable Unicode or --payload binary for raw bytes. Compare the same payload under
each installed wheel. The default fixed-width fixture remains id/zone only.
Fixture staging, catalog setup and all verification are outside the create timer.
Use scripts/ci/watch_resources.py around explicit scale runs for resource evidence.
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
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory, gettempdir, mkdtemp
from time import perf_counter
from typing import Literal, TextIO
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from repark_dotnet.iceberg import Catalog, IcebergFileInfo, TableInspection
from repark_dotnet.spark.sql import DataFrame, SparkSession
from repark_dotnet.spark.sql import functions as F

BATCH_ROWS = 8192
TABLE = "qualification.ns.partition_fanout"
IDENTIFIER = "ns.partition_fanout"
Payload = Literal["fixed-width", "utf8", "binary"]


@dataclass(frozen=True)
class ZoneStats:
    count: int
    sum: int
    min: int
    max: int


@dataclass
class RowMembership:
    """Exact physical membership with one bit per fixture id, outside the timer."""

    rows: int
    partitions: int
    seen: bytearray = field(init=False, repr=False)
    count: int = field(init=False, default=0)

    def __post_init__(self) -> None:
        self.seen = bytearray((self.rows + 7) // 8)

    def check(self, ids: list[int], zone: int) -> None:
        for value in ids:
            require(0 <= value < self.rows, "Physical id is outside the fixture")
            require(value % self.partitions == zone, "Physical id belongs to a different zone")
            byte, bit = divmod(value, 8)
            mask = 1 << bit
            require(not self.seen[byte] & mask, "Physical fixture id occurs more than once")
            self.seen[byte] |= mask
            self.count += 1


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def positive_int(value: str) -> int:
    try:
        result = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a positive integer") from None
    if result < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return result


def input_schema(payload: Payload = "fixed-width") -> pa.Schema:
    fields = [pa.field("id", pa.int64(), nullable=False), pa.field("zone", pa.int32(), nullable=False)]
    if payload != "fixed-width":
        fields.append(pa.field("label", pa.binary() if payload == "binary" else pa.string(), nullable=True))
    return pa.schema(fields)


def label(value: int, payload: Payload = "utf8") -> str | bytes | None:
    if payload == "binary":
        return None if value % 11 == 0 else b"" if value % 13 == 0 else b"\x00\xff" + value.to_bytes(8, "little")
    return None if value % 11 == 0 else "" if value % 13 == 0 else f"é / {value} / 雪"


def fixture_batches(rows: int, partitions: int, payload: Payload = "fixed-width") -> Iterator[pa.RecordBatch]:
    """Allocate only one fixed-size batch; adjacent ids visit successive zones."""
    schema = input_schema(payload)
    for start in range(0, rows, BATCH_ROWS):
        stop = min(start + BATCH_ROWS, rows)
        arrays = [
            pa.array(range(start, stop), type=pa.int64()),
            pa.array([i % partitions for i in range(start, stop)], type=pa.int32()),
        ]
        if payload != "fixed-width":
            arrays.append(pa.array([label(i, payload) for i in range(start, stop)], type=schema.field(2).type))
        yield pa.RecordBatch.from_arrays(arrays, schema=schema)


def expected_stats(rows: int, partitions: int) -> dict[int, ZoneStats]:
    result: dict[int, ZoneStats] = {}
    for zone in range(min(rows, partitions)):
        count = (rows - 1 - zone) // partitions + 1
        maximum = zone + (count - 1) * partitions
        result[zone] = ZoneStats(count, count * (zone + maximum) // 2, zone, maximum)
    return result


def check_stats(frame: DataFrame, expected: dict[int, ZoneStats]) -> dict[int, ZoneStats]:
    grouped = (
        frame.groupBy("zone")
        .agg(F.count("*").alias("n"), F.sum("id").alias("s"), F.min("id").alias("lo"), F.max("id").alias("hi"))
        .collect()
    )
    actual = {int(row.zone): ZoneStats(int(row.n), int(row.s), int(row.lo), int(row.hi)) for row in grouped}
    require(len(grouped) == len(actual) and actual == expected, "Logical per-zone count/sum/min/max differ")
    return actual


def stats_digest(stats: dict[int, ZoneStats]) -> str:
    payload = [[zone, *asdict(values).values()] for zone, values in sorted(stats.items())]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()


def local_data_path(location: str, warehouse: Path) -> Path:
    uri = urlsplit(location)
    require(uri.scheme in ("", "file") and uri.netloc in ("", "localhost"), "Expected a local data file")
    require(not uri.query and not uri.fragment, "Unexpected query or fragment in data file path")
    path = Path(unquote(uri.path)).resolve(strict=True)
    require(path.is_relative_to(warehouse.resolve(strict=True)), "Data file escaped the owned warehouse")
    return path


def physical_file_stats(
    path: Path, file: IcebergFileInfo, payload: Payload = "fixed-width", membership: RowMembership | None = None
) -> tuple[int, ZoneStats]:
    require(path.stat().st_size == file["file_size_in_bytes"], "Physical file size differs from inventory")
    zone: int | None = None
    result: ZoneStats | None = None
    with pq.ParquetFile(path) as parquet:
        require(
            parquet.schema_arrow.equals(input_schema(payload), check_metadata=False),
            "Physical schema differs from the selected fixture",
        )
        require(parquet.metadata.num_rows == file["record_count"], "Parquet footer row count differs from inventory")
        for batch in parquet.iter_batches(batch_size=BATCH_ROWS):
            ids, zones = batch.column(0), batch.column(1)
            require(
                batch.num_rows > 0 and ids.null_count == zones.null_count == 0, "Unexpected empty/null physical batch"
            )
            lo_zone, hi_zone = int(pc.min(zones).as_py()), int(pc.max(zones).as_py())
            require(lo_zone == hi_zone and zone in (None, lo_zone), "Physical data file contains multiple zones")
            zone = lo_zone
            values = ids.to_pylist()
            if membership is not None:
                membership.check(values, zone)
            if payload != "fixed-width":
                require(
                    batch.column(2).to_pylist() == [label(value, payload) for value in values], "Physical labels differ"
                )
            part = ZoneStats(
                batch.num_rows, int(pc.sum(ids).as_py()), int(pc.min(ids).as_py()), int(pc.max(ids).as_py())
            )
            result = part if result is None else combine_stats(result, part)
    require(result is not None and zone is not None, "Expected a nonempty physical data file")
    if result is None or zone is None:
        raise RuntimeError("Missing physical rows")
    require(result.count == file["record_count"], "Physical rows read differ from inventory")
    return zone, result


def combine_stats(left: ZoneStats, right: ZoneStats) -> ZoneStats:
    return ZoneStats(left.count + right.count, left.sum + right.sum, min(left.min, right.min), max(left.max, right.max))


def verify_inventory(
    catalog: Catalog,
    pin: TableInspection,
    warehouse: Path,
    expected: dict[int, ZoneStats],
    payload: Payload = "fixed-width",
) -> dict[str, object]:
    snapshot = pin["snapshot_id"]
    if snapshot is None:
        raise RuntimeError("Expected a committed snapshot")
    seen: set[Path] = set()
    actual: dict[int, ZoneStats] = {}
    zone_files: dict[int, int] = {}
    records = file_bytes = pages_read = max_file_rows = 0
    rows = sum(stats.count for stats in expected.values())
    membership = RowMembership(rows, len(expected))
    digest = hashlib.sha256()
    with catalog.file_pages(IDENTIFIER, snapshot_id=snapshot, page_size=128) as pages:
        require((pages.table_uuid, pages.snapshot_id) == (pin["uuid"], snapshot), "Inventory pin changed")
        for page in pages:
            require(0 < len(page) <= 128, "Unexpected inventory page size")
            pages_read += 1
            for file in page:
                require(
                    file["content"] == 0 and file["record_count"] > 0 and file["file_format"].upper() == "PARQUET",
                    "Expected nonempty Parquet data files only",
                )
                path = local_data_path(file["file_path"], warehouse)
                require(path not in seen, "Inventory contains duplicate physical paths")
                seen.add(path)
                zone, stats = physical_file_stats(path, file, payload, membership)
                require(zone in expected, "Unexpected physical zone")
                actual[zone] = combine_stats(actual[zone], stats) if zone in actual else stats
                zone_files[zone] = zone_files.get(zone, 0) + 1
                records += file["record_count"]
                file_bytes += file["file_size_in_bytes"]
                max_file_rows = max(max_file_rows, file["record_count"])
                digest.update(json.dumps(file, sort_keys=True, separators=(",", ":")).encode() + b"\n")
        require((pages.table_uuid, pages.snapshot_id) == (pin["uuid"], snapshot), "Inventory pin changed")
    require(records == rows, "Inventory row total differs from fixture")
    require(membership.count == rows, "Physical fixture ids are missing")
    require(actual == expected, "Physical per-zone count/sum/min/max differ")
    result: dict[str, object] = {
        "table_uuid": pin["uuid"],
        "snapshot_id": snapshot,
        "page_count": pages_read,
        "file_count": len(seen),
        "record_count": records,
        "file_bytes": file_bytes,
        "max_file_rows": max_file_rows,
        "file_inventory_sha256": digest.hexdigest(),
        "physical_rows_read": sum(stats.count for stats in actual.values()),
        "physical_zones": len(actual),
        "min_files_per_zone": min(zone_files.values()),
        "max_files_per_zone": max(zone_files.values()),
        "physical_zone_stats_sha256": stats_digest(actual),
        "physical_files_homogeneous": True,
        "physical_row_membership_exact": True,
    }
    if payload != "fixed-width":
        # Exact labels and complete id membership establish these counts; 143 is lcm(11, 13).
        result["physical_labels"] = {
            "exact": True,
            "count": membership.count,
            "null_count": (rows + 10) // 11,
            "empty_count": (rows + 12) // 13 - (rows + 142) // 143,
        }
    return result


@contextmanager
def owned_work(parent: Path, keep: bool) -> Iterator[Path]:
    if keep:
        yield Path(mkdtemp(prefix="repark-iceberg-fanout-", dir=parent))
    else:
        with TemporaryDirectory(prefix="repark-iceberg-fanout-", dir=parent) as root:
            yield Path(root)


def qualify(
    work: Path, rows: int, partitions: int, report: dict[str, object], payload: Payload = "fixed-width"
) -> None:
    warehouse = work / "warehouse"
    warehouse.mkdir()
    expected = expected_stats(rows, partitions)

    def phase(name: str) -> None:
        report["phase"] = name
        print(f"{name}: {rows:,} rows / {partitions:,} partitions", file=sys.stderr, flush=True)

    with SparkSession.builder.create() as spark:
        catalog = Catalog.local(warehouse, write_namespaces=["ns"])
        catalog.create_namespace("ns")
        spark.register_catalog("qualification", catalog)
        phase("fixture")
        with pa.RecordBatchReader.from_batches(
            input_schema(payload), fixture_batches(rows, partitions, payload)
        ) as reader:
            frame = spark.createDataFrame(reader)
        writer = frame.writeTo(TABLE).partitionedBy("zone")
        phase("create")
        started = perf_counter()
        writer.create()
        report["seconds"] = {"create": perf_counter() - started}
        pin = catalog.inspect(IDENTIFIER)
        require(len(pin["history"]) == 1, "One create must publish exactly one snapshot")
        phase("logical_verification")
        logical = check_stats(spark.table(TABLE), expected)
        report["logical_zone_stats_sha256"] = stats_digest(logical)
        phase("physical_verification")
        report["inventory"] = verify_inventory(catalog, pin, warehouse, expected, payload)
        require(catalog.inspect(IDENTIFIER) == pin, "Table identity or snapshot changed during verification")
        report["verified_zones"] = len(expected)
        report["verified_statistics"] = ["count", "sum", "min", "max"]


def write_report(output: TextIO, report: dict[str, object]) -> None:
    json.dump(report, output, separators=(",", ":"), sort_keys=True, allow_nan=False)
    output.write("\n")
    output.flush()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--rows", type=positive_int, default=BATCH_ROWS, help="Input rows, up to 100000000 (default: 8192)"
    )
    parser.add_argument(
        "--partitions", type=positive_int, default=128, help="Distinct zones; at most rows and 1024 (default: 128)"
    )
    parser.add_argument(
        "--payload",
        choices=("fixed-width", "utf8", "binary"),
        default="fixed-width",
        help="Fixture payload (default: fixed-width)",
    )
    parser.add_argument("--output", type=Path, required=True, help="New compact JSON report path; never overwritten")
    parser.add_argument(
        "--work-root", type=Path, default=Path(gettempdir()), help="Existing parent for a private workspace"
    )
    parser.add_argument("--keep-work", action="store_true", help="Retain this run's private workspace for inspection")
    args = parser.parse_args(argv)
    if args.rows > 100_000_000 or args.partitions > min(args.rows, 1024):
        parser.error("rows must be at most 100000000; partitions must be at most rows and 1024")
    if not args.work_root.is_dir() or not args.output.parent.is_dir():
        parser.error("work-root and output parent must already be directories")
    try:
        output = args.output.open("x", encoding="utf-8")
    except OSError as error:
        parser.error(f"cannot reserve new output file: {error}")
    report: dict[str, object] = {
        "version": 1,
        "status": "running",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "repark_version": version("repark-dotnet"),
        "pyarrow_version": pa.__version__,
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "dotnet_processor_count": os.environ.get("DOTNET_PROCESSOR_COUNT"),
        "rows": args.rows,
        "partitions": args.partitions,
        "payload": args.payload,
        "input_batch_rows": BATCH_ROWS,
        "input_order": "id ascending; zone = id % partitions",
        "input_types": {
            "id": "int64",
            "zone": "int32",
            **({"label": args.payload + "?"} if args.payload != "fixed-width" else {}),
        },
        "single_create": True,
        "timed_operation": "WriterV2.create only; fixture staging and verification excluded",
        "retained_workspace": None,
    }
    started = perf_counter()
    code = 0

    def terminate(*args: object) -> None:
        raise InterruptedError("Fanout qualification interrupted")

    previous_handler = signal.signal(signal.SIGTERM, terminate)
    with output:
        try:
            with owned_work(args.work_root, args.keep_work) as work:
                report["retained_workspace"] = str(work) if args.keep_work else None
                qualify(work, args.rows, args.partitions, report, args.payload)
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
