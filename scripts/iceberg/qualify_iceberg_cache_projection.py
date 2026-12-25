"""Opt-in loopback study of Iceberg projection width, block size and cache pressure.

Uses the strict AWS emulator and native session helper from the scale qualification.
Run with an installed Release wheel under offline.sh and watch_resources.py.
All storage calls use the loopback emulator. See tools/benchmarks/iceberg-remote-cache.md.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import importlib.util
import json
import os
import shutil
import statistics
import sys
import threading
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
from typing import Any

import pyarrow as pa
from repark_dotnet.iceberg import Catalog, s3_storage
from repark_dotnet.spark.sql import SparkSession

_COUNTERS = ("ramHits", "diskHits", "misses", "evictions", "bytesFromRam", "bytesFromDisk", "bytesFromS3")


def _load_scale_module() -> ModuleType:
    path = Path(__file__).with_name("qualify_aws_scale_and_cache.py")
    spec = importlib.util.spec_from_file_location("_qualify_cache_projection_scale", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _delta(after: dict[str, int], before: dict[str, int]) -> dict[str, int]:
    return {key: value - before.get(key, 0) for key, value in after.items()}


def _build_fixture(rows: int, payload_columns: int) -> tuple[pa.Table, dict[str, object], str]:
    """Nullable high-entropy payloads keep the compressed table wider than its key projection."""
    metrics = [None if i % 17 == 0 else i % 1009 - 504 for i in range(rows)]
    columns: dict[str, Any] = {
        "id": pa.array(range(rows), pa.int64()),
        "metric": pa.array(metrics, pa.int64()),
    }
    expected: dict[str, object] = {
        "n": rows,
        "id_sum": rows * (rows - 1) // 2,
        "metric_sum": sum(value for value in metrics if value is not None),
    }
    digest = hashlib.sha256(f"sha512-hex-null-29-v1:{rows}:{payload_columns}".encode())
    for column in range(payload_columns):
        name = f"payload_{column:02d}"
        values = [None if i % 29 == 0 else hashlib.sha512(f"{column}:{i}".encode()).hexdigest() for i in range(rows)]
        present = [value for value in values if value is not None]
        for value in present:
            digest.update(value.encode())
        columns[name] = pa.array(values, pa.string())
        expected[f"{name}_min"] = min(present)
        expected[f"{name}_max"] = max(present)
        expected[f"{name}_length"] = len(present) * 128
    return pa.table(columns), expected, digest.hexdigest()


def _projection(table: str, width: str, payload_columns: int, expected: dict[str, object]) -> tuple[str, pa.Table]:
    expressions = ["COUNT(*) AS n", "SUM(id) AS id_sum", "SUM(metric) AS metric_sum"]
    fields = [pa.field(name, pa.int64()) for name in ("n", "id_sum", "metric_sum")]
    if width == "wide":
        for column in range(payload_columns):
            name = f"payload_{column:02d}"
            expressions.extend(
                (f"MIN({name}) AS {name}_min", f"MAX({name}) AS {name}_max", f"SUM(LENGTH({name})) AS {name}_length")
            )
            fields.extend(
                (
                    pa.field(f"{name}_min", pa.string()),
                    pa.field(f"{name}_max", pa.string()),
                    pa.field(f"{name}_length", pa.int64()),
                )
            )
    schema = pa.schema(fields)
    result = pa.Table.from_pylist([{name: expected[name] for name in schema.names}], schema=schema)
    return f"SELECT {', '.join(expressions)} FROM {table}", result


def _check_result(actual: pa.Table, expected: pa.Table, reference_schema: pa.Schema | None) -> pa.Schema:
    # Check every timed action against independent values and the uncached Arrow schema.
    if actual.column_names != expected.column_names or actual.schema.types != expected.schema.types:
        raise AssertionError(f"Result types differ: {actual.schema} != {expected.schema}")
    if actual.to_pylist() != expected.to_pylist():
        raise AssertionError("Cached/uncached result differs from deterministic fixture aggregates")
    if reference_schema is not None and not actual.schema.equals(reference_schema, check_metadata=False):
        raise AssertionError("Cached result schema differs from the uncached reference")
    return actual.schema


def _validate_settings(
    rows: int, runs: int, payload_columns: int, block_sizes: tuple[int, ...], memory_bytes: int, disk_bytes: int
) -> None:
    if rows < 2 or runs < 1 or payload_columns < 1 or not block_sizes:
        raise ValueError("Require rows >= 2, runs >= 1, payload_columns >= 1 and at least one block size")
    if len(set(block_sizes)) != len(block_sizes):
        raise ValueError("Block sizes must be distinct")
    for size in block_sizes:
        if not 64 << 10 <= size <= 16 << 20:
            raise ValueError("Block sizes must be between 64 KiB and 16 MiB")
        if size + 64 > memory_bytes // 2 or size > disk_bytes // 2:
            raise ValueError("RAM and disk budgets must admit each block under the existing half-budget entry limit")


def run_projection_cache_qualification(
    *,
    rows: int = 65_536,
    runs: int = 2,
    payload_columns: int = 8,
    block_sizes: tuple[int, ...] = (64 << 10, 2 << 20),
    memory_bytes: int = 8 << 20,
    disk_bytes: int = 16 << 20,
    allow_small_dataset: bool = False,
    wheel_sha256: str | None = None,
    trace_parquet_ranges: bool = False,
) -> dict[str, Any]:
    """Compare narrow/wide reads of one immutable Glue table, alternating cached/uncached order."""
    _validate_settings(rows, runs, payload_columns, block_sizes, memory_bytes, disk_bytes)
    scale = _load_scale_module()
    mod = scale._load_aws_loopback_module()
    state = mod._AwsLoopbackState(strict_s3_tables_wire=True)
    server = mod._LoopbackHttpServer(("127.0.0.1", 0), mod._make_handler(state))
    base = f"http://127.0.0.1:{int(server.server_address[1])}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with TemporaryDirectory(prefix="qe-cache-projection-") as temporary:
            root = Path(temporary)
            scratch, spill, caches = (root / name for name in ("scratch", "spill", "cache"))
            for directory in (scratch, spill, caches, root / "journal"):
                directory.mkdir()
            updates = {
                "AWS_ACCESS_KEY_ID": mod.LOOPBACK_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": mod.LOOPBACK_SECRET_KEY,
                "AWS_SESSION_TOKEN": mod.LOOPBACK_SESSION_TOKEN,
                "REPARK_ICEBERG_S3_ORIGIN": f"{base}/",
                "REPARK_ICEBERG_GLUE_ORIGIN": f"{base}/",
                "REPARK_ICEBERG_GLUE_CATALOG_ID": mod.ACCOUNT_ID,
                "REPARK_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([f"s3://{mod.WAREHOUSE_BUCKET}/"]),
                "REPARK_ICEBERG_SCRATCH_ROOT": str(scratch),
                "REPARK_ICEBERG_REST_JOURNAL": str(root / "journal"),
                "REPARK_ICEBERG_REMOTE_CATALOG_WRITE": "1",
                "REPARK_ICEBERG_CACHE_ROOT": str(caches),
                "REPARK_ICEBERG_CACHE_MAX_BYTES": str(disk_bytes),
                "REPARK_ICEBERG_CACHE_ENABLED": "0",
            }
            previous = {key: os.environ.get(key) for key in updates}
            os.environ.update(updates)
            try:
                storage = s3_storage(
                    endpoint=f"{base}/",
                    region=mod.REGION,
                    allowed_locations=[f"s3://{mod.WAREHOUSE_BUCKET}/"],
                    scratch_directory=scratch,
                    force_path_style=True,
                )
                catalog = Catalog.glue(
                    region=mod.REGION,
                    catalog_id=mod.ACCOUNT_ID,
                    warehouse=f"s3://{mod.WAREHOUSE_BUCKET}/cache-projection/",
                    storage=storage,
                    endpoint=f"{base}/",
                    use_rest=False,
                    write_namespaces=("projection",),
                )
                catalog.create_namespace("projection")

                def open_session(cache: Path | None, block_size: int) -> SparkSession:
                    return scale._open_spark(
                        catalog_alias="glue",
                        catalog=catalog,
                        spill_dir=spill,
                        max_memory_bytes=256 << 20,
                        cache_enabled=cache is not None,
                        cache_dir=cache,
                        cache_memory_bytes=memory_bytes,
                        cache_disk_bytes=disk_bytes,
                        cache_block_bytes=block_size,
                    )

                seed, expected, fixture_sha256 = _build_fixture(rows, payload_columns)
                table = "glue.projection.wide"
                with open_session(None, block_sizes[0]) as setup:
                    setup.createDataFrame(seed).createOrReplaceTempView("seed")
                    setup.sql(
                        f"CREATE TABLE {table} USING iceberg TBLPROPERTIES ('format-version'='2') AS SELECT * FROM seed"
                    )
                del seed
                with state.lock:
                    data_objects = {key: data for key, data in state.s3_objects.items() if key[1].endswith(".parquet")}
                data_sizes = [len(data) for data in data_objects.values()]
                range_objects = mod._ParquetRangeObjects(data_objects) if trace_parquet_ranges else None
                del data_objects
                data_bytes = sum(data_sizes)
                exceeds_both = data_bytes > max(memory_bytes, disk_bytes)
                if not exceeds_both and not allow_small_dataset:
                    raise AssertionError(
                        f"Compressed dataset ({data_bytes} bytes) must exceed RAM ({memory_bytes}) and disk "
                        f"({disk_bytes}) budgets; increase --rows or --payload-columns"
                    )
                cases: list[dict[str, Any]] = []
                for block_size in block_sizes:
                    for width in ("narrow", "wide"):
                        sql, expected_result = _projection(table, width, payload_columns, expected)
                        reference_schema: pa.Schema | None = None
                        rounds: list[dict[str, Any]] = []
                        sample_traces: dict[str, Any] = {}

                        def measure(
                            spark: SparkSession, prior_stats: dict[str, int], action: str
                        ) -> tuple[dict[str, Any], dict[str, int]]:
                            nonlocal reference_schema
                            before = state.traffic_snapshot()
                            trace = mod._ParquetRangeTrace(range_objects) if range_objects is not None else None
                            if trace is not None:
                                with state.lock:
                                    state.parquet_range_trace = trace
                            try:
                                start = time.perf_counter()
                                actual = spark.sql(sql).toArrow()
                                elapsed_ms = (time.perf_counter() - start) * 1000
                            finally:
                                if trace is not None:
                                    with state.lock:
                                        state.parquet_range_trace = None
                            if trace is not None:
                                sample_traces[action] = trace
                            reference_schema = _check_result(actual, expected_result, reference_schema)
                            transfer = _delta(state.traffic_snapshot(), before)
                            # This RPC follows the timer: it cannot start the first-query worker early.
                            stats = spark.cache_stats()
                            counters = {key: int(stats.get(key, 0)) for key in _COUNTERS}
                            return {
                                "elapsed_ms": round(elapsed_ms, 3),
                                "traffic": transfer,
                                "cache_enabled": bool(stats.get("enabled", False)),
                                "cache_counter_delta": _delta(counters, prior_stats),
                                "cache_occupancy": {
                                    key: int(stats.get(key, 0))
                                    for key in ("ramBytes", "diskBytes", "ramEntries", "diskEntries")
                                },
                            }, counters

                        def uncached() -> dict[str, Any]:
                            with open_session(None, block_size) as spark:
                                first, stats = measure(spark, {}, "uncached_fresh")
                                second, _ = measure(spark, stats, "uncached_second")
                            return {"uncached_fresh": first, "uncached_second": second}

                        def cached(cache: Path) -> dict[str, Any]:
                            cache.mkdir()  # Every cold action has a new empty persistent cache.
                            try:
                                with open_session(cache, block_size) as spark:
                                    cold, stats = measure(spark, {}, "cold_cache")
                                    ram, _ = measure(spark, stats, "ram_revisit")
                                with open_session(cache, block_size) as spark:
                                    disk, _ = measure(spark, {}, "disk_revisit_fresh")
                                return {"cold_cache": cold, "ram_revisit": ram, "disk_revisit_fresh": disk}
                            finally:
                                shutil.rmtree(cache)

                        for index in range(runs):
                            sample_traces.clear()
                            cache = caches / f"{block_size}-{width}-{index}"
                            order = ["uncached", "cached"] if index % 2 == 0 else ["cached", "uncached"]
                            samples: dict[str, Any] = {}
                            for name in order:
                                samples.update(uncached() if name == "uncached" else cached(cache))
                            for mode, sample in samples.items():
                                if trace_parquet_ranges:
                                    trace_summary = sample_traces[mode].summary(sample_traces["uncached_fresh"])
                                    if not trace_summary["reference_comparison_complete"]:
                                        raise AssertionError(
                                            "Parquet interval trace exceeded a bound or changed object identity"
                                        )
                                    if trace_summary["served_bytes"] != sample["traffic"]["parquet_payload_bytes"]:
                                        raise AssertionError(
                                            "Parquet intervals disagree with independently counted response bytes"
                                        )
                                    if trace_summary["captured_requests"] != sample["traffic"]["parquet_get_requests"]:
                                        raise AssertionError(
                                            "Parquet intervals disagree with independently counted GETs"
                                        )
                                    sample["parquet_ranges"] = trace_summary
                                if sample["cache_enabled"] == mode.startswith("uncached"):
                                    raise AssertionError(f"Unexpected cache enablement in {mode}")
                                if mode in ("uncached_fresh", "uncached_second", "cold_cache"):
                                    if sample["traffic"]["parquet_payload_bytes"] <= 0:
                                        raise AssertionError(f"No independently measured Parquet traffic in {mode}")
                            rounds.append({"order": order, "samples": samples})
                        medians = {
                            mode: statistics.median(round_["samples"][mode]["elapsed_ms"] for round_ in rounds)
                            for mode in rounds[0]["samples"]
                        }
                        cold_bytes = statistics.median(
                            round_["samples"]["cold_cache"]["traffic"]["parquet_payload_bytes"] for round_ in rounds
                        )
                        uncached_bytes = statistics.median(
                            round_["samples"]["uncached_fresh"]["traffic"]["parquet_payload_bytes"] for round_ in rounds
                        )
                        cases.append(
                            {
                                "projection": width,
                                "projected_columns": 2 + (payload_columns if width == "wide" else 0),
                                "block_size_bytes": block_size,
                                "sql": sql,
                                "result_schema": str(reference_schema),
                                "expected_result": expected_result.to_pylist(),
                                "rounds": rounds,
                                "median_ms": medians,
                                "cold_parquet_bytes_vs_uncached_ratio": cold_bytes / uncached_bytes
                                if uncached_bytes
                                else None,
                                "cold_vs_uncached_fresh_ratio": medians["cold_cache"] / medians["uncached_fresh"],
                                "ram_vs_uncached_second_ratio": medians["ram_revisit"] / medians["uncached_second"],
                                "disk_vs_uncached_fresh_ratio": medians["disk_revisit_fresh"]
                                / medians["uncached_fresh"],
                            }
                        )
                return {
                    "status": "passed",
                    "repark_version": importlib.metadata.version("repark-dotnet"),
                    "git_revision": scale._git_revision(),
                    "wheel_sha256": wheel_sha256,
                    "rows": rows,
                    "payload_columns": payload_columns,
                    "fixture_sha256": fixture_sha256,
                    "parquet_data_bytes": data_bytes,
                    "parquet_data_files": len(data_sizes),
                    "memory_cache_bytes": memory_bytes,
                    "disk_cache_bytes": disk_bytes,
                    "dataset_exceeds_both_caches": exceeds_both,
                    "paired_runs": runs,
                    "cases": cases,
                    "execution_parallelism": 4,
                    "parquet_parallelism": 4,
                    "tracked_memory_limit_bytes": 256 << 20,
                    "spill_limit_bytes": 2 << 30,
                    "cache_validation_mode": "immutable",
                    "catalog_head_ttl_seconds": 0,
                    **(
                        {
                            "parquet_range_tracing": {
                                "max_objects": 16,
                                "max_requests_per_action": 8192,
                                "interval_convention": "half-open [start, stop), in object bytes",
                                "payload_region": "bytes between the magic header and footer, including indexes and padding",
                                "reference": "uncached_fresh in the same round, projection and block-size case",
                                "object_identity": "private bucket/key equality plus exact content, length and SHA-256",
                                "objects": list(range_objects.metadata.values()),
                                "request_classification": "intersects uncached reference regions; mixed requests have no causal attribution",
                                "timing": "tracing is inside timed actions; use a separate untraced run for latency comparisons",
                            }
                        }
                        if range_objects is not None
                        else {}
                    ),
                    "limitations": [
                        "Loopback latency and bandwidth do not model a live provider.",
                        "RAM and disk revisits can fetch from S3 under pressure; inspect actual traffic and hit deltas.",
                        "RAM revisit uses both configured cache tiers; the fresh disk revisit starts with empty RAM.",
                        "Evictions count RAM entries only; disk occupancy excludes SQLite and filesystem overhead.",
                        "Timers include SQL planning and Arrow output; fresh actions include worker start and JIT.",
                        "GC, managed allocation, pinned historical snapshots, recovery and concurrent clients are unmeasured.",
                    ],
                }
            finally:
                for key, value in previous.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=65_536)
    parser.add_argument("--runs", type=int, default=2)
    parser.add_argument("--payload-columns", type=int, default=8)
    parser.add_argument("--block-size-kib", type=int, nargs="+", default=[64, 2048])
    parser.add_argument("--memory-mib", type=int, default=8)
    parser.add_argument("--disk-mib", type=int, default=16)
    parser.add_argument(
        "--allow-small-dataset", action="store_true", help="Smoke controls only; report marks missing pressure"
    )
    parser.add_argument("--wheel-sha256", default=None)
    parser.add_argument(
        "--trace-parquet-ranges",
        action="store_true",
        help="Bounded anonymous HTTP range accounting; affects timed actions",
    )
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)
    report = run_projection_cache_qualification(
        rows=args.rows,
        runs=args.runs,
        payload_columns=args.payload_columns,
        block_sizes=tuple(value << 10 for value in args.block_size_kib),
        memory_bytes=args.memory_mib << 20,
        disk_bytes=args.disk_mib << 20,
        allow_small_dataset=args.allow_small_dataset,
        wheel_sha256=args.wheel_sha256,
        trace_parquet_ranges=args.trace_parquet_ranges,
    )
    serialized = json.dumps(report, indent=2)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(serialized + "\n", encoding="utf-8")
    print(serialized)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
