"""Compare native readers on the same historical Iceberg snapshot in a temporary local catalog."""

from __future__ import annotations

import argparse
import json
import tempfile
from collections.abc import Iterator
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import polars as pl
import pyarrow as pa
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog

NAME = "bench.events"
SCHEMA = pa.schema([("k", pa.int64()), ("v", pa.int64())])


def batches(rows: int) -> Iterator[pa.RecordBatch]:
    for start in range(0, rows, 65536):
        values = range(start, min(start + 65536, rows))
        yield pa.record_batch([[i % 128 for i in values], values], schema=SCHEMA)


def expected(rows: int) -> list[tuple[int, int, int]]:
    start = rows // 2
    result = []
    for k in range(128):
        first = start + (k - start) % 128
        if first < rows:
            count = (rows - first + 127) // 128
            result.append((k, count, count * (first + 64 * (count - 1))))
    return result


def compare(root: Path, rows: int, samples: int, workers: int) -> dict[str, object]:
    catalog = Catalog.local(root, write_namespaces=["bench"])
    catalog.create_namespace("bench")
    with Session() as writer:
        writer.register_catalog("local", catalog)
        with pa.RecordBatchReader.from_batches(SCHEMA, batches(rows)) as reader:
            pin = (
                writer.createDataFrame(reader)
                .write.iceberg("local." + NAME, mode="create", expected_snapshot_id=None, commit_id=uuid4())
                .snapshot_id
            )
        if pin is None:
            raise ValueError("Missing initial Iceberg snapshot")
        current = (
            writer.createDataFrame([(-1, rows)], SCHEMA)
            .write.iceberg("local." + NAME, mode="append", expected_snapshot_id=pin, commit_id=uuid4())
            .snapshot_id
        )
    if pin == current:
        raise ValueError("Expected the table to advance before reading")

    # Use one native manifest planner for both readers. This benchmark generates no delete files.
    def pinned_paths() -> list[str]:
        files = catalog.files(NAME, snapshot_id=pin)
        if not files or any(file["content"] != 0 for file in files):
            raise ValueError("This comparison requires a nonempty data-only snapshot")
        return [unquote(urlsplit(file["file_path"]).path) for file in files]

    oracle = expected(rows)
    times: dict[str, list[float]] = {"repark_dotnet": [], "polars": []}
    sql = f"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM events WHERE v >= {rows // 2} GROUP BY k ORDER BY k"
    with Session(
        reuse_worker=True, reuse_parquet_pages=False, parquet_parallelism=workers, execution_parallelism=workers
    ) as session:
        session.register_catalog("local", catalog)
        for i in range(samples + 1):
            for engine in list(times)[:: (-1) ** i]:
                start = perf_counter()
                if engine == "repark_dotnet":
                    frame = session.read.iceberg("local." + NAME, snapshot_id=pin, reader="native")
                    frame.createOrReplaceTempView("events")
                    result = [(r["k"], r["n"], r["total"]) for r in session.sql(sql).collect()]
                else:
                    result = (
                        pl.scan_parquet(pinned_paths())
                        .filter(pl.col("v") >= rows // 2)
                        .group_by("k")
                        .agg(pl.len().alias("n"), pl.col("v").sum().alias("total"))
                        .sort("k")
                        .collect()
                        .rows()
                    )
                times[engine].append(perf_counter() - start)
                if result != oracle:
                    raise ValueError(f"{engine} returned incorrect counts, sums or order for snapshot {pin}")
    return {
        "verified": True,
        "rows": rows,
        "workers_requested": workers,
        "snapshot_id": str(pin),
        "current_snapshot_id": str(current),
        "sql": sql,
        "versions": {name: version(name) for name in ("repark-dotnet", "pyarrow", "polars")},
        "polars_iceberg_planner": "RePark .NET .NET manifest planning + Polars scan_parquet",
        "scope": "Local catalog load, snapshot planning, native reads, execution and ordered Python tuples. Alternating order.",
        "first_seconds": {name: values[0] for name, values in times.items()},
        "warm_seconds": {name: values[1:] for name, values in times.items()},
        "warm_median_seconds": {name: median(values[1:]) for name, values in times.items()},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=4)
    args = parser.parse_args()
    if not 1 <= args.rows <= 100_000_000 or args.samples < 1:
        parser.error("rows must be between 1 and 100 million and samples must be positive")
    if pl.thread_pool_size() != args.workers:
        parser.error("Set POLARS_MAX_THREADS to match --workers before launching Python")
    with tempfile.TemporaryDirectory() as folder:
        print(json.dumps(compare(Path(folder), args.rows, args.samples, args.workers), indent=2))


if __name__ == "__main__":
    main()
