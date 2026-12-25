"""Measure installed native nested appends and retries against temporary local tables."""

from __future__ import annotations

import json
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
from benchmark_collection_reads import mask, offsets
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession

ROWS = 262_144


def fixture() -> pa.Table:
    ids = pa.array(range(ROWS + 1), type=pa.int64())
    details = pa.StructArray.from_arrays([ids, pc.multiply(ids, 5)], names=["code", "cost"], mask=mask(ids, 3))
    absent = mask(ids, 7)
    starts = offsets(absent, mask(ids, 24), 3)
    indices = pa.array(range(starts[-1].as_py()), type=pa.int64())
    items = pa.ListArray.from_arrays(starts, pc.if_else(mask(indices, 15), None, indices), mask=absent)
    absent = mask(ids, 21)
    starts = offsets(absent, mask(ids, 10), 2)
    keys = pa.array(range(starts[-1].as_py()), type=pa.int64())
    lookup = pa.MapArray.from_arrays(starts, keys, pc.if_else(mask(keys, 3), None, keys), mask=absent)
    return pa.table({"id": ids, "zone": pc.bit_wise_and(ids, 3), "details": details, "items": items, "lookup": lookup})


def measure(data: pa.Table, partitioned: bool, sample: int) -> None:
    with TemporaryDirectory() as directory, Session(timeout_seconds=180) as session:
        catalog = Catalog.local(Path(directory), name="local", write_namespaces=["lab"])
        catalog.create_namespace("lab")
        session.register_catalog("local", catalog)
        with SparkSession.builder.create() as spark:
            spark.register_catalog("local", catalog)
            writer = spark.createDataFrame(data.slice(0, 1)).writeTo("local.lab.events").using("iceberg")
            if partitioned:
                writer = writer.partitionedBy("zone")
            writer.create()
        pin = catalog.inspect("lab.events")["snapshot_id"]
        assert pin is not None
        operation = uuid4()
        payload = data.slice(1)
        elapsed = {}
        staging = {}
        native = {}
        for status, width in (("committed", 32_768), ("replayed", 8191)):
            start = perf_counter()
            frame = session.createDataFrame(payload.to_reader(max_chunksize=width))
            prepared = perf_counter()
            result = frame.write.iceberg(
                "local.lab.events", mode="append", expected_snapshot_id=pin, commit_id=operation
            )
            end = perf_counter()
            staging[status] = round(1000 * (prepared - start), 2)
            native[status] = round(1000 * (end - prepared), 2)
            elapsed[status] = round(1000 * (end - start), 2)
            assert result.status == status and result.rows == ROWS
        assert len(catalog.snapshots("lab.events")) == 2
        actual = session.read.iceberg("local.lab.events").toArrow()
        actual.validate(full=True)
        assert actual.take(pc.sort_indices(actual["id"])).equals(data)
        files = catalog.files("lab.events")
        print(
            json.dumps(
                {
                    "version": version("repark-dotnet"),
                    "rows": ROWS,
                    "sample": sample,
                    "partitioned": partitioned,
                    "elapsed_ms": elapsed,
                    "arrow_staging_ms": staging,
                    "write_call_ms": native,
                    "total_files": len(files),
                    "total_bytes": sum(file["file_size_in_bytes"] for file in files),
                    "all_values_match": True,
                }
            ),
            flush=True,
        )


if __name__ == "__main__":
    data = fixture()
    for sample in range(4):
        for partitioned in (False, True) if sample % 2 == 0 else (True, False):
            measure(data, partitioned, sample)
