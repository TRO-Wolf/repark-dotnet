"""Measure nested Arrow partition fanout and physical row groups in a temporary warehouse."""

from __future__ import annotations

import json
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from benchmark_nested_writes import fixture
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession

ROWS = 32_768
TABLE = "local.lab.events"


def measure(source: pa.Table, partitions: int, width: int, sample: int) -> None:
    data = source.set_column(1, "zone", pc.bit_wise_and(source["id"], partitions - 1))
    with TemporaryDirectory() as root, Session(timeout_seconds=180) as session:
        catalog = Catalog.local(Path(root), name="local", write_namespaces=["lab"])
        catalog.create_namespace("lab")
        session.register_catalog("local", catalog)
        with SparkSession.builder.create() as spark:
            spark.register_catalog("local", catalog)
            spark.createDataFrame(data.slice(0, 1)).writeTo(TABLE).using("iceberg").partitionedBy("zone").create()
        pin = catalog.inspect("lab.events")["snapshot_id"]
        assert pin is not None
        original = set(Path(root).rglob("*.parquet"))
        operation = uuid4()
        start = perf_counter()
        frame = session.createDataFrame(data.slice(1).to_reader(max_chunksize=width))
        result = frame.write.iceberg(TABLE, mode="append", expected_snapshot_id=pin, commit_id=operation)
        elapsed = perf_counter() - start
        assert result.status == "committed" and result.rows == ROWS
        files = set(Path(root).rglob("*.parquet")) - original
        footers = [pq.read_metadata(path) for path in files]
        assert sum(f.num_rows for f in footers) == ROWS
        assert len(files) >= partitions
        actual = session.read.iceberg(TABLE).toArrow()
        actual.validate(full=True)
        assert actual.take(pc.sort_indices(actual["id"])).equals(data)
        print(
            json.dumps(
                {
                    "version": version("repark-dotnet"),
                    "rows": ROWS,
                    "sample": sample,
                    "partitions": partitions,
                    "input_batch_rows": width,
                    "files": len(files),
                    "bytes": sum(f.stat().st_size for f in files),
                    "groups": sum(f.num_row_groups for f in footers),
                    "seconds": elapsed,
                    "all_values_match": True,
                }
            ),
            flush=True,
        )


def main() -> None:
    data = fixture().slice(0, ROWS + 1)
    cases = [(4, 8192), (4, 256), (16, 8192), (16, 256)]
    for sample in range(4):
        for partitions, width in cases if sample % 2 == 0 else reversed(cases):
            measure(data, partitions, width, sample)


if __name__ == "__main__":
    main()
