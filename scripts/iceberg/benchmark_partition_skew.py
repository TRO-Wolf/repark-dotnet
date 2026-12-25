"""Compare physical fragmentation under nested partition pressure in a local warehouse."""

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
from _partition_skew import COLD, HOT, TABLE, WIDTH, fixture, seed
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog


def measure(data: pa.Table, width: int, sample: int) -> None:
    with TemporaryDirectory() as directory, Session(timeout_seconds=180) as session:
        root = Path(directory)
        catalog = Catalog.local(root, name="lab", write_namespaces=["ns"])
        catalog.create_namespace("ns")
        pin = seed(catalog, data)
        session.register_catalog("lab", catalog)
        initial = set(root.rglob("*.parquet"))
        start = perf_counter()
        source = session.createDataFrame(data.slice(1).to_reader(max_chunksize=256))
        receipt = source.write.iceberg(TABLE, mode="append", expected_snapshot_id=pin, commit_id=uuid4())
        elapsed = perf_counter() - start
        assert receipt.status == "committed" and receipt.rows == len(data) - 1
        files = set(root.rglob("*.parquet")) - initial
        footers = [pq.read_metadata(path) for path in files]
        assert len(files) >= COLD + HOT and sum(f.num_rows for f in footers) == receipt.rows
        actual = session.read.iceberg(TABLE).toArrow()
        actual.validate(full=True)
        assert actual.take(pc.sort_indices(actual["id"])).equals(data)
        print(
            json.dumps(
                dict(
                    version=version("repark-dotnet"),
                    rows=receipt.rows,
                    width=width,
                    sample=sample,
                    files=len(files),
                    groups=sum(f.num_row_groups for f in footers),
                    bytes=sum(p.stat().st_size for p in files),
                    seconds=elapsed,
                    all_values_match=True,
                )
            ),
            flush=True,
        )


if __name__ == "__main__":
    for size in (64, WIDTH):
        table = fixture(size)
        for iteration in range(4):
            measure(table, size, iteration)
