"""Compare installed wheels on the same synthetic, reordered Iceberg struct data."""

from __future__ import annotations

import gc
import json
import statistics
import tempfile
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from time import perf_counter

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from _native_delete_fixture import descriptor
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet.dataframe import DataFrame
from test_nested_projection import TABLE, NestedFixture, field

ROWS = 1 << 20
GROUP_SIZE = 32768


def fixture(root: Path) -> tuple[NestedFixture, Path, pa.Table, pa.Table]:
    ids = pa.array(range(ROWS), type=pa.int64())

    def mask(bits: int) -> pa.Array:
        return pc.equal(pc.bit_wise_and(ids, bits), 0)

    code = pc.if_else(mask(31), pa.scalar(None, pa.int64()), ids)
    title = pc.cast(ids, pa.string())
    score = pc.cast(ids, pa.float64())
    item = pa.StructArray.from_arrays([code, title], names=["code", "label"], mask=mask(13))
    detail = pa.StructArray.from_arrays([item, score, mask(1)], names=["item", "score", "active"], mask=mask(7))
    expected = pa.table({"details": detail, "id": ids})
    children = pa.table({"code": pc.struct_field(detail, [0, 0]), "label": pc.struct_field(detail, [0, 1])})

    # Field IDs stay fixed while names and physical ordinals change at each level.
    product = pa.StructArray.from_arrays(
        [title, code], fields=[field("title", pa.string(), 4), field("old_code", pa.int64(), 3)], mask=mask(13)
    )
    entry = pa.StructArray.from_arrays(
        [mask(1), product, score],
        fields=[field("flag", pa.bool_(), 6), field("product", product.type, 2), field("double", pa.float64(), 5)],
        mask=mask(7),
    )
    wire = pa.Table.from_arrays(
        [ids, entry], schema=pa.schema([field("number", pa.int64(), 7), field("entry", entry.type, 1)])
    )
    store = NestedFixture(root, expected.schema)
    path = store.directory / "benchmark.parquet"
    pq.write_table(wire, path, row_group_size=GROUP_SIZE, compression="snappy")
    store.publish([descriptor(path, ROWS)])
    return store, path, expected, children


def measure(
    queries: dict[int, DataFrame], expected: pa.Table, label: str, path: Path, *, leaves: int | None = None
) -> None:
    timings: dict[int, list[float]] = {1: [], 4: []}
    for trial in range(6):
        for width in (1, 4) if trial % 2 == 0 else (4, 1):
            query = queries[width]
            gc.collect()
            start = perf_counter()
            actual = query.toArrow()
            elapsed = perf_counter() - start
            actual.validate(full=True)
            if not actual.equals(expected):
                raise AssertionError(f"{label} result disagrees with PyArrow for {width} readers")
            del actual
            if trial:
                timings[width].append(elapsed)
    for width, samples in timings.items():
        stats = queries[width].profile()
        if stats["maxParquetReadersPerScan"] != width or stats["parquetRowGroupsRead"] != ROWS // GROUP_SIZE:
            raise AssertionError("Unexpected scan shape")
        if leaves is not None and stats["parquetColumnChunksRead"] != leaves * (ROWS // GROUP_SIZE):
            raise AssertionError(f"Unexpected number of Parquet chunks for {label}")
        result = {
            "version": version("repark-dotnet"),
            "projection": label,
            "readers": width,
            "rows": ROWS,
            "output_rows": expected.num_rows,
            "all_values_match": True,
            "parquet_bytes": path.stat().st_size,
            "sha256": sha256(path.read_bytes()).hexdigest(),
            "groups": stats["parquetRowGroupsRead"],
            "chunks": stats["parquetColumnChunksRead"],
            "seconds": samples,
            "median_seconds": statistics.median(samples),
        }
        print(json.dumps(result), flush=True)


def main() -> None:
    with (
        tempfile.TemporaryDirectory() as directory,
        Session(timeout_seconds=180, parquet_parallelism=1) as serial,
        Session(timeout_seconds=180, parquet_parallelism=4) as parallel,
    ):
        store, path, expected, children = fixture(Path(directory))
        snapshot = store.catalog.inspect("lab.events")["snapshot_id"]
        if not isinstance(snapshot, int):
            raise AssertionError("Missing fixture snapshot")
        full, selected = {}, {}
        for width, session in ((1, serial), (4, parallel)):
            session.register_catalog("local", store.catalog)
            full[width] = session.read.iceberg(TABLE, columns=["details", "id"], snapshot_id=snapshot)
            item = F.col("details").getField("item")
            selected[width] = session.read.iceberg(TABLE, columns=["details"], snapshot_id=snapshot).select(
                item.getField("code").alias("code"), item.getField("label").alias("label")
            )
        measure(full, expected, "full", path)
        measure(selected, children, "child", path)


if __name__ == "__main__":
    main()
