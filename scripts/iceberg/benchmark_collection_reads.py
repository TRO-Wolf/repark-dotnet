"""Measure full, list-only and map-only reads from one synthetic Iceberg snapshot."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from _native_delete_fixture import descriptor
from benchmark_struct_reads import GROUP_SIZE, ROWS, measure
from repark_dotnet import Session
from test_nested_projection import TABLE, NestedFixture, field


def mask(ids: pa.Array, bits: int) -> pa.Array:
    return pc.equal(pc.bit_wise_and(ids, bits), 0)


def offsets(nulls: pa.Array, empty: pa.Array, width: int) -> pa.Array:
    counts = pc.if_else(pc.or_(nulls, empty), 0, width)
    ends = pc.cast(pc.cumulative_sum(counts), pa.int32())
    return pa.concat_arrays([pa.array([0], type=pa.int32()), ends])


def fixture(root: Path) -> tuple[NestedFixture, Path, pa.Table]:
    ids = pa.array(range(ROWS), type=pa.int64())
    null_lists = mask(ids, 7)
    starts = offsets(null_lists, mask(ids, 24), 3)
    indices = pa.array(range(starts[-1].as_py()), type=pa.int64())
    elements = pc.if_else(mask(indices, 15), pa.scalar(None, pa.int64()), indices)
    items = pa.ListArray.from_arrays(starts, elements, mask=null_lists)

    null_maps = mask(ids, 21)
    starts = offsets(null_maps, mask(ids, 10), 2)
    keys = pa.array(range(starts[-1].as_py()), type=pa.int64())
    values = pc.if_else(mask(keys, 3), pa.scalar(None, pa.int64()), keys)
    lookup = pa.MapArray.from_arrays(starts, keys, values, mask=null_maps)
    expected = pa.table({"id": ids, "items": items, "lookup": lookup})

    item_type = pa.list_(field("element", pa.int64(), 3))
    map_type = pa.map_(field("key", pa.int64(), 5, required=True), field("value", pa.int64(), 6))
    physical = pa.schema(
        [field("old_map", map_type, 4), field("old_id", pa.int64(), 1), field("old_items", item_type, 2)]
    )
    wire = pa.Table.from_arrays([lookup, ids, items], schema=physical)
    store = NestedFixture(root, expected.schema)
    path = store.directory / "collections.parquet"
    pq.write_table(wire, path, row_group_size=GROUP_SIZE, compression="snappy")
    store.publish([descriptor(path, ROWS)])
    return store, path, expected


def main() -> None:
    with (
        tempfile.TemporaryDirectory() as directory,
        Session(timeout_seconds=180, parquet_parallelism=1) as serial,
        Session(timeout_seconds=180, parquet_parallelism=4) as parallel,
    ):
        store, path, expected = fixture(Path(directory))
        snapshot = store.catalog.inspect("lab.events")["snapshot_id"]
        if not isinstance(snapshot, int):
            raise AssertionError("Missing collection fixture snapshot")
        readers = {1: serial, 4: parallel}
        for session in readers.values():
            session.register_catalog("local", store.catalog)
        for label, columns, leaves in (
            ("full", expected.column_names, 4),
            ("list", ["items"], 1),
            ("map", ["lookup"], 2),
        ):
            queries = {
                width: session.read.iceberg(TABLE, columns=columns, snapshot_id=snapshot)
                for width, session in readers.items()
            }
            measure(queries, expected.select(columns), label, path, leaves=leaves)


if __name__ == "__main__":
    main()
