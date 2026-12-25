"""Compare keyed collection projections against independent vectorized Arrow results."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from _native_delete_fixture import descriptor
from benchmark_collection_reads import mask, offsets
from benchmark_struct_reads import GROUP_SIZE, ROWS, measure
from repark_dotnet import Session
from repark_dotnet import functions as F
from test_nested_projection import TABLE, NestedFixture, field


def fixture(root: Path) -> tuple[NestedFixture, Path, pa.Table]:
    ids = pa.array(range(ROWS), type=pa.int64())
    position = pc.bit_wise_and(ids, 3)
    name = pc.take(pa.array(["a", "β", "missing", "β"]), position)
    nulls, empty = mask(ids, 48), mask(ids, 192)
    present = pc.invert(pc.or_(nulls, empty))
    parents = pc.filter(ids, present)

    # Row i has list [3i, 3i+1, 3i+2] and map {a: 2i, β: 2i+1} when populated.
    def values(width: int) -> pa.Array:
        base = pc.multiply(parents, width)
        indices = pa.array(range(len(parents) * width), type=pa.int64())
        groups = pc.divide(indices, width)
        return pc.add(pc.take(base, groups), pc.subtract(indices, pc.multiply(groups, width)))

    items = pa.ListArray.from_arrays(offsets(nulls, empty, 3), values(3), mask=nulls)
    keys = pa.array(["a", "β"] * len(parents))
    lookup = pa.MapArray.from_arrays(offsets(nulls, empty, 2), keys, values(2), mask=nulls)
    logical = pa.table({"items": items, "lookup": lookup, "position": position, "name": name})
    item_type = pa.list_(field("element", pa.int64(), 2))
    map_type = pa.map_(field("key", pa.string(), 4, required=True), field("value", pa.int64(), 5))
    physical = pa.schema(
        [
            field("items", item_type, 1),
            field("lookup", map_type, 3),
            field("position", pa.int64(), 6),
            field("name", pa.string(), 7),
        ]
    )
    store = NestedFixture(root, logical.schema)
    path = store.directory / "lookups.parquet"
    pq.write_table(pa.Table.from_arrays(logical.columns, schema=physical), path, row_group_size=GROUP_SIZE)
    store.publish([descriptor(path, ROWS)])
    expected = pa.table(
        {
            "item": pc.if_else(pc.and_(present, pc.less(position, 3)), pc.add(pc.multiply(ids, 3), position), None),
            "mapped": pc.if_else(
                pc.and_(present, pc.not_equal(position, 2)), pc.add(pc.multiply(ids, 2), pc.bit_wise_and(ids, 1)), None
            ),
            "literal": pc.if_else(present, pc.add(pc.multiply(ids, 2), 1), None),
        }
    )
    return store, path, expected


def main() -> None:
    with (
        tempfile.TemporaryDirectory() as directory,
        Session(timeout_seconds=180, parquet_parallelism=1) as serial,
        Session(timeout_seconds=180, parquet_parallelism=4) as parallel,
    ):
        store, path, expected = fixture(Path(directory))
        readers = {1: serial, 4: parallel}
        for session in readers.values():
            session.register_catalog("local", store.catalog)
        queries = {
            width: session.read.iceberg(TABLE).select(
                F.get("items", F.col("position")).alias("item"),
                F.col("lookup")[F.col("name")].alias("mapped"),
                F.element_at("lookup", "β").alias("literal"),
            )
            for width, session in readers.items()
        }
        measure(queries, expected, "lookups", path, leaves=5)


if __name__ == "__main__":
    main()
