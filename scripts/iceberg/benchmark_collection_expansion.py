"""Measure expanding lists and maps from one synthetic Iceberg snapshot."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from benchmark_collection_reads import fixture
from benchmark_struct_reads import measure
from repark_dotnet import Session
from repark_dotnet import functions as F
from test_nested_projection import TABLE


def expected(data: pa.Table) -> tuple[pa.Table, pa.Table]:
    items = data["items"].combine_chunks()
    arrays = pa.table({"id": pc.list_parent_indices(items), "item": pc.list_flatten(items)})

    # The fixture has contiguous row IDs. Repeat each parent at least once,
    # using a null take index where the map has no entries.
    mapping = data["lookup"].combine_chunks()
    counts = pc.subtract(mapping.offsets.slice(1), mapping.offsets.slice(0, len(mapping)))
    lengths = pc.max_element_wise(counts, 1)
    ends = pc.cast(pc.cumulative_sum(lengths), pa.int32())
    starts = pa.concat_arrays([pa.array([0], type=pa.int32()), ends])
    parents = pc.list_parent_indices(pa.ListArray.from_arrays(starts, pa.nulls(ends[-1].as_py())))
    positions = pc.subtract(pa.array(range(len(parents)), type=pa.int32()), pc.take(starts, parents))
    take = pc.if_else(pc.equal(pc.take(counts, parents), 0), None, pc.add(pc.take(mapping.offsets, parents), positions))
    maps = pa.table({"id": parents, "k": pc.take(mapping.keys, take), "v": pc.take(mapping.items, take)})
    return arrays, maps


def main() -> None:
    with (
        tempfile.TemporaryDirectory() as directory,
        Session(timeout_seconds=180, parquet_parallelism=1) as serial,
        Session(timeout_seconds=180, parquet_parallelism=4) as parallel,
    ):
        store, path, data = fixture(Path(directory))
        arrays, maps = expected(data)
        readers = {1: serial, 4: parallel}
        for session in readers.values():
            session.register_catalog("local", store.catalog)
        for label, expression, reference, leaves in (
            ("list_explode", F.explode("items").alias("item"), arrays, 2),
            ("map_explode_outer", F.explode_outer("lookup").alias("k", "v"), maps, 3),
        ):
            queries = {
                width: session.read.iceberg(TABLE).select("id", expression) for width, session in readers.items()
            }
            measure(queries, reference, label, path, leaves=leaves)


if __name__ == "__main__":
    main()
