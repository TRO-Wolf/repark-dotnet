"""Measure contiguous inline expansion separately from the null-heavy outer expansion probe."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from _native_delete_fixture import descriptor
from _pruning_benchmark import measure
from benchmark_repeated_pruning import GROUP, ROWS
from repark_dotnet import Session
from repark_dotnet import functions as F
from test_nested_projection import TABLE, NestedFixture, field


def main() -> None:
    with TemporaryDirectory() as root, Session(parquet_parallelism=4) as session:
        element = pa.struct([field("ordinal", pa.int64(), 3), field("payload", pa.binary(), 4)])
        schema = pa.schema([field("items", pa.list_(field("element", element, 2)), 1)])
        ordinals = pa.array(range(2 * ROWS), type=pa.int64())
        payloads = pa.array([None if i % 7 == 0 else bytes([i % 251]) * 128 for i in range(2 * ROWS)])
        expected = pa.table({"ordinal": ordinals, "payload": payloads})
        values = pa.StructArray.from_arrays([ordinals, payloads], fields=list(element))
        items = pa.ListArray.from_arrays(pa.array(range(0, 2 * ROWS + 1, 2)), values)
        store = NestedFixture(Path(root), schema)
        path = store.directory / "inline.parquet"
        pq.write_table(pa.Table.from_arrays([items], schema=schema), path, row_group_size=GROUP)
        store.publish([descriptor(path, ROWS)])
        session.register_catalog("local", store.catalog)
        digest = sha256(path.read_bytes()).hexdigest()
        for label, frame in (("parquet", session.read.parquet(path)), ("iceberg", session.read.iceberg(TABLE))):
            query = frame.select(F.inline("items"))
            measure(query, expected, "ordinal", label, digest, ROWS, ROWS // GROUP, "contiguous-inline")


if __name__ == "__main__":
    main()
