"""Measure narrow lookups in repeated structs with a cold, wide sibling."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from _native_delete_fixture import descriptor
from _pruning_benchmark import measure
from repark_dotnet import Session
from repark_dotnet import functions as F
from test_nested_projection import TABLE, NestedFixture, field

ROWS = 32_768
GROUP = 4096


def fixture(root: Path, *, row_count: int = ROWS) -> tuple[NestedFixture, Path, pa.Table]:
    def item(start: int) -> pa.StructType:
        return pa.struct([field("cost", pa.int64(), start), field("cold", pa.binary(), start + 1)])

    schema = pa.schema(
        [
            field("id", pa.int64(), 1),
            field("items", pa.list_(field("element", item(4), 3)), 2),
            field("lookup", pa.map_(field("key", pa.string(), 7, required=True), field("value", item(9), 8)), 6),
        ]
    )
    cold = b"x" * 1024
    rows = []
    expected = []
    for i in range(row_count):
        cost = None if i % 7 == 0 else i
        entry = None if i % 5 == 0 else {"cost": cost, "cold": cold}
        other = {"cost": -1, "cold": cold}
        items = None if i % 6 == 0 else [] if i % 6 == 1 else [other, entry]
        lookup = None if i % 8 == 0 else {} if i % 8 == 1 else {"skip": other, "β": entry}
        rows.append({"id": i, "items": items, "lookup": lookup})
        expected.append(
            {
                "id": i,
                "item": cost if items and entry else None,
                "mapped": cost if lookup and entry else None,
            }
        )
    data = pa.Table.from_pylist(rows, schema=schema)
    store = NestedFixture(root, schema)
    path = store.directory / "repeated.parquet"
    pq.write_table(data, path, row_group_size=GROUP)
    store.publish([descriptor(path, row_count)])
    return store, path, pa.Table.from_pylist(expected)


def main() -> None:
    with TemporaryDirectory() as root, Session(parquet_parallelism=4) as session:
        store, path, expected = fixture(Path(root))
        session.register_catalog("local", store.catalog)
        digest = sha256(path.read_bytes()).hexdigest()
        for label, frame in (("parquet", session.read.parquet(path)), ("iceberg", session.read.iceberg(TABLE))):
            query = frame.select(
                "id",
                F.get("items", 1).getField("cost").alias("item"),
                F.col("lookup")["β"].getField("cost").alias("mapped"),
            )
            measure(query, expected, "id", label, digest, ROWS, ROWS // GROUP, "repeated")


if __name__ == "__main__":
    main()
