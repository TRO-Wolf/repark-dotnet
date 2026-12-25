"""Measure post-expansion ranking with cold repeated siblings in ordinary and Iceberg Parquet."""

from __future__ import annotations

import argparse
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from _native_delete_fixture import descriptor
from _pruning_benchmark import measure
from repark_dotnet import Session, Window
from repark_dotnet import functions as F
from repark_dotnet.dataframe import DataFrame
from test_nested_projection import TABLE, NestedFixture, field

ROWS = 32768
GROUP = 4096
WIDTH = 128


def fixture(root: Path) -> tuple[NestedFixture, Path, pa.Table]:
    ids = pa.array(range(ROWS), type=pa.int64())
    values = pa.array(range(ROWS * 2), type=pa.int64())
    xs = pa.ListArray.from_arrays(pa.array(range(0, len(values) + 1, 2)), values)
    repeated = pa.ListArray.from_arrays(
        pa.array(range(0, ROWS * WIDTH + 1, WIDTH)), pa.array(range(ROWS * WIDTH), type=pa.int64())
    )
    missing = pc.equal(pc.bit_wise_and(ids, 7), 0)
    detail = pa.StructArray.from_arrays(
        [ids, repeated, pc.cast(ids, pa.string())], names=["code", "unused", "text"], mask=missing
    )
    data = pa.table({"detail": detail, "id": ids, "xs": xs})
    store = NestedFixture(root, data.schema)
    physical = pa.schema(
        [
            field(
                "detail",
                pa.struct(
                    [
                        field("code", pa.int64(), 2),
                        field("unused", pa.list_(field("element", pa.int64(), 4)), 3),
                        field("text", pa.string(), 5),
                    ]
                ),
                1,
            ),
            field("id", pa.int64(), 6),
            field("xs", pa.list_(field("element", pa.int64(), 8)), 7),
        ]
    )
    path = store.directory / "ranked.parquet"
    pq.write_table(pa.Table.from_arrays(data.columns, schema=physical), path, row_group_size=GROUP)
    store.publish([descriptor(path, ROWS)])
    parents = pc.divide(values, 2)
    expected = pa.table(
        {
            "code": pc.take(pc.struct_field(detail, 0), parents),
            "r": pc.cast(pc.add(pc.multiply(parents, 2), 1), pa.int32()),
            "p": pc.cast(pc.bit_wise_and(values, 1), pa.int32()),
            "v": values,
        },
        schema=pa.schema(
            [
                ("code", pa.int64()),
                pa.field("r", pa.int32(), nullable=False),
                pa.field("p", pa.int32(), nullable=False),
                ("v", pa.int64()),
            ]
        ),
    )
    return store, path, expected


def project(frame: DataFrame, *, implicit: bool = False) -> DataFrame:
    expansion = F.posexplode("xs")
    return frame.select(
        F.col("detail").getField("code").alias("code"),
        F.rank().over(Window.orderBy("id")).alias("r"),
        expansion if implicit else expansion.alias("p", "v"),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--implicit", action="store_true", help="Keep Spark's default pos and col output names")
    mode.add_argument("--intermediate", action="store_true", help="Read a struct child after a ranking projection")
    mode.add_argument("--mixed", action="store_true", help="Select a child after expansion and ranking in one stage")
    args = parser.parse_args()
    with TemporaryDirectory() as root, Session(parquet_parallelism=4) as session:
        store, path, expected = fixture(Path(root))
        if args.intermediate:
            ids = pa.array(range(ROWS), type=pa.int64())
            expected = pa.table(
                {"code": pc.take(expected["code"], pc.multiply(ids, 2)), "r": pc.cast(pc.add(ids, 1), pa.int32())},
                schema=pa.schema([("code", pa.int64()), pa.field("r", pa.int32(), nullable=False)]),
            )
        elif args.implicit:
            expected = expected.rename_columns(["code", "r", "pos", "col"])
        session.register_catalog("local", store.catalog)
        digest = sha256(path.read_bytes()).hexdigest()
        for label, frame in (("parquet", session.read.parquet(path)), ("iceberg", session.read.iceberg(TABLE))):
            if args.mixed:
                expanded = frame.select(
                    "detail", F.rank().over(Window.orderBy("id")).alias("r"), F.posexplode("xs").alias("p", "v")
                )
                query = expanded.select(F.col("detail").getField("code").alias("code"), "r", "p", "v")
                measure(query, expected, "v", label, digest, ROWS, ROWS // GROUP, "mixed-window")
                continue
            if args.intermediate:
                ranked = frame.select("detail", F.rank().over(Window.orderBy("id")).alias("r"))
                query = ranked.select(F.col("detail").getField("code").alias("code"), "r")
                measure(query, expected, "r", label, digest, ROWS, ROWS // GROUP, "intermediate-window")
                continue
            query = project(frame, implicit=args.implicit)
            measure(
                query,
                expected,
                "col" if args.implicit else "v",
                label,
                digest,
                ROWS,
                ROWS // GROUP,
                "implicit" if args.implicit else "aliased",
            )


if __name__ == "__main__":
    main()
