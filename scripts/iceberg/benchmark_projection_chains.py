"""Measure repeated-field selection through aliases and position-aware outer expansion."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
from _pruning_benchmark import measure
from benchmark_repeated_pruning import GROUP, ROWS, fixture
from repark_dotnet import Session
from repark_dotnet import functions as F
from test_nested_projection import TABLE


def expansion_oracle(expected: pa.Table) -> pa.Table:
    """The fixture has either two elements or an empty/null array at each ID."""
    rows: list[dict[str, int | None]] = []
    for i, item in enumerate(expected["item"].to_pylist()):
        if i % 6 < 2:
            rows.append({"id": i, "pos": None, "cost": None})
        else:
            rows.append({"id": i, "pos": 0, "cost": -1})
            rows.append({"id": i, "pos": 1, "cost": item})
    return pa.Table.from_pylist(rows, schema=pa.schema([("id", pa.int64()), ("pos", pa.int32()), ("cost", pa.int64())]))


def main() -> None:
    with TemporaryDirectory() as root, Session(parquet_parallelism=4) as session:
        store, path, expected = fixture(Path(root))
        session.register_catalog("local", store.catalog)
        digest = sha256(path.read_bytes()).hexdigest()
        expanded = expansion_oracle(expected)
        for label, frame in (("parquet", session.read.parquet(path)), ("iceberg", session.read.iceberg(TABLE))):
            aliases = frame.select("id", F.col("items").alias("basket"), F.col("lookup").alias("rates"))
            lookup = aliases.select(
                "id",
                F.get("basket", 1).getField("cost").alias("item"),
                F.col("rates")["β"].getField("cost").alias("mapped"),
            )
            measure(lookup, expected, "id", label, digest, ROWS, ROWS // GROUP, "aliased-lookup")
            entries = frame.select("id", F.posexplode_outer("items").alias("pos", "entry"))
            projected = entries.select("id", "pos", F.col("entry").getField("cost").alias("cost"))
            measure(projected, expanded, "id", label, digest, ROWS, ROWS // GROUP, "expanded-field")
            inline = frame.select("id", F.inline_outer("items")).select("id", "cost")
            measure(inline, expanded.select(["id", "cost"]), "id", label, digest, ROWS, ROWS // GROUP, "inline-field")


if __name__ == "__main__":
    main()
