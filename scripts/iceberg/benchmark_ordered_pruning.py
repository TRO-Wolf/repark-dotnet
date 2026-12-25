"""Check ordered nested projections against an independent descending Arrow result."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
from _pruning_benchmark import measure
from benchmark_window_pruning import GROUP, ROWS, TABLE, fixture
from repark_dotnet import Session
from repark_dotnet import functions as F


def main() -> None:
    with TemporaryDirectory() as root, Session(parquet_parallelism=4) as session:
        store, path, expanded = fixture(Path(root))
        ids = pa.array(range(ROWS - 1, -1, -1), type=pa.int64())
        expected = pa.table({"code": pc.take(expanded["code"], pc.multiply(ids, 2))})
        session.register_catalog("local", store.catalog)
        digest = sha256(path.read_bytes()).hexdigest()
        for label, frame in (("parquet", session.read.parquet(path)), ("iceberg", session.read.iceberg(TABLE))):
            ordered = frame.select("id", F.col("detail").alias("payload")).orderBy(F.col("id").desc())
            query = ordered.select(F.col("payload").getField("code").alias("code"))
            measure(query, expected, None, label, digest, ROWS, ROWS // GROUP, "ordered-field")


if __name__ == "__main__":
    main()
