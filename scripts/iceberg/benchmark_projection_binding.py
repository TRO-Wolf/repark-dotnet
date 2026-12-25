"""Separate planning and end-to-end latency on a single small Parquet row group."""

from __future__ import annotations

import json
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

import pyarrow as pa
from benchmark_repeated_pruning import fixture
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet.dataframe import DataFrame
from test_nested_projection import TABLE

ROWS = 128
WARMUPS = 3
SAMPLES = 15


def chain(frame: DataFrame, depth: int) -> DataFrame:
    items, lookup = "items", "lookup"
    for index in range(depth):
        basket, rates = f"basket{index}", f"rates{index}"
        frame = frame.select("id", F.col(items).alias(basket), F.col(lookup).alias(rates))
        items, lookup = basket, rates
    return frame.select(
        "id",
        F.get(items, 1).getField("cost").alias("item"),
        F.col(lookup)["β"].getField("cost").alias("mapped"),
    )


def timings(query: DataFrame, expected: pa.Table, *, explain: bool) -> list[float]:
    samples = []
    for attempt in range(WARMUPS + SAMPLES):
        start = perf_counter_ns()
        result = query.explain() if explain else query.toArrow()
        elapsed = perf_counter_ns() - start
        if isinstance(result, str):
            assert explain and result
        else:
            assert not explain
            result.validate(full=True)
            assert result.equals(expected)
        if attempt >= WARMUPS:
            samples.append(elapsed / 1_000_000)
    return samples


def main() -> None:
    with TemporaryDirectory() as root, Session(parquet_parallelism=4) as session:
        store, path, expected = fixture(Path(root), row_count=ROWS)
        digest = sha256(path.read_bytes()).hexdigest()
        session.register_catalog("local", store.catalog)
        for label, frame in (("parquet", session.read.parquet(path)), ("iceberg", session.read.iceberg(TABLE))):
            for depth in (0, 1, 8, 16):
                query = chain(frame, depth)
                planning = timings(query, expected, explain=True)
                reads = timings(query, expected, explain=False)
                profile = query.profile()
                assert profile["parquetRowGroupsRead"] == 1
                print(
                    json.dumps(
                        dict(
                            version=version("repark-dotnet"),
                            source=label,
                            depth=depth,
                            rows=ROWS,
                            sha256=digest,
                            chunks=profile["parquetColumnChunksRead"],
                            explain_ms=planning,
                            read_ms=reads,
                            median_explain_ms=median(planning),
                            median_read_ms=median(reads),
                            all_values_match=True,
                        )
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
