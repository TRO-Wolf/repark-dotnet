"""Shared timed and verified projection for synthetic Parquet benchmarks."""

from __future__ import annotations

import json
import statistics
from importlib.metadata import version
from time import perf_counter

import pyarrow as pa
import pyarrow.compute as pc
from repark_dotnet.dataframe import DataFrame


def measure(
    query: DataFrame,
    expected: pa.Table,
    key: str | None,
    label: str,
    digest: str,
    rows: int,
    groups: int,
    projection: str,
) -> None:
    timings = []
    for sample in range(6):
        start = perf_counter()
        actual = query.toArrow()
        elapsed = perf_counter() - start
        actual.validate(full=True)
        checked = actual if key is None else actual.take(pc.sort_indices(actual[key]))
        assert checked.equals(expected)
        if sample:
            timings.append(elapsed)
    profile = query.profile()
    assert profile["parquetRowGroupsRead"] == groups
    print(
        json.dumps(
            dict(
                version=version("repark-dotnet"),
                source=label,
                sha256=digest,
                rows=rows,
                output_rows=len(expected),
                projection=projection,
                chunks=profile["parquetColumnChunksRead"],
                seconds=timings,
                median_seconds=statistics.median(timings),
                all_values_match=True,
            )
        ),
        flush=True,
    )
