"""Measure end-to-end Arrow result transfer from a reusable local RePark .NET worker."""

from __future__ import annotations

import argparse
import json
from statistics import median
from time import perf_counter

import pyarrow as pa
from repark_dotnet import Session


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--batch-size", type=int, default=8192)
    args = parser.parse_args()
    if min(args.rows, args.runs, args.batch_size) < 1:
        parser.error("row count, run count and batch size must be positive")
    keys = pa.array(range(args.rows), type=pa.int64())
    source = pa.table({"id": keys, "value": keys.cast(pa.float64())})
    times = []
    with Session(batch_size=args.batch_size, reuse_worker=True) as session:
        frame = session.createDataFrame(source)
        for _ in range(args.runs + 1):
            start = perf_counter()
            result = frame.toArrow()
            times.append(perf_counter() - start)
            if not result.equals(source):
                raise ValueError("Returned Arrow table differs from the registered input")
            del result
    elapsed = median(times[1:])
    print(
        json.dumps(
            {
                "rows": args.rows,
                "batch_size": args.batch_size,
                "logical_bytes": source.nbytes,
                "first_query_seconds": times[0],
                "run_seconds": times[1:],
                "median_seconds": elapsed,
                "logical_mib_per_second": source.nbytes / elapsed / 2**20,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
