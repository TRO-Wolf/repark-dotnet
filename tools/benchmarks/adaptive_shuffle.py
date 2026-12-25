"""Compare fixed and adaptive reducer placement on sparse and skewed hash exchanges."""

from __future__ import annotations

import argparse
import json
import statistics
import tempfile
from collections import Counter
from pathlib import Path
from time import perf_counter

import pyarrow as pa
from repark_dotnet import functions as F
from repark_dotnet.jobs import Partition
from repark_dotnet.shuffle import run_grouped_aggregate


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--reducers", type=int, default=32)
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--max-workers", type=int, default=2)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.runs < 1 or args.rows < 16:
        parser.error("runs must be positive and rows must be at least 16")
    report: dict[str, object] = {
        "workload": "adaptive-reducer-startup-v1",
        "runs": args.runs,
        "reducers": args.reducers,
        "rows": args.rows,
        "max_workers": args.max_workers,
    }
    with tempfile.TemporaryDirectory(prefix="repark-adaptive-shuffle-") as temporary:
        root = Path(temporary)
        for layout in ("sparse", "skew"):
            keys = (
                ([None, "hot", "cold", "warm"] * ((args.rows + 3) // 4))[: args.rows]
                if layout == "sparse"
                else ["hot" if i < args.rows * 9 // 10 else f"cold-{i % 97}" for i in range(args.rows)]
            )
            table = pa.table({"k": keys, "v": [i % 13 for i in range(args.rows)]})
            path = root / f"{layout}.arrows"
            with pa.ipc.new_stream(str(path), table.schema) as writer:
                writer.write_table(table, max_chunksize=512)
            expected: dict[str | None, list[int]] = {}
            for key, value in zip(keys, table["v"].to_pylist(), strict=True):
                count, total = expected.setdefault(key, [0, 0])
                expected[key] = [count + 1, total + value]
            samples: dict[bool, list[float]] = {False: [], True: []}
            profiles: dict[bool, object] = {}
            for run in range(args.runs):
                for enabled in (False, True) if run % 2 == 0 else (True, False):
                    timings: dict[str, float] = {}
                    started = perf_counter()
                    result = run_grouped_aggregate(
                        [Partition(layout, path, "ipc")],
                        root / f"{layout}-{run}-{enabled}",
                        keys=["k"],
                        metrics=[F.count().alias("n"), F.sum("v").alias("total")],
                        reducers=args.reducers,
                        max_workers=args.max_workers,
                        adaptive_reducers=enabled,
                        reducer_target_rows=512,
                        phase_timings=timings,
                    )
                    samples[enabled].append(perf_counter() - started)
                    actual = Counter(
                        tuple(row.values()) for batch in result.iter_batches() for row in batch.to_pylist()
                    )
                    assert actual == Counter((key, *values) for key, values in expected.items())
                    profiles[enabled] = {
                        "native_reducers": len(result.reducers),
                        "phase_seconds": timings,
                        "groups": None
                        if result.adaptive is None
                        else [vars(group) for group in result.adaptive.groups],
                    }
            report[layout] = {
                "verified": True,
                "fixed": {
                    "seconds": samples[False],
                    "median_seconds": statistics.median(samples[False]),
                    "last_run": profiles[False],
                },
                "adaptive": {
                    "seconds": samples[True],
                    "median_seconds": statistics.median(samples[True]),
                    "last_run": profiles[True],
                },
            }
    text = json.dumps(report, indent=2)
    if args.output:
        args.output.write_text(text + "\n")
    print(text)


if __name__ == "__main__":
    main()
