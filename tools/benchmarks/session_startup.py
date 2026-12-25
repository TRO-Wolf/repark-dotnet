"""Measure imports and a cold/warm SQL pair in each fresh installed-wheel interpreter."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import Any


def measure() -> dict[str, Any]:
    start = perf_counter()
    import repark_dotnet

    core = perf_counter()
    from repark_dotnet.spark.sql import SparkSession

    facade = perf_counter()
    import pyarrow as pa

    seconds = {"core_import": core - start, "spark_import": facade - core}
    with SparkSession.builder.create() as session:
        session.createDataFrame([(1, 7), (2, 8)], "k LONG, v LONG").createOrReplaceTempView("t")
        seconds["setup"] = perf_counter() - facade
        staged = session.staging_metrics
        query = "SELECT k, v FROM t ORDER BY k"
        module_sql = getattr(repark_dotnet, "sql", None)
        frames = []
        for name, execute in (("cold", session.sql), ("warm", module_sql or session.sql)):
            start = perf_counter()
            frame = execute(query)
            with frame.iter_batches() as stream:
                first = next(stream)
                pulled = perf_counter()
                table = pa.Table.from_batches([first, *stream])
            arrow = perf_counter()
            rows = table.to_pylist()
            finished = perf_counter()
            seconds[name + "_first_pull"] = pulled - start
            seconds[name + "_arrow"] = arrow - start
            seconds[name + "_python"] = finished - arrow
            if rows != [{"k": 1, "v": 7}, {"k": 2, "v": 8}] or frame.sparkSession is not session:
                raise AssertionError("Unexpected result or session")
            frames.append(frame._frame)

        # Probe the native frames after timing so this also works on pre-alias wheels.
        if frames[0]._plan != frames[1]._plan or staged != session.staging_metrics:
            raise AssertionError("Different plans or additional staging")
        a, b = (frame.profile() for frame in frames)
        if a["workerPid"] != b["workerPid"] or not (a["workerPlanReused"] and b["workerPlanReused"]):
            raise AssertionError("Expected one reused worker and plan")
    return {
        "seconds": seconds,
        "module_sql": module_sql is not None,
        "iceberg_loaded": "repark_dotnet.iceberg" in sys.modules,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--sample", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.sample:
        print(json.dumps(measure()))
        return
    if args.runs < 1:
        parser.error("--runs must be positive")
    command = [sys.executable, "-I", str(Path(__file__).resolve()), "--sample"]
    samples = [json.loads(subprocess.check_output(command)) for _ in range(args.runs)]
    medians = {name: median(s["seconds"][name] for s in samples) for name in samples[0]["seconds"]}
    print(json.dumps({"median_seconds": medians, "samples": samples}, indent=2))


if __name__ == "__main__":
    main()
