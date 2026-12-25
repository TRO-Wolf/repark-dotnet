"""Time a single local Iceberg MERGE with a controlled distribution of target keys."""

from __future__ import annotations

import argparse
import json
import os
from contextlib import nullcontext
from dataclasses import asdict, dataclass
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Literal

from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession

Pattern = Literal["repeated", "mixed", "cycling", "distinct"]
Mode = Literal["spill", "memory"]
_TABLE = "lab.bench.target"
_SQL = f"""
    MERGE INTO {_TABLE} AS t USING changes AS s ON t.k=s.k AND s.tag=t.tag
    WHEN MATCHED THEN UPDATE SET v=t.id+s.delta
"""


@dataclass(frozen=True)
class Result:
    version: str
    pattern: Pattern
    mode: Mode
    source_rows: int
    target_rows: int
    matches: int
    seconds: float
    rows_verified: bool
    pin_verified: bool
    scratch_empty: bool
    phases: dict[str, object] | None = None


def measure(pattern: Pattern, mode: Mode, rows: int, *, profile: bool = False) -> Result:
    if pattern not in ("repeated", "mixed", "cycling", "distinct") or mode not in ("spill", "memory"):
        raise ValueError("Unknown mode or target key distribution")
    if not 128 <= rows <= 1_000_000:
        raise ValueError("rows must be between 128 and 1,000,000")

    # Keep the ordered source identical across patterns. Distinct provides a
    # control in which every target lookup misses any cache of previous probes.
    changes = [(i, f"key-{i % 7}", i + 1) for i in range(rows)]
    original: list[tuple[int, int, str, int]] = []
    expected: list[tuple[int, int]] = []
    matches = 0
    for i in range(rows):
        k = i if pattern == "distinct" else i % (64 if pattern == "cycling" else 4)
        hit = pattern != "mixed" or i % 8 < 4
        tag = f"key-{k % 7}" if hit else "absent"
        original.append((i, k, tag, -1))
        expected.append((i, i + k + 1 if hit else -1))
        matches += int(hit)

    with TemporaryDirectory(prefix="repark-iceberg-probes-") as directory:
        root = Path(directory)
        scratch = root / "spill"
        scratch.mkdir()
        builder = SparkSession.builder.config("repark.maxStateRows", 64 if mode == "spill" else rows + 1)
        builder.config("repark.maxMemoryBytes", 256 << 20)
        if mode == "spill":
            builder.config("repark.spillDirectory", str(scratch)).config("repark.maxSpillBytes", 256 << 20)
        with builder.create() as spark:
            catalog = NativeCatalog.local(root / "catalog", write_namespaces=["bench"])
            catalog.create_namespace("bench")
            spark.register_catalog("lab", catalog)
            spark.createDataFrame(original, "id LONG, k LONG, tag STRING, v LONG").writeTo(_TABLE).create()
            pinned = spark.table(_TABLE)
            # Keep uninstrumented comparisons usable with older wheel versions.
            if profile:
                from repark_dotnet.diagnostics import capture_merge_phases

            with capture_merge_phases() if profile else nullcontext() as capture:
                spark.createDataFrame(changes, "k LONG, tag STRING, delta LONG").createOrReplaceTempView("changes")
                start = perf_counter()
                spark.sql(_SQL)
                seconds = perf_counter() - start
            phases = capture.to_dict() if capture is not None else None
            current = spark.table(_TABLE).select("id", "v").collect()
            assert sorted((row.id, row.v) for row in current) == expected
            historical = pinned.select("id", "v").collect()
            assert sorted((row.id, row.v) for row in historical) == [(i, -1) for i in range(rows)]
            assert not list(scratch.iterdir())
            return Result(
                version("repark-dotnet"), pattern, mode, rows, rows, matches, seconds, True, True, True, phases
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pattern", choices=["repeated", "mixed", "cycling", "distinct"])
    parser.add_argument("--mode", choices=["spill", "memory"], default="spill")
    parser.add_argument("--rows", type=int, default=32_768)
    parser.add_argument("--profile", action="store_true", help="Capture bounded Python and native inclusive phases")
    parser.add_argument("--pairs", type=int, default=0, help="Run 1..20 alternating repeated/distinct balanced pairs")
    args = parser.parse_args()
    if args.pairs:
        if not 1 <= args.pairs <= 20 or args.pattern is not None:
            parser.error("--pairs must be 1..20 and cannot be combined with --pattern")
        for pair in range(args.pairs):
            order: tuple[Pattern, Pattern] = ("repeated", "distinct") if pair % 2 == 0 else ("distinct", "repeated")
            for position, pattern in enumerate(order):
                result = asdict(measure(pattern, args.mode, args.rows, profile=args.profile))
                result.update(pair=pair, position=position, cpu_affinity=sorted(os.sched_getaffinity(0)))
                print(json.dumps(result), flush=True)
    elif args.pattern is None:
        parser.error("Specify --pattern or --pairs")
    else:
        print(json.dumps(asdict(measure(args.pattern, args.mode, args.rows, profile=args.profile))))


if __name__ == "__main__":
    main()
