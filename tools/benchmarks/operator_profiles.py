"""Check six generated workloads and isolate conversions on the same Arrow table."""

from __future__ import annotations

import argparse
import json
import platform
import tempfile
from collections.abc import Callable
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import Any

import polars as pl
import pyarrow as pa
from repark_dotnet import Session

KEYS = 4096
BATCH = 8192
SORT = "SELECT k, id FROM facts ORDER BY k, id DESC"
QUERIES = {
    "join": "SELECT id, k, weight FROM facts JOIN dim USING (k)",
    "group": "SELECT k, j, SUM(amount) AS total FROM facts GROUP BY k, j",
    "distinct": "SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT k,j FROM facts) AS pairs GROUP BY k",
    "sort": SORT,
    "window": "SELECT k, id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC) AS seq FROM facts",
    "spill": SORT,
}


def fixture(rows: int, skew: bool) -> tuple[pa.Table, pa.Table, dict[str, pa.Table]]:
    # The odd multiplier permutes all 4096 keys. Each bucket contains two
    # complete cycles. On skewed input, four of every five keys become zero.
    ids = list(range(rows))
    keys = [0 if skew and i % 5 else (i * 7321) % KEYS for i in ids]
    amounts = [i % 97 - 48 for i in ids]
    weights = [11 * k + 1 for k in range(KEYS)]
    totals: dict[tuple[int, int], int] = {}
    for i, k in enumerate(keys):
        pair = k, i // BATCH
        totals[pair] = totals.get(pair, 0) + amounts[i]
    distinct = [0] * KEYS
    for k, _ in totals:
        distinct[k] += 1

    def ints(values: list[int]) -> pa.Array:
        return pa.array(values, pa.int32())

    facts = pa.table(
        {
            "id": ints(ids),
            "k": ints(keys),
            "j": ints([i // BATCH for i in ids]),
            "amount": pa.array(amounts, pa.decimal128(18, 2)),
        }
    )
    dim = pa.table({"k": ints(list(range(KEYS))), "weight": weights})
    order = sorted(ids, key=lambda i: (keys[i], -i))
    seq: list[int] = []
    for index, i in enumerate(order):
        seq.append(1 if not index or keys[i] != keys[order[index - 1]] else seq[-1] + 1)
    ordered = pa.table({"k": ints([keys[i] for i in order]), "id": ints(order)})
    groups = sorted(totals)
    present = [k for k, count in enumerate(distinct) if count]
    return (
        facts,
        dim,
        {
            "join": pa.table({"id": ints(ids), "k": ints(keys), "weight": [weights[k] for k in keys]}),
            "group": pa.table(
                {
                    "k": ints([k for k, _ in groups]),
                    "j": ints([j for _, j in groups]),
                    "total": pa.array([totals[key] for key in groups], pa.decimal128(28, 2)),
                }
            ),
            "distinct": pa.table({"k": ints(present), "n": [distinct[k] for k in present]}),
            "sort": ordered,
            "window": ordered.append_column("seq", ints(seq)),
            "spill": ordered,
        },
    )


def check(actual: pa.Table, expected: pa.Table, label: str) -> None:
    # The oracle checks names, physical types and every position including
    # duplicates. Nullability is covered by the schema tests in the suite.
    if actual.column_names != expected.column_names or any(
        not a.equals(b) for a, b in zip(actual.columns, expected.columns, strict=True)
    ):
        raise AssertionError(f"{label} differs from the independent result")


def verify_result(actual: pa.Table, expected: pa.Table, case: str) -> None:
    # Window order is internal. Only the explicit ORDER BY cases require
    # a particular output sequence.
    if case in ("join", "distinct", "group", "window"):
        columns = {"join": ["id"], "distinct": ["k"], "group": ["k", "j"], "window": ["id"]}[case]
        order = [(col, "ascending") for col in columns]
        actual = actual.sort_by(order)
        if case == "window":
            expected = expected.sort_by(order)
    check(actual, expected, case)


def measure(facts: pa.Table, dim: pa.Table, case: str, expected: pa.Table, runs: int) -> dict[str, Any]:
    spill = case == "spill"
    with (
        tempfile.TemporaryDirectory() as scratch,
        Session(
            batch_size=BATCH,
            execution_parallelism=1,
            reuse_worker=True,
            join_strategy="build_right",
            max_state_rows=BATCH if spill else 1_000_000,
            spill_directory=scratch if spill else None,
        ) as session,
    ):
        session.createDataFrame(facts).createOrReplaceTempView("facts")
        session.createDataFrame(dim).createOrReplaceTempView("dim")
        frame = session.sql(QUERIES[case])
        samples = []
        for _ in range(runs + 1):
            start = perf_counter()
            table = frame.toArrow()
            samples.append(perf_counter() - start)
            verify_result(table, expected, case)
            del table
        profile = frame.profile()
        if profile["currentMemoryBytes"] or profile["currentSpillBytes"] or any(Path(scratch).iterdir()):
            raise AssertionError(f"{case} left state behind")
        if bool(profile["spillBytesWritten"]) != spill:
            raise AssertionError(f"{case} used an unexpected spill path")
        inputs = len(facts) + (len(dim) if case == "join" else 0)
        return {
            "input_rows": inputs,
            "output_rows": len(expected),
            "first_seconds": samples[0],
            "warm_seconds": samples[1:],
            "warm_median_seconds": median(samples[1:]),
            "managed_bytes_per_input_row": profile["workerGc"]["allocatedBytes"] / inputs,
            "profile": profile,
        }


def conversions(facts: pa.Table, runs: int) -> dict[str, list[float]]:
    samples: dict[str, list[float]] = {"query_to_arrow": [], "arrow_to_polars": [], "arrow_to_pandas": []}
    with Session(reuse_worker=True) as session:
        frame = session.createDataFrame(facts)
        for cycle in range(runs + 1):
            start = perf_counter()
            table = frame.toArrow()
            samples["query_to_arrow"].append(perf_counter() - start)
            check(table, facts, "Arrow")
            # Time conversions only. Validation and round trips are outside
            # the sample, and conversion order alternates across cycles.
            converters: dict[str, Callable[[], Any]] = {
                "arrow_to_polars": lambda: pl.from_arrow(table, rechunk=False),
                "arrow_to_pandas": table.to_pandas,
            }
            for name in converters if cycle % 2 == 0 else reversed(converters):
                start = perf_counter()
                result = converters[name]()
                samples[name].append(perf_counter() - start)
                back = (
                    result.to_arrow()
                    if name == "arrow_to_polars"
                    else pa.Table.from_pandas(result, schema=table.schema, preserve_index=False)
                )
                check(back, facts, name)
                del back, result
    return {name: times[1:] for name, times in samples.items()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1 << 17)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 2 * BATCH <= args.rows <= 1 << 19 or args.rows % BATCH or args.runs < 1:
        parser.error("Use 16384..524288 rows in multiples of 8192 and a positive run count")
    reports: dict[str, Any] = {}
    for label in ("uniform", "skewed"):
        facts, dim, expected = fixture(args.rows, label == "skewed")
        reports[label] = {case: measure(facts, dim, case, expected[case], args.runs) for case in QUERIES}
        reports[label]["conversion_seconds"] = conversions(facts, args.runs)
    metadata = {name: version(name) for name in ("repark-dotnet", "pyarrow", "pandas", "polars")}
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(
            {
                "python": platform.python_version(),
                "packages": metadata,
                "rows": args.rows,
                "runs": args.runs,
                "workloads": reports,
            },
            output,
            indent=2,
            allow_nan=False,
        )


if __name__ == "__main__":
    main()
