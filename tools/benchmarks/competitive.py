"""Opt-in, ordered-result-verified RePark .NET/Polars/DuckDB Parquet comparison.

Example: python tools/benchmarks/competitive.py --rows 1000000 10000000 100000000 --output results.json
Use --rows 257 --samples 1 --warmups 1 for a small smoke. No benchmark runs on import.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import subprocess
import sys
import tempfile
from collections.abc import Callable
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import TextIO, cast

import pyarrow as pa
import pyarrow.parquet as pq

Object = dict[str, object]
Row = tuple[int, ...]
Result = tuple[list[str], list[Row]]
WORKERS = 4
SCALES = (1_000_000, 10_000_000, 100_000_000)
CHUNK_ROWS = 65_536
HIGH_KEYS = 1_000_000
DIMENSION_ROWS = 4_096
OUTPUT_LIMIT = 256
TOP_K = 100
SCORE_KEYS = 997
ENGINES = ("repark_dotnet", "polars", "duckdb")
SCENARIOS = ("skewed", "high_cardinality", "join", "topk")
COLUMNS = {
    "skewed": ["skew_key", "n", "total"],
    "high_cardinality": ["high_key", "n", "total"],
    "join": ["bucket", "n", "total"],
    "topk": ["id", "score", "v"],
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def high_keys(rows: int) -> int:
    return min(HIGH_KEYS, (rows + 3) // 4)


def input_paths(root: Path) -> dict[str, Path]:
    return {name: root / f"{name}.parquet" for name in ("facts", "dimensions")}


def input_hashes(root: Path) -> dict[str, str]:
    return {name: sha256(path) for name, path in input_paths(root).items()}


def generate(root: Path, rows: int, chunk_rows: int = CHUNK_ROWS) -> Object:
    """Bound Python/Arrow generation memory by chunk size, independent of scale."""
    if not 1 <= rows <= SCALES[-1] or not 1 <= chunk_rows <= CHUNK_ROWS:
        raise ValueError("Rows must be 1..100,000,000 and chunk rows must be 1..65,536")
    root.mkdir(parents=True, exist_ok=False)
    schemas = {
        "facts": pa.schema([(name, pa.int64()) for name in ("id", "skew_key", "high_key", "join_key", "score", "v")]),
        "dimensions": pa.schema([(name, pa.int64()) for name in ("join_key", "bucket", "weight")]),
    }
    files: Object = {}
    keys = high_keys(rows)
    for name, path in input_paths(root).items():
        count = rows if name == "facts" else DIMENSION_ROWS
        with pq.ParquetWriter(path, schemas[name], compression="snappy") as writer:
            for start in range(0, count, chunk_rows):
                ids = range(start, min(start + chunk_rows, count))
                data = (
                    {
                        "id": ids,
                        "skew_key": [0 if i % 10 < 9 else 1 + (i // 10) % 127 for i in ids],
                        "high_key": [i % keys for i in ids],
                        "join_key": [i % DIMENSION_ROWS for i in ids],
                        "score": [i % SCORE_KEYS for i in ids],
                        "v": [3 * i - 7 for i in ids],
                    }
                    if name == "facts"
                    else {"join_key": ids, "bucket": [i % 17 for i in ids], "weight": [i % 13 + 1 for i in ids]}
                )
                writer.write_table(pa.table(data, schema=schemas[name]), row_group_size=chunk_rows)
        path.chmod(0o444)
        files[name] = {
            "rows": count,
            "sha256": sha256(path),
            "bytes": path.stat().st_size,
            "row_groups": pq.read_metadata(path).num_row_groups,
            "schema": str(schemas[name]),
        }
    return files


def progression(rows: int, first: int, step: int) -> tuple[int, int]:
    """Count and sum v=3*id-7 over a residue class without scanning the input."""
    if first >= rows:
        return 0, 0
    count = (rows - 1 - first) // step + 1
    return count, 3 * count * (2 * first + (count - 1) * step) // 2 - 7 * count


def expected(scenario: str, rows: int) -> list[Row]:
    """Independent arithmetic oracle; bounded by keys/output, never input rows."""
    if rows < 1:
        raise ValueError("Rows must be positive")
    if scenario == "skewed":
        hot = [progression(rows, residue, 10) for residue in range(9)]
        result: list[Row] = [(0, sum(n for n, _ in hot), sum(total for _, total in hot))]
        for key in range(1, 128):
            count, total = progression(rows, 9 + (key - 1) * 10, 1270)
            if count:
                result.append((key, count, total))
        return result
    if scenario == "high_cardinality":
        keys = high_keys(rows)
        return [(key, *progression(rows, key, keys)) for key in range(min(keys, OUTPUT_LIMIT))]
    if scenario == "join":
        grouped: dict[int, tuple[int, int]] = {}
        lower = rows // 2
        for key in range(DIMENSION_ROWS):
            count, total = progression(rows, lower + (key - lower) % DIMENSION_ROWS, DIMENSION_ROWS)
            if count:
                bucket = key % 17
                old_count, old_total = grouped.get(bucket, (0, 0))
                grouped[bucket] = old_count + count, old_total + total * (key % 13 + 1)
        return [(key, *grouped[key]) for key in sorted(grouped)]
    if scenario == "topk":
        result = []
        for score in range(SCORE_KEYS - 1, -1, -1):
            for identity in range(score, rows, SCORE_KEYS):
                result.append((identity, score, 3 * identity - 7))
                if len(result) == min(TOP_K, rows):
                    return result
        return result
    raise ValueError(f"Unknown scenario: {scenario}")


def output_hash(columns: list[str], rows: list[Row]) -> str:
    return hashlib.sha256(json.dumps([columns, rows], separators=(",", ":")).encode()).hexdigest()


def verify(actual: Result, scenario: str, rows: int) -> str:
    columns, records = actual
    target = expected(scenario, rows)
    if (
        columns != COLUMNS[scenario]
        or any(type(value) is not int for record in records for value in record)
        or records != target
    ):
        raise ValueError(f"{scenario} result disagrees with the independent ordered integer oracle")
    return output_hash(columns, records)


def sql_for(scenario: str, rows: int) -> str:
    if scenario == "skewed":
        return "SELECT skew_key, COUNT(*) AS n, SUM(v) AS total FROM facts GROUP BY skew_key ORDER BY skew_key"
    if scenario == "high_cardinality":
        return (
            "SELECT high_key, COUNT(*) AS n, SUM(v) AS total FROM facts "
            f"GROUP BY high_key ORDER BY high_key LIMIT {OUTPUT_LIMIT}"
        )
    if scenario == "join":
        return (
            "SELECT bucket, COUNT(*) AS n, SUM(v * weight) AS total "
            "FROM facts INNER JOIN dimensions USING (join_key) "
            f"WHERE id >= {rows // 2} GROUP BY bucket ORDER BY bucket"
        )
    if scenario == "topk":
        return f"SELECT id, score, v FROM facts ORDER BY score DESC, id ASC LIMIT {TOP_K}"
    raise ValueError(f"Unknown scenario: {scenario}")


def emit(data: Object) -> None:
    print(json.dumps(data, allow_nan=False), flush=True)


def worker(name: str, root: Path, rows: int, scenario: str, memory_mib: int) -> None:
    metadata: Object = {
        "python": sys.version,
        "python_executable": sys.executable,
        "pyarrow": version("pyarrow"),
        "input_sha256": input_hashes(root),
        "workers_requested": WORKERS,
    }
    paths = input_paths(root)
    sql = sql_for(scenario, rows)
    query: Callable[[], Result]
    profile: Callable[[], Object]
    with ExitStack() as cleanup:
        if name == "repark_dotnet":
            import repark_dotnet
            from repark_dotnet import Session
            from repark_dotnet._transport import _host_command

            command = _host_command()
            native = json.loads(subprocess.check_output([*command, "--identity"], timeout=30))
            session = cleanup.enter_context(
                Session(
                    reuse_worker=True,
                    reuse_parquet_pages=False,
                    parquet_parallelism=WORKERS,
                    execution_parallelism=WORKERS,
                    max_state_rows=2**31 - 1,
                    max_memory_bytes=memory_mib << 20,
                    max_spill_bytes=memory_mib << 22,
                )
            )
            for table, path in paths.items():
                session.read.parquet(path).createOrReplaceTempView(table)
            metadata.update(
                repark_dotnet=version("repark-dotnet"),
                repark_dotnet_module=str(Path(repark_dotnet.__file__).resolve()),
                repark_dotnet_session_sha256=sha256(Path(repark_dotnet.__file__).with_name("session.py")),
                native_identity=native,
                native_command=command,
                native_sha256=sha256(Path(command[-1])),
                reuse_worker=True,
                reuse_parquet_pages=False,
                max_state_rows=2**31 - 1,
                max_memory_bytes=memory_mib << 20,
                max_spill_bytes=memory_mib << 22,
                spill_enabled=False,
            )

            def repark_dotnet_query() -> Result:
                table = session.sql(sql).toArrow()
                columns = table.column_names
                return columns, [tuple(record[column] for column in columns) for record in table.to_pylist()]

            def repark_dotnet_profile() -> Object:
                result = session.sql(sql).profile()
                if (
                    result["outputRows"] != len(expected(scenario, rows))
                    or result["currentMemoryBytes"]
                    or result["currentSpillBytes"]
                ):
                    raise ValueError("RePark .NET profile has incorrect output cardinality or unreleased state")
                return cast(Object, result)

            query, profile = repark_dotnet_query, repark_dotnet_profile
        elif name == "polars":
            import polars as pl

            if pl.thread_pool_size() != WORKERS:
                raise ValueError("Polars thread pool must have exactly four workers")
            facts, dimensions = (pl.scan_parquet(paths[table]) for table in ("facts", "dimensions"))

            def polars_plan() -> pl.LazyFrame:
                if scenario in ("skewed", "high_cardinality"):
                    key = "skew_key" if scenario == "skewed" else "high_key"
                    grouped = facts.group_by(key).agg(pl.len().alias("n"), pl.col("v").sum().alias("total")).sort(key)
                    return grouped if scenario == "skewed" else grouped.limit(OUTPUT_LIMIT)
                if scenario == "join":
                    return (
                        facts.filter(pl.col("id") >= rows // 2)
                        .join(dimensions, on="join_key", how="inner")
                        .group_by("bucket")
                        .agg(pl.len().alias("n"), (pl.col("v") * pl.col("weight")).sum().alias("total"))
                        .sort("bucket")
                    )
                return facts.select("id", "score", "v").sort(["score", "id"], descending=[True, False]).limit(TOP_K)

            def polars_query() -> Result:
                result = polars_plan().collect()
                return result.columns, cast(list[Row], result.rows())

            def polars_profile() -> Object:
                return {"optimized_plan": polars_plan().explain(optimized=True)}

            metadata.update(polars=version("polars"), polars_threads=pl.thread_pool_size())
            query, profile = polars_query, polars_profile
        elif name == "duckdb":
            import duckdb

            spill = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="competitive-duckdb-spill-"))
            connection = cleanup.enter_context(
                duckdb.connect(
                    config={
                        "threads": WORKERS,
                        "memory_limit": f"{memory_mib}MiB",
                        "max_temp_directory_size": f"{memory_mib * 4}MiB",
                        "temp_directory": spill,
                    }
                )
            )
            for table, path in paths.items():
                connection.read_parquet(str(path)).create_view(table)
            setting = connection.execute("SELECT current_setting('threads')").fetchone()
            if setting is None:
                raise ValueError("DuckDB did not report its thread setting")
            threads = setting[0]
            if threads != WORKERS:
                raise ValueError("DuckDB must have exactly four workers")

            def duckdb_query() -> Result:
                result = connection.execute(sql)
                return [column[0] for column in result.description], cast(list[Row], result.fetchall())

            def duckdb_profile() -> Object:
                return {"physical_plan": connection.execute("EXPLAIN " + sql).fetchall()}

            metadata.update(
                duckdb=version("duckdb"),
                duckdb_threads=threads,
                memory_limit_mib=memory_mib,
                max_temp_directory_size_mib=memory_mib * 4,
                spill_enabled=True,
            )
            query, profile = duckdb_query, duckdb_profile
        else:
            raise ValueError(f"Unknown engine: {name}")
        emit(metadata)
        for line in sys.stdin:
            action = json.loads(line)
            if action == "close":
                return
            if action == "query":
                before = perf_counter()
                actual = query()
                elapsed = perf_counter() - before
                digest = verify(actual, scenario, rows)
                emit({"seconds": elapsed, "verified": True, "output_sha256": digest})
            elif action == "profile":
                emit({"profile": profile()})
            else:
                raise ValueError(f"Unknown worker action: {action}")


class Runner:
    """A fresh interpreter isolates engine imports and process-wide thread settings."""

    def __init__(self, name: str, python: Path, root: Path, rows: int, scenario: str, memory_mib: int) -> None:
        environment = os.environ.copy()
        environment["PYTHONNOUSERSITE"] = "1"
        for variable in ("POLARS_MAX_THREADS", "RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS"):
            environment[variable] = str(WORKERS)
        self.process = subprocess.Popen(
            [
                str(python),
                str(Path(__file__).resolve()),
                "--worker",
                name,
                str(root),
                str(rows),
                scenario,
                str(memory_mib),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env=environment,
        )
        self.input = cast(TextIO, self.process.stdin)
        self.output = cast(TextIO, self.process.stdout)
        try:
            self.metadata = self.receive()
        except BaseException:
            self.close()
            raise

    def receive(self) -> Object:
        line = self.output.readline()
        if not line:
            raise RuntimeError("Competitive worker exited; see stderr for its diagnostic")
        data = json.loads(line)
        if not isinstance(data, dict):
            raise ValueError("Competitive worker returned a non-object response")
        return cast(Object, data)

    def request(self, action: str) -> Object:
        self.input.write(json.dumps(action) + "\n")
        self.input.flush()
        return self.receive()

    def close(self) -> None:
        if self.process.poll() is None:
            try:
                self.input.write('"close"\n')
                self.input.flush()
                self.process.wait(timeout=10)
            except (BrokenPipeError, subprocess.TimeoutExpired):
                self.process.kill()
                self.process.wait()
        try:
            self.input.close()
        except BrokenPipeError:
            pass
        self.output.close()


def sample_order(iteration: int) -> list[str]:
    names = list(ENGINES)
    start = iteration % len(names)
    return names[start:] + names[:start]


def checked_query(runner: Runner, digest: str) -> float:
    result = runner.request("query")
    elapsed = result.get("seconds")
    if (
        result.get("verified") is not True
        or result.get("output_sha256") != digest
        or type(elapsed) not in (int, float)
        or not math.isfinite(cast(float, elapsed))
        or cast(float, elapsed) <= 0
    ):
        raise ValueError("Competitive worker did not verify its result and positive finite timing")
    return float(cast(float, elapsed))


def compare(
    root: Path, rows: int, scenario: str, samples: int, warmups: int, python: Path, memory_mib: int = 8192
) -> Object:
    if min(rows, samples, warmups, memory_mib) < 1:
        raise ValueError("Rows, samples, warmups and memory MiB must be positive")
    sql = sql_for(scenario, rows)
    digest = output_hash(COLUMNS[scenario], expected(scenario, rows))
    inputs = input_hashes(root)
    first: dict[str, list[float]] = {name: [] for name in ENGINES}
    warm: dict[str, list[float]] = {name: [] for name in ENGINES}
    warmup: dict[str, list[float]] = {name: [] for name in ENGINES}
    first_metadata: dict[str, list[Object]] = {name: [] for name in ENGINES}
    orders = [sample_order(i) for i in range(samples)]

    def open_runner(name: str) -> Runner:
        runner = Runner(name, python, root, rows, scenario, memory_mib)
        if runner.metadata.get("input_sha256") != inputs:
            runner.close()
            raise ValueError("Competitive workers observed different input files")
        return runner

    for order in orders:
        for name in order:
            runner = open_runner(name)
            try:
                first[name].append(checked_query(runner, digest))
                first_metadata[name].append(runner.metadata)
            finally:
                runner.close()
    variants: Object = {}
    with ExitStack() as cleanup:
        runners: dict[str, Runner] = {}
        for name in ENGINES:
            runner = open_runner(name)
            cleanup.callback(runner.close)
            runners[name] = runner
        for iteration in range(warmups):
            for name in sample_order(iteration):
                warmup[name].append(checked_query(runners[name], digest))
        for order in orders:
            for name in order:
                warm[name].append(checked_query(runners[name], digest))
        # Every diagnostic execution is outside, and after, all timed actions.
        for name, runner in runners.items():
            variants[name] = {
                "runtime": runner.metadata,
                "first_process_metadata": first_metadata[name],
                "first_sample_seconds": first[name],
                "first_median_seconds": median(first[name]),
                "warmup_seconds": warmup[name],
                "warm_sample_seconds": warm[name],
                "warm_median_seconds": median(warm[name]),
                **runner.request("profile"),
            }
    if input_hashes(root) != inputs:
        raise ValueError("Input changed during competitive comparison")
    return {
        "verified": True,
        "sql": sql,
        "columns": COLUMNS[scenario],
        "expected_rows": expected(scenario, rows),
        "output_sha256": digest,
        "first_sample_order": orders,
        "warmup_order": [sample_order(i) for i in range(warmups)],
        "warm_sample_order": orders,
        "variants": variants,
        "repark_dotnet_over_competitor": {
            name: {
                "first": median(first["repark_dotnet"]) / median(first[name]),
                "warm": median(warm["repark_dotnet"]) / median(warm[name]),
            }
            for name in ("polars", "duckdb")
        },
    }


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        worker(sys.argv[2], Path(sys.argv[3]), int(sys.argv[4]), sys.argv[5], int(sys.argv[6]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, nargs="+", default=list(SCALES))
    parser.add_argument("--scenarios", choices=SCENARIOS, nargs="+", default=list(SCENARIOS))
    parser.add_argument("--workers", type=int, choices=[WORKERS], default=WORKERS)
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--memory-mib", type=int, default=8192)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--work-dir", type=Path, help="parent for temporary input files")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if any(not 1 <= rows <= SCALES[-1] for rows in args.rows) or min(args.samples, args.warmups, args.memory_mib) < 1:
        parser.error("Choose 1..100,000,000 rows and positive samples, warmups and memory MiB")
    if len(set(args.rows)) != len(args.rows) or len(set(args.scenarios)) != len(args.scenarios):
        parser.error("Rows and scenarios must not repeat")
    if not args.python.is_absolute() or not args.python.is_file() or not os.access(args.python, os.X_OK):
        parser.error("--python must be an absolute executable file")
    runs: list[Object] = []
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-competitive-", dir=args.work_dir) as folder:
        for rows in args.rows:
            root = Path(folder) / str(rows)
            before = perf_counter()
            inputs = generate(root, rows)
            generation = perf_counter() - before
            scenarios = {
                name: compare(root, rows, name, args.samples, args.warmups, args.python, args.memory_mib)
                for name in args.scenarios
            }
            runs.append(
                {
                    "rows": rows,
                    "high_cardinality_keys": high_keys(rows),
                    "inputs": inputs,
                    "generation_seconds": generation,
                    "scenarios": scenarios,
                }
            )
    report: Object = {
        "workload": "competitive-parquet-v1",
        "verified": True,
        "workers": WORKERS,
        "samples": args.samples,
        "warmups": args.warmups,
        "memory_mib": args.memory_mib,
        "memory_scope": "RePark .NET retained operator state and DuckDB buffer limit; Polars has no configured hard limit; not RSS caps",
        "spill_scope": "RePark .NET spilling disabled (spill_directory=None); DuckDB uses an isolated temporary directory capped at 4 * memory_mib; Polars uses its default collect engine",
        "timing_scope": "build query through fully materialized Python tuples, including scan, execution and output conversion; validation excluded",
        "first_scope": "one action in each fresh process/session; imports, setup and input hashing excluded; OS caches not flushed and hashing reads inputs",
        "warm_scope": "independent persistent processes/sessions after per-engine warmups; rebuild and execute every query; no result cache",
        "generator": {
            "version": 1,
            "chunk_rows": CHUNK_ROWS,
            "row_group_size": CHUNK_ROWS,
            "compression": "snappy",
            "pyarrow": version("pyarrow"),
            "source_sha256": sha256(Path(__file__)),
            "facts": "id=range(rows); v=3*id-7; skew_key=0 for id%10<9 else 1+(id//10)%127; high_key=id%min(1000000,ceil(rows/4)); join_key=id%4096; score=id%997",
            "dimensions": "join_key=range(4096); bucket=join_key%17; weight=join_key%13+1",
            "high_cardinality_output": "all keys aggregated; ORDER BY high_key LIMIT 256 bounds collection",
            "topk_order": "score DESC, id ASC; ties deterministic",
        },
        "host": {"platform": platform.platform(), "machine": platform.machine(), "node": platform.node()},
        "runs": runs,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(args.output), "verified": True, "rows": args.rows, "scenarios": args.scenarios}))


if __name__ == "__main__":
    main()
