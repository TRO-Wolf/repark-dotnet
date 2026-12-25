"""Opt-in paired comparison of installed RePark .NET wheels on the engines.py integer query."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import TextIO, cast

import pyarrow as pa
import pyarrow.parquet as pq

Row = tuple[int, int, int]
Object = dict[str, object]
GROUPS = 128
ROW_GROUP_SIZE = 65536


def expected(rows: int) -> list[Row]:
    """Closed-form oracle; no engine or input-file result supplies expected values."""
    result: list[Row] = []
    for key in range(GROUPS):
        first = rows // 2 + (key - rows // 2) % GROUPS
        if first < rows:
            count = 1 + (rows - first - 1) // GROUPS
            result.append((key, count, count * (2 * first + (count - 1) * GROUPS) // 2))
    return result


def verify(actual: list[Row], rows: int) -> None:
    if sorted(actual) != expected(rows):
        raise ValueError("Result disagrees with the independent grouped totals")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def generate(path: Path, rows: int) -> None:
    """Use the same ordered values, schema, grouping and row groups as engines.py."""
    schema = pa.schema([("k", pa.int64()), ("v", pa.int64())])
    with pq.ParquetWriter(path, schema) as writer:
        for start in range(0, rows, ROW_GROUP_SIZE):
            values = range(start, min(start + ROW_GROUP_SIZE, rows))
            writer.write_table(pa.table({"k": [v % GROUPS for v in values], "v": values}, schema=schema))
    path.chmod(0o444)


def sample_order(iteration: int) -> tuple[str, str]:
    return ("baseline", "candidate") if iteration % 2 == 0 else ("candidate", "baseline")


def emit(data: Object) -> None:
    print(json.dumps(data, allow_nan=False), flush=True)


def worker(path: Path, rows: int, workers: int) -> None:
    # Import only inside the selected interpreter, so its installed wheel is measured.
    from repark_dotnet import Session
    from repark_dotnet._transport import _host_command

    command = _host_command()
    native = json.loads(subprocess.check_output([*command, "--identity"], timeout=10))
    sql = f"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM numbers WHERE v >= {rows // 2} GROUP BY k"
    with Session(reuse_worker=True, parquet_parallelism=workers, execution_parallelism=workers) as session:
        session.read.parquet(path).createOrReplaceTempView("numbers")
        emit(
            {
                "python": sys.version,
                "python_executable": sys.executable,
                "repark_dotnet": version("repark-dotnet"),
                "pyarrow": version("pyarrow"),
                "native_identity": native,
                "native_command": command,
                "native_sha256": sha256(Path(command[-1])),
                "input_sha256": sha256(path),
            }
        )
        for line in sys.stdin:
            action = json.loads(line)
            if action == "close":
                return
            if action == "query":
                before = perf_counter()
                actual = [(r["k"], r["n"], r["total"]) for r in session.sql(sql).collect()]
                elapsed = perf_counter() - before
                verify(actual, rows)
                emit({"seconds": elapsed, "verified": True})
            elif action == "profile":
                profile = session.sql(sql).profile()
                if (
                    profile["outputRows"] != len(expected(rows))
                    or profile["currentMemoryBytes"]
                    or profile["currentSpillBytes"]
                ):
                    raise ValueError("Profile reported incorrect cardinality or unreleased query state")
                emit({"profile": profile})
            else:
                raise ValueError(f"Unknown worker action: {action}")


class Runner:
    """One persistent Python session and reusable native worker per variant."""

    def __init__(self, python: Path, cli: Path | None, path: Path, rows: int, workers: int) -> None:
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        environment.pop("REPARK_CLI", None)
        environment.pop("QENGINE_CLI", None)
        environment["PYTHONNOUSERSITE"] = "1"
        for variable in ("POLARS_MAX_THREADS", "RAYON_NUM_THREADS", "TOKIO_WORKER_THREADS"):
            environment[variable] = str(workers)
        if cli is not None:
            environment["REPARK_CLI"] = str(cli)
        self.process = subprocess.Popen(
            [str(python), str(Path(__file__).resolve()), "--worker", str(path), str(rows), str(workers)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env=environment,
            cwd=path.parent,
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
            raise RuntimeError("Comparison worker exited; see stderr for its diagnostic")
        result = json.loads(line)
        if not isinstance(result, dict):
            raise ValueError("Comparison worker returned a non-object response")
        return cast(Object, result)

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
        self.input.close()
        self.output.close()


def compare(
    path: Path,
    rows: int,
    samples: int,
    warmups: int,
    workers: int,
    baseline_python: Path,
    candidate_python: Path,
    baseline_cli: Path | None,
    candidate_cli: Path | None,
) -> Object:
    input_hash = sha256(path)
    with ExitStack() as cleanup:
        runners: dict[str, Runner] = {}
        for name, python, cli in (
            ("baseline", baseline_python, baseline_cli),
            ("candidate", candidate_python, candidate_cli),
        ):
            runner = Runner(python, cli, path, rows, workers)
            cleanup.callback(runner.close)
            runners[name] = runner
            if runner.metadata["input_sha256"] != input_hash:
                raise ValueError("Comparison workers observed different input files")
        warm: dict[str, list[float]] = {name: [] for name in runners}
        times: dict[str, list[float]] = {name: [] for name in runners}
        orders: list[tuple[str, str]] = []
        for iteration in range(warmups + samples):
            # Start the measured sequence with baseline first, regardless of warmup count.
            order = sample_order(iteration if iteration < warmups else iteration - warmups)
            if iteration >= warmups:
                orders.append(order)
            for name in order:
                response = runners[name].request("query")
                if response.get("verified") is not True:
                    raise ValueError("Comparison worker did not verify its result")
                target = warm if iteration < warmups else times
                target[name].append(float(cast(float, response["seconds"])))
        variants: Object = {}
        for name, runner in runners.items():
            variants[name] = {
                **runner.metadata,
                "warmup_seconds": warm[name],
                "sample_seconds": times[name],
                "median_seconds": median(times[name]),
                **runner.request("profile"),
            }
    if sha256(path) != input_hash:
        raise ValueError("Input changed during comparison")
    return {
        "workload": "engines-integer-groups-v1",
        "verified": True,
        "sql": f"SELECT k, COUNT(*) AS n, SUM(v) AS total FROM numbers WHERE v >= {rows // 2} GROUP BY k",
        "rows": rows,
        "groups": GROUPS,
        "output_groups": len(expected(rows)),
        "workers": workers,
        "warmups": warmups,
        "samples": samples,
        "sample_order": orders,
        "variants": variants,
        "candidate_over_baseline": median(times["candidate"]) / median(times["baseline"]),
        "input": {
            "sha256": input_hash,
            "bytes": path.stat().st_size,
            "row_group_size": ROW_GROUP_SIZE,
            "generator": "v=range(rows), k=v%128",
            "schema": "k:int64,v:int64",
            "pyarrow": version("pyarrow"),
        },
        "host": {"platform": platform.platform(), "machine": platform.machine(), "node": platform.node()},
    }


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        worker(Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-python", type=Path, default=Path(sys.executable))
    parser.add_argument("--candidate-python", type=Path, default=Path(sys.executable))
    parser.add_argument("--baseline-cli", type=Path)
    parser.add_argument("--candidate-cli", type=Path)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=4)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--samples", "--runs", type=int, default=5)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.rows <= 100_000_000 or args.warmups < 1 or args.samples < 1:
        parser.error("Specify 1 to 100,000,000 rows, at least one warmup and at least one sample")
    for name in ("baseline_python", "candidate_python", "baseline_cli", "candidate_cli"):
        value = getattr(args, name)
        if value is not None and (not value.is_absolute() or not value.is_file() or not os.access(value, os.X_OK)):
            parser.error(f"--{name.replace('_', '-')} must name an absolute executable file")
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-paired-groups-") as folder:
        path = Path(folder) / "numbers.parquet"
        generate(path, args.rows)
        report = compare(
            path,
            args.rows,
            args.samples,
            args.warmups,
            args.workers,
            args.baseline_python,
            args.candidate_python,
            args.baseline_cli,
            args.candidate_cli,
        )
        args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(args.output), "candidate_over_baseline": report["candidate_over_baseline"]}))


if __name__ == "__main__":
    main()
