"""Balanced installed-wheel W=1/W=256 trials, including ordinary SQL and a resident control."""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from pathlib import Path
from statistics import median

IDENTITY = """
import hashlib, importlib.metadata, json, sys
from pathlib import Path
import repark_dotnet
root = Path(repark_dotnet.__file__).resolve().parent
hashes = lambda paths: {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}
print(json.dumps({"package": str(root), "version": importlib.metadata.version("repark-dotnet"),
                  "interpreter": sys.version, "python": hashes(root.rglob("*.py")),
                  "native": hashes(p for p in (root / "_bin").rglob("*") if p.is_file())}))
"""


def identify(root: Path, python: Path) -> dict:
    result = subprocess.run(
        [str(root / "scripts/iceberg/offline.sh"), str(python), "-c", IDENTITY],
        cwd=root,
        text=True,
        capture_output=True,
        check=True,
    )
    return json.loads(result.stdout)


def verify_provenance(identities: dict) -> None:
    control, candidate = identities["w1"], identities["w256"]
    for field in ("version", "interpreter", "python"):
        if control[field] != candidate[field]:
            raise ValueError(f"Control and candidate differ in {field}")
    if control["package"] == candidate["package"]:
        raise ValueError("Use separately installed control and candidate wheels")
    native1, native256 = control["native"], candidate["native"]
    if native1.keys() != native256.keys():
        raise ValueError("Native package file sets differ")
    differences = [name for name in native1 if native1[name] != native256[name]]
    if differences != ["_bin/RePark.Cli"]:
        raise ValueError(f"Expected only different native executables, got {differences}")


def verify_counts(value: dict, engine: str, rows: int) -> None:
    report = value["phases"]["requests"][0]["host"]
    counts = report["spillOperations"]
    expected = rows + 2 if engine == "w1" else 64 + math.ceil((rows - 64) / 256) + 2
    if counts.get("insert") != rows or counts.get("page-count") != expected:
        raise ValueError(
            f"Unexpected {engine} source accounting: {counts}; expected {rows} inserts/{expected} page counts"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--control-python", type=Path, required=True)
    parser.add_argument("--candidate-python", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--samples", type=int, default=6)
    parser.add_argument("--rows", type=int, choices=[32768], default=32768, help="Qualified source-batch fixture")
    parser.add_argument("--cpus", default="8-11")
    args = parser.parse_args()
    if not 6 <= args.samples <= 20:
        parser.error("Use 6..20 balanced pairs")
    args.output_dir.mkdir(parents=True, exist_ok=False)
    root = Path(__file__).resolve().parents[3]
    engines = {"w1": args.control_python.absolute(), "w256": args.candidate_python.absolute()}
    identities = {engine: identify(root, python) for engine, python in engines.items()}
    verify_provenance(identities)
    observations = []
    variants = [("spill", False), ("spill", True), ("memory", False)]
    # Predeclared before collecting a trial: >=10% source-index improvement in
    # both distributions, with <=3% regression in either ordinary spilled SQL median.
    criterion = {"minimum_source_index_improvement_percent": 10, "maximum_ordinary_sql_regression_percent": 3}
    (args.output_dir / "method.json").write_text(
        json.dumps(
            {
                "criterion": criterion,
                "samples": args.samples,
                "rows": args.rows,
                "cpus": args.cpus,
                "engines": {k: str(v) for k, v in engines.items()},
                "identities": identities,
                "variants": variants,
                "fixture": "synthetic; every trial checks current rows, pinned rows and scratch cleanup",
            },
            indent=2,
        )
        + "\n"
    )
    for pair in range(args.samples):
        patterns = ["repeated", "distinct"] if pair % 2 == 0 else ["distinct", "repeated"]
        modes = variants if pair % 2 == 0 else list(reversed(variants))
        for pattern in patterns:
            for mode, profile in modes:
                order = ["w1", "w256"] if pair % 2 == 0 else ["w256", "w1"]
                for engine in order:
                    key = f"{pair + 1}-{pattern}-{mode}-{'profile' if profile else 'ordinary'}-{engine}"
                    command = [
                        sys.executable,
                        str(root / "scripts/ci/watch_resources.py"),
                        "--interval",
                        "0.5",
                        "--min-free-disk-bytes",
                        str(20 << 30),
                        "--min-free-ram-bytes",
                        str(16 << 30),
                        "--report",
                        str(args.output_dir / f"{key}-resources.json"),
                        "--disk-path",
                        str(root),
                        "--",
                        str(root / "scripts/iceberg/offline.sh"),
                        "taskset",
                        "-c",
                        args.cpus,
                        str(engines[engine]),
                        str(root / "tools/benchmarks/iceberg_merge_probes.py"),
                        "--pattern",
                        pattern,
                        "--mode",
                        mode,
                        "--rows",
                        str(args.rows),
                    ]
                    if profile:
                        command.append("--profile")
                    result = subprocess.run(command, cwd=root, text=True, capture_output=True)
                    (args.output_dir / f"{key}.log").write_text(result.stdout + result.stderr)
                    result.check_returncode()
                    value = json.loads(
                        next(line for line in reversed(result.stdout.splitlines()) if line.startswith("{"))
                    )
                    if not all(value[k] for k in ("rows_verified", "pin_verified", "scratch_empty")):
                        raise ValueError("Fixture verification failed")
                    if value["version"] != identities[engine]["version"]:
                        raise ValueError("Trial package version changed after provenance check")
                    if profile:
                        verify_counts(value, engine, args.rows)
                    value.update(engine=engine, pair=pair + 1, profile=profile)
                    observations.append(value)
                    with (args.output_dir / "trials.jsonl").open("a") as log:
                        log.write(json.dumps(value) + "\n")
                    print(f"{key}: {value['seconds']:.6f}s", flush=True)
    summaries = []
    accepted = True
    for pattern in ("repeated", "distinct"):
        for mode, profile in variants:
            medians, sources = {}, {}
            for engine in engines:
                rows = [
                    v
                    for v in observations
                    if (v["pattern"], v["mode"], v["profile"], v["engine"]) == (pattern, mode, profile, engine)
                ]
                medians[engine] = median(v["seconds"] for v in rows)
                if profile:
                    sources[engine] = median(
                        v["phases"]["requests"][0]["host"]["meterPhases"]["merge/source-index"]["totalMs"] for v in rows
                    )
            delta = (medians["w256"] / medians["w1"] - 1) * 100
            item = {
                "pattern": pattern,
                "mode": mode,
                "profile": profile,
                "median_seconds": medians,
                "percent_change": delta,
            }
            if mode == "spill" and not profile:
                accepted &= delta <= criterion["maximum_ordinary_sql_regression_percent"]
            if profile:
                improvement = (1 - sources["w256"] / sources["w1"]) * 100
                item.update(median_source_index_ms=sources, source_index_improvement_percent=improvement)
                accepted &= improvement >= criterion["minimum_source_index_improvement_percent"]
            summaries.append(item)
    summary = {"criterion": criterion, "candidate_passed_gate": accepted, "results": summaries}
    (args.output_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
