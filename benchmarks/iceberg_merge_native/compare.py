"""Alternate two built native MERGE probes under the local resource supervisor."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from statistics import median


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--control", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--dotnet", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--samples", type=int, default=6)
    parser.add_argument("--rows", type=int, default=32768)
    parser.add_argument("--profile", action="store_true")
    parser.add_argument(
        "--matched", action="store_true", help="Probe sources whose flags are already set; isolate lookups."
    )
    parser.add_argument(
        "--candidate-matched", action="store_true", help="Set source flags only in the candidate probe."
    )
    parser.add_argument("--kind", choices=["merge", "probes", "both"], default="both")
    parser.add_argument("--pattern", choices=["repeated", "distinct", "both"], default="both")
    parser.add_argument("--cpus", default="8-11")
    args = parser.parse_args()
    if args.samples < 6:
        parser.error("Use at least six alternating samples")
    if (args.matched or args.candidate_matched) and args.kind != "probes":
        parser.error("Matched sources require --kind probes")
    args.output_dir.mkdir(parents=True, exist_ok=False)
    root = Path(__file__).resolve().parents[2]
    engines = {"control": args.control.resolve(), "candidate": args.candidate.resolve()}
    observations = []
    kinds = ["merge", "probes"] if args.kind == "both" else [args.kind]
    patterns = ["repeated", "distinct"] if args.pattern == "both" else [args.pattern]
    for kind in kinds:
        for pattern in patterns:
            for trial in range(1, args.samples + 1):
                order = ["control", "candidate"] if trial % 2 else ["candidate", "control"]
                for engine in order:
                    key = f"{kind}-{pattern}-{trial}-{engine}"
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
                        str(args.dotnet.resolve()),
                        str(engines[engine]),
                        "--kind",
                        kind,
                        "--pattern",
                        pattern,
                        "--rows",
                        str(args.rows),
                    ]
                    if args.profile:
                        command.append("--profile")
                    if args.matched or (engine == "candidate" and args.candidate_matched):
                        command.append("--matched")
                    result = subprocess.run(command, cwd=root, text=True, capture_output=True, check=True)
                    (args.output_dir / f"{key}.log").write_text(result.stdout + result.stderr)
                    value = json.loads(
                        next(line for line in reversed(result.stdout.splitlines()) if line.startswith("{"))
                    )
                    value.update(engine=engine, trial=trial)
                    observations.append(value)
                    with (args.output_dir / "trials.jsonl").open("a") as output:
                        output.write(json.dumps(value) + "\n")
                    print(f"{key}: {value['seconds']:.6f}s", flush=True)
    summary = []
    for kind in kinds:
        for pattern in patterns:
            times = {}
            phases = {}
            for engine in engines:
                rows = [
                    r for r in observations if r["kind"] == kind and r["pattern"] == pattern and r["engine"] == engine
                ]
                times[engine] = median(r["seconds"] for r in rows)
                phases[engine] = {
                    phase: median(r["phases_ms"].get(phase, 0) for r in rows)
                    for phase in sorted({p for r in rows for p in r["phases_ms"]})
                }
            item = {
                "kind": kind,
                "pattern": pattern,
                "median_seconds": times,
                "percent_change": (times["candidate"] / times["control"] - 1) * 100,
                "median_phases_ms": phases,
            }
            if kind == "probes":
                for field in ("add_seconds", "probe_seconds"):
                    item["median_" + field] = {
                        engine: median(
                            r["verification"][field]
                            for r in observations
                            if r["kind"] == kind and r["pattern"] == pattern and r["engine"] == engine
                        )
                        for engine in engines
                    }
            summary.append(item)
    (args.output_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
