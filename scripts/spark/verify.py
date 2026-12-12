#!/usr/bin/env python3
"""Run the declared Classic Spark cases and emit the measured compatibility matrix."""

from __future__ import annotations

import argparse
import importlib.metadata as metadata
import json
import os
import platform
import sys
import time
from collections import defaultdict
from importlib.util import find_spec
from pathlib import Path
from typing import TypedDict

import pytest

ROOT = Path(__file__).resolve().parents[2]
MATRIX = Path(__file__).with_name("case-matrix.json")


class _Case(TypedDict):
    id: str
    phase: str
    route: str
    signature: str
    input_types: list[str]
    mode: str
    result: str
    nullability: str
    ordering: str
    error_class: str | None
    test_id: str


class _ManifestCase(_Case, total=False):
    expected_count: int
    profiles: dict[str, str]
    next_step: str


class _Manifest(TypedDict):
    matrix_version: int
    profiles: dict[str, str]
    cases: list[_ManifestCase]


class _TestResult(TypedDict):
    test_id: str
    status: str


class _CaseStatus(_ManifestCase):
    status: str


class _CaseReport(_CaseStatus, total=False):
    executed: list[_TestResult]


class MatrixReport(TypedDict):
    matrix_version: int
    profile: str
    spark_version: str
    spark_master: str
    phase: str
    python: str
    architecture: str
    qengine_module: str | None
    python_packages: list[tuple[str, str]]
    elapsed_seconds: float
    cases: list[_CaseReport]


class Results:
    def __init__(self) -> None:
        self.collected: set[str] = set()
        self.reports: dict[str, dict[str, str]] = defaultdict(dict)

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        self.collected = {item.nodeid for item in session.items}

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        self.reports[report.nodeid][report.when] = "xfail" if hasattr(report, "wasxfail") else report.outcome

    def status(self, node_id: str) -> str:
        outcomes = self.reports[node_id]
        if "failed" in outcomes.values():
            return "failed"
        if outcomes == dict.fromkeys(("setup", "call", "teardown"), "passed"):
            return "verified"
        if outcomes:
            return "incomplete"
        return "missing"


def matches(selector: str, node_id: str) -> bool:
    return node_id == selector or node_id.startswith(selector + "[")


def write_matrix(path: Path, report: MatrixReport) -> None:
    headings = ("Status", "Case", "Route", "Signature", "Result", "Next step")
    lines = [
        f"# Spark {report['spark_version']} compatibility",
        "",
        "| " + " | ".join(headings) + " |",
        "| " + " | ".join(["---"] * len(headings)) + " |",
    ]
    for case in report["cases"]:
        values = (
            case["status"],
            case["id"],
            case["route"],
            case["signature"],
            case["result"],
            case.get("next_step", ""),
        )
        lines.append("| " + " | ".join(value.replace("|", r"\|") for value in values) + " |")
    path.write_text("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, choices=("spark35", "spark43"))
    parser.add_argument("--output", required=True, type=Path, help="A new evidence directory")
    parser.add_argument("--phase", choices=("s0", "s2", "s3", "all"), default="all")
    parser.add_argument("--spark-master", choices=("local[2]", "local-cluster[2,1,512]"), default="local[2]")
    args = parser.parse_args()

    manifest: _Manifest = json.loads(MATRIX.read_text())
    expected = manifest["profiles"][args.profile]
    installed = metadata.version("pyspark")
    if installed != expected:
        parser.error(f"{args.profile} requires PySpark {expected}, found {installed}")
    if os.environ.get("SPARK_REMOTE") or os.environ.get("SPARK_CONNECT_MODE_ENABLED"):
        parser.error("Classic qualification requires a Classic Spark environment")

    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    os.chdir(ROOT)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["TZ"] = "UTC"
    time.tzset()

    active = []
    deferred: list[_CaseReport] = []
    for case in manifest["cases"]:
        if args.phase != "all" and args.phase != case["phase"]:
            continue
        disposition = case.get("profiles", {}).get(args.profile, "required")
        if disposition == "required":
            active.append(case)
        else:
            deferred.append({**case, "status": disposition})

    results = Results()
    options = [
        "-q",
        "--rootdir",
        str(ROOT),
        "--spark-artifacts",
        str(args.output),
        "--spark-master",
        args.spark_master,
        "--junitxml",
        str(args.output / "junit.xml"),
    ]
    started = time.monotonic()
    exit_code = pytest.main([*options, *(case["test_id"] for case in active)], plugins=[results])
    checked: list[_CaseReport] = []
    for case in active:
        nodes = sorted(node_id for node_id in results.collected if matches(case["test_id"], node_id))
        expected_count = case.get("expected_count", 1)
        status = "verified"
        if len(nodes) != expected_count:
            status = "missing"
        elif any(results.status(node) != "verified" for node in nodes):
            status = "failed"
        checked.append(
            {
                **case,
                "status": status,
                "executed": [{"test_id": node, "status": results.status(node)} for node in nodes],
            }
        )
    report: MatrixReport = {
        "matrix_version": manifest["matrix_version"],
        "profile": args.profile,
        "spark_version": installed,
        "spark_master": args.spark_master,
        "phase": args.phase,
        "python": sys.version,
        "architecture": platform.machine(),
        "qengine_module": getattr(find_spec("qengine"), "origin", None),
        "python_packages": sorted({(d.metadata["Name"], d.version) for d in metadata.distributions()}),
        "elapsed_seconds": time.monotonic() - started,
        "cases": [*checked, *deferred],
    }
    (args.output / "compatibility.json").write_text(json.dumps(report, indent=2) + "\n")
    write_matrix(args.output / "compatibility.md", report)
    return int(exit_code != 0 or any(case["status"] != "verified" for case in checked))


if __name__ == "__main__":
    sys.exit(main())
