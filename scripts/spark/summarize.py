"""Validate the installed matrix against its wheel and produce a compact report."""

from __future__ import annotations

import argparse
import json
from base64 import urlsafe_b64encode
from collections.abc import Mapping
from hashlib import sha256
from pathlib import Path
from typing import Any
from xml.etree import ElementTree
from zipfile import ZipFile

GATES = {"spark35", "spark43", "spark35-dual", "connect43", "iceberg-catalog", "iceberg-jdbc"}


def require(value: object, message: str) -> None:
    if not value:
        raise ValueError(message)


def validate_wheel(wheel: Path, installed: Mapping[str, str]) -> str:
    records = []
    with ZipFile(wheel) as archive:
        for item in archive.namelist():
            if "/purelib/qengine/" not in item:
                continue
            name = item.split("/purelib/", 1)[1]
            digest = sha256(archive.read(item))
            if name == "qengine/_bin/QEngine.Cli":
                require(digest.hexdigest() == installed["native_host_sha256"], "Incorrect bundled host")
            records.append(f"{name}=sha256:{urlsafe_b64encode(digest.digest()).decode().rstrip('=')}")
    calculated = sha256("\n".join(sorted(records)).encode()).hexdigest()
    require(records and calculated == installed["package_record_sha256"], "Wheel differs from matrix installation")
    return sha256(wheel.read_bytes()).hexdigest()


def verify_sql_history(partitioned: Mapping[str, Any], release: tuple[int, ...]) -> None:
    """The 0.73 fixture added two BY NAME inserts and a parallel Spark control table."""
    snapshots = partitioned["sql_snapshots"]
    expected = 5 if release >= (0, 73) else 3

    def complete(ids: object) -> bool:
        return (
            isinstance(ids, list)
            and len(ids) == expected
            and all(type(value) is int and value > 0 for value in ids)
            and len(set(ids)) == expected
        )

    require(complete(snapshots), "Incomplete or repeated SQL snapshot IDs")
    if release < (0, 73):
        return
    sql = partitioned.get("sql_writes")
    require(
        isinstance(sql, dict)
        and sql.get("native_snapshot_ids") == snapshots
        and complete(sql.get("spark_snapshot_ids"))
        and sql.get("operations") == ["append"] * 4 + ["overwrite"]
        and sql.get("rows") == [4, 6, 7, 8, 1]
        and sql.get("spark_by_name_sql") is True,
        "Missing or inconsistent SQL write comparison",
    )


def summary(root: Path, wheel: Path) -> dict[str, object]:
    digests = {}

    def read(path: str) -> bytes:
        data = (root / path).read_bytes()
        digests[path] = sha256(data).hexdigest()
        return data

    def load(path: str) -> dict[str, Any]:
        return json.loads(read(path))

    installed = load("installed-wheel.json")
    wheel_hash = validate_wheel(wheel, installed)
    statuses = read("status.tsv").decode().splitlines()
    require(statuses[0] == "gate\tstatus", "Invalid status header")
    gates = dict(row.split("\t") for row in statuses[1:])
    require(set(gates) == GATES and len(statuses) == len(gates) + 1, "Missing or repeated gate")
    require(all(value == "passed" for value in gates.values()), "Matrix has incomplete gates")

    resources = {}
    tests = {}
    for gate in sorted(gates):
        usage = load(f"resources/{gate}.json")
        require(
            usage["status"] == "passed" and usage["childExitCode"] == 0 and usage["sampleCount"] > 0,
            f"No successful resource record for {gate}",
        )
        host = usage["hosts"]["coordinator"]
        resources[gate] = {
            "seconds": usage["elapsedSeconds"],
            "peak_tree_rss_bytes": usage["peakSampledChildTreeRssBytes"],
            "min_ram_bytes": host["minEffectiveAvailableRamBytes"],
            "min_disk_bytes": min(host["minDiskFreeBytes"].values()),
        }
        if gate.startswith("spark") or gate == "iceberg-catalog":
            cases = ElementTree.fromstring(read(f"{gate}/junit.xml")).findall(".//testcase")
            require(
                cases
                and not any(case.find(tag) is not None for case in cases for tag in ("error", "failure", "skipped")),
                f"Incomplete tests for {gate}",
            )
            tests[gate] = len(cases)

    orders = load("spark35-dual/bridge-orders/verification.json")
    retry = load("spark35-dual/bridge-retry/verification.json")
    require(len(set(orders["executors"])) == 2, "Two executor IDs required")
    failed = retry["failed_attempt"]
    require(
        any(
            w["partition_id"] == failed["partition_id"] and w["attempt_number"] > failed["attempt_number"]
            for w in retry["winning_attempts"]
        ),
        "No verified retry",
    )
    connect = load("connect43/verification.json")
    require(
        connect["session_stopped"]
        and connect["protocol_checks"]
        and all(connect["protocol_checks"].values())
        and "java" not in connect["sampled_process_executables"],
        "Connect verification incomplete",
    )
    jdbc = load("iceberg-jdbc/verification.json")
    require(
        jdbc["history"] == jdbc["snapshot_ids"]
        and len(set(jdbc["history"])) == 3
        and jdbc["write_receipt"]["snapshot_id"] == jdbc["history"][1]
        and jdbc["position_delete_files"],
        "Iceberg publication or delete evidence incomplete",
    )
    result = {
        "wheel": wheel.name,
        "sha256": wheel_hash,
        "installed": installed,
        "gates": gates,
        "junit_passed": tests,
        "executor_ids": orders["executors"],
        "retried_partition": failed["partition_id"],
        "connect_checks": connect["protocol_checks"],
        "jdbc_history": jdbc["history"],
        "resources": resources,
        "evidence_sha256": digests,
    }
    if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 49):
        writer = jdbc["native_writer_v2"]
        partitioned = jdbc["partitioned_writer_v2"]
        require(
            writer["native_snapshot_sequences"] == [1, 2, 3]
            and writer["native_snapshot_operations"] == ["append", "append", "overwrite"]
            and len(set(writer["native_snapshot_ids"] + [writer["spark_append_snapshot_id"]])) == 4
            and partitioned["native_snapshot_id"] != partitioned["spark_append_snapshot_id"]
            and partitioned["rows"] == 9,
            "Native WriterV2 or bucketed Spark interoperability evidence incomplete",
        )
        result.update(partitioned_writer_rows=partitioned["rows"])
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 50):
            verify_sql_history(partitioned, tuple(map(int, installed["version"].split(".")[:2])))
            dynamic = partitioned["dynamic_overwrite"]
            require(
                dynamic["base"] == partitioned["spark_append_snapshot_id"]
                and len({dynamic["base"], dynamic["native"], dynamic["spark"]}) == 3
                and partitioned["decimal_snapshot"] > 0
                and dynamic["rows"] > 3,
                "SQL write, dynamic partition overwrite or historical snapshot evidence incomplete",
            )
            result.update(dynamic_overwrite_rows=dynamic["rows"])
    if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 8):
        required = {
            "native-keyed-deduplication",
            "native-union-by-name-widens-and-inserts-typed-nulls",
            "native-na-filters-and-fills",
            "native-grouped-aggregates-and-predicates",
        }
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 10):
            required.update(
                {
                    "native-text-scalars",
                    "native-date-parts",
                    "native-when-branches",
                    "native-existence-joins",
                    "native-derived-table",
                }
            )
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 26):
            required.add("native-membership-and-string-predicates")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 27):
            required.add("native-offset-windows-and-null-order")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 28):
            required.add("native-grouped-having-and-distinct-count")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 29):
            required.add("native-calendar-and-unicode-transforms")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 30):
            required.add("native-positional-set-operations")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 39):
            required.add("native-true-division")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 39):
            required.add("native-correlated-filters")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 41):
            required.add("native-aggregate-frames")
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 87):
            required.update(
                f"orders-{case}" for case in ("positive", "missing", "credits", "totals", "counts", "distinct")
            )
        for profile in ("spark35", "spark43"):
            evidence = load(f"{profile}/compatibility.json")
            actual = [case for case in evidence["cases"] if case["id"] in required]
            require(
                len(actual) == len(required)
                and {case["id"] for case in actual} == required
                and all(
                    case["status"] == "verified"
                    and len(case["executed"]) == 1
                    and case["executed"][0]["status"] == "verified"
                    for case in actual
                ),
                f"Native batch comparisons incomplete for {profile}",
            )
        same = jdbc["same_commit_delete_snapshot_id"]
        profiles = jdbc["qengine_profiles"]
        for snapshot in (jdbc["history"][-1], same):
            for operation in ("native", "native_projected"):
                profile = profiles[f"{snapshot}/{operation}"]
                require(
                    profile["arrowScans"] == 0 and profile["parquetRowGroupsRead"] > 0,
                    "Native delete coverage did not read Parquet directly",
                )
        require(
            profiles[f"{same}/native_projected"]["parquetRowGroupsSkipped"] == 1,
            "Missing same-commit row group pruning evidence",
        )
        result.update(native_batch_cases_per_profile=len(required), same_commit_delete_snapshot_id=same)
    if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 9):
        snapshot = jdbc["equality_delete_snapshot_id"]
        equality = jdbc["qengine_profiles"][f"{snapshot}/native_equality"]
        require(
            equality["arrowScans"] == 0 and equality["parquetRowGroupsRead"] > 0 and equality["outputRows"] == 3,
            "Missing native equality delete coverage",
        )
        operations = {
            "grouped",
            "left_join",
            "plan_id_self_join",
            "qualified_star",
            "right_join",
            "union_and_distinct",
            "simultaneous_projection",
        }
        if tuple(map(int, installed["version"].split(".")[:2])) >= (0, 10):
            operations.update({"existence_joins", "conditional_scalars", "derived_table"})
        require(
            all(connect["dataframe"].get(op) for op in operations)
            and connect["protocol_checks"].get("join_cancellation"),
            "Connect DataFrame coverage incomplete",
        )
        result.update(equality_delete_snapshot_id=snapshot, connect_dataframe_checks=sorted(operations))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("matrix", type=Path)
    parser.add_argument("--wheel", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(summary(args.matrix, args.wheel), indent=2))
