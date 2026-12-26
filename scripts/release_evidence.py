"""Check the installed release and save its verification evidence."""

from __future__ import annotations

import hashlib
import json
import platform
import subprocess
import sys
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from xml.etree import ElementTree

from repark_dotnet._transport import _host_command


def require(condition: object, message: str) -> None:
    if not condition:
        raise SystemExit(message)


def verified_digest(first: Path, second: Path) -> str:
    """Require two distinct build outputs and fingerprint the bytes in both."""
    require(first.name == second.name and not first.samefile(second), "Expected independent builds of the same file")
    with first.open("rb") as left, second.open("rb") as right:
        digest = hashlib.file_digest(left, "sha256").hexdigest()
        require(digest == hashlib.file_digest(right, "sha256").hexdigest(), f"Rebuild mismatch for {first.name}")
    return digest


def main() -> None:
    wheel, rebuilt, report, lock = map(Path, sys.argv[1:])
    wheel_hash = verified_digest(wheel, rebuilt)
    inventory_hash = verified_digest(wheel.with_suffix(".cdx.json"), rebuilt.with_suffix(".cdx.json"))
    (host,) = _host_command()
    require(Path(host).is_relative_to(sys.prefix), "Host was loaded outside the wheel environment")
    require(files("repark_dotnet").joinpath("py.typed").is_file(), "Installed package has no PEP 561 marker")
    engine = json.loads(subprocess.check_output([host, "--identity"], text=True))
    require(engine["engineVersion"] == version("repark-dotnet"), "Engine and client versions differ")
    bom = json.loads(wheel.with_suffix(".cdx.json").read_text())
    package = bom["metadata"]["component"]
    require(
        bom["specVersion"] == "1.6"
        and package["version"] == engine["engineVersion"]
        and {"alg": "SHA-256", "content": wheel_hash} in package["hashes"],
        "Inventory does not identify the wheel",
    )
    by_name = {c["name"]: c for c in bom["components"]}
    for name, entry in json.loads(lock.read_text())["dependencies"]["net11.0"].items():
        if entry["type"] != "Project":
            require(by_name[name]["version"] == entry["resolved"], f"Inventory does not match the lock for {name}")
    (runtime,) = [c for c in by_name.values() if c["name"].startswith("Microsoft.NETCore.App.Runtime.")]
    require(runtime["version"] == engine["runtimeVersion"] and "pyarrow" in by_name, "Runtime inventory mismatch")
    xml = ElementTree.parse(report / "python.xml")
    cases = xml.findall(".//testcase")
    require(
        cases and not any(c.find(node) is not None for c in cases for node in ("failure", "skipped", "error")),
        "Python reference verification has failed, skipped or missing tests",
    )
    local_oracles = [c for c in cases if c.get("classname", "").split(".")[-1] == "test_spark_parity"]
    verified_inputs = [c for c in cases if c.get("classname", "").split(".")[-1] == "test_spark_verified_inputs_oracle"]
    require(verified_inputs, "Verified input comparisons did not run")
    required_checks = {
        "test_iceberg_operation_family": "test_reserved_uuid_rejects_append_and_allows_only_sql_merge",
        "test_spark_verified_inputs": "test_rejected_public_iceberg_create_and_append_have_no_mutation",
        "test_session_staging": "test_replaced_and_dropped_views_release_only_unreferenced_plans",
        "test_iceberg_receipt_validation": "test_negative_snapshot_reply_preserves_real_drain_cursor_and_retry",
    }
    for suite, name in required_checks.items():
        require(
            any(
                c.get("classname", "").split(".")[-1] == suite and c.get("name", "").split("[")[0] == name
                for c in cases
            ),
            f"Missing installed-wheel regression for {suite}",
        )
    shuffle_oracles = {
        "test_grouped_shuffle": "test_decimal_skewed_shuffle_matches_pinned_spark",
        "test_partitioned_join": "test_partitioned_join_matches_pinned_spark",
    }
    oracle = len(local_oracles)
    require(oracle > 0, "Local Spark comparisons did not run")
    for suite, name in shuffle_oracles.items():
        matches = [
            c
            for c in cases
            if c.get("classname", "").split(".")[-1] == suite and c.get("name", "").split("[")[0] == name
        ]
        require(matches, f"Missing Spark comparison for {suite}")
        oracle += len(matches)
    dotnet_tests = 0
    for filename in ("dotnet.trx", "iceberg.trx", "ta.trx"):
        counters = ElementTree.parse(report / filename).find(".//{*}Counters")
        if counters is None:
            raise ValueError(f"Missing .NET test counts in {filename}")
        require(
            int(counters.get("total", 0)) > 0 and counters.get("passed") == counters.get("total"),
            f".NET verification has failed, skipped or missing tests in {filename}",
        )
        dotnet_tests += int(counters.attrib["passed"])
    git_head = subprocess.run(["git", "rev-parse", "--verify", "HEAD"], capture_output=True, text=True)
    source: dict[str, str | bool | None] = {"revision": git_head.stdout.strip() or None}
    if git_head.returncode == 0:
        source["workingTreeModified"] = bool(
            subprocess.check_output(["git", "status", "--porcelain"], text=True).strip()
        )
    result = {
        "wheel": wheel.name,
        "sha256": wheel_hash,
        "inventorySha256": inventory_hash,
        "identicalBuilds": 2,
        "engine": engine,
        "source": source,
        "dotnetSdk": subprocess.check_output(["dotnet", "--version"], text=True).strip(),
        "python": platform.python_version(),
        "pyarrow": version("pyarrow"),
        "pyspark": version("pyspark"),
        "dotnetTests": dotnet_tests,
        "pythonTests": len(cases),
        "sparkComparisons": oracle + len(verified_inputs),
        "verifiedInputComparisons": len(verified_inputs),
        "requiredRegressions": required_checks,
    }
    (report / "release.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
