from __future__ import annotations

import copy
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

import pytest

from tools.benchmarks.compare_tpch import COUNTERS, SWITCHES, ComparisonError, compare_artifacts, load_artifact
from tools.benchmarks.run_tpch_matrix import ORDER, synchronized_evidence
from tools.benchmarks.tpch_memory import summarize, summarize_matrix
from tools.benchmarks.tpch_orders import main as orders_main
from tools.benchmarks.tpch_orders import summarize_orders

Object = dict[str, object]


def object_value(value: object) -> Object:
    assert isinstance(value, dict)
    return value


def nested(data: Object, path: str) -> Object:
    current = data
    for part in path.split("."):
        current = object_value(current[part])
    return current


def replace(data: Object, path: str, value: object) -> None:
    parent, _, key = path.rpartition(".")
    (nested(data, parent) if parent else data)[key] = value


def evidence() -> Object:
    profile: Object = dict.fromkeys(COUNTERS, 0)
    profile.update(
        outputRows=1,
        outputBatches=1,
        hostPeakWorkingSetBytes=8192,
        peakMemoryBytes=1024,
        elapsedMilliseconds=30.0,
        cpuMilliseconds=25.0,
        hostPeakWorkingSetScope="process_lifetime",
        parquetRowGroupsRead=2,
        parquetColumnChunksRead=8,
    )
    timing: Object = {
        "setup_seconds": [0.1, 0.2, 0.3],
        "cold_seconds": [2.0, 4.0, 6.0],
        "warm_seconds": [1.0, 2.0, 3.0],
        "cold_median_seconds": 4.0,
        "warm_median_seconds": 2.0,
    }
    engine = dict(timing, profile=profile)
    duckdb = dict(
        timing,
        profile={
            "system": {"peak_buffer_memory": 2048, "peak_temp_dir_size": 0},
            "query": {"total_time": 0.1, "cpu_time": 0.05},
        },
    )
    data: Object = {
        "workload": "tpch-derived-parquet-v1",
        "verified": True,
        "host": {"node": "runner", "architecture": "x86_64", "platform": "Linux"},
        "repark_dotnet": {
            "package": "0.29.0",
            "native_identity": {
                "engineVersion": "0.29.0",
                "framework": ".NET 11.0.0",
                "runtimeVersion": "11.0.0",
                "runtimeBuild": "runtime-build",
                "architecture": "X64",
                "protocol": 3,
                "capabilities": ["worker"],
            },
        },
        "generator": {
            "duckdb": "2.0.0",
            "extension_package": "2.0.0",
            "extension_sha256": "a" * 64,
            "seed": "deterministic",
            "threads": 1,
            "row_group_size": 32768,
            "compression": "snappy",
        },
        "scale_factor": 0.1,
        "runs": 3,
        "execution_parallelism": 4,
        "parquet_parallelism": 2,
        "duckdb_threads": 1,
        "duckdb_memory_limit": "512MB",
        "join_strategy": "auto",
        "repark_dotnet_limits": {
            "spill_enabled": False,
            "max_memory_bytes": 65536,
            "max_state_rows": 100,
            "max_spill_bytes": 32768,
        },
        "generation_seconds": 1.0,
        "inputs": {"t": {"rows": 10, "row_groups": 1, "bytes": 200, "sha256": "b" * 64}},
        "queries": {
            "1": {
                "canonical_sql": "canonical",
                "reference_sql": "reference",
                "repark_dotnet_sql": "engine",
                "tables": ["t"],
                "verified": True,
                "columns": ["n", "amount", "day", "missing"],
                "rows": [[1, {"decimal": "2.5"}, {"date": "2026-01-02"}, None]],
                "repark_dotnet": engine,
                "duckdb": duckdb,
            }
        },
    }
    data.update(dict.fromkeys(SWITCHES, False))
    return data


def output_schema_fields() -> list[Object]:
    return [
        {"name": "n", "type": {"name": "int32"}, "nullable": False},
        {"name": "amount", "type": {"name": "decimal128", "precision": 20, "scale": 2}, "nullable": True},
        {"name": "day", "type": {"name": "date32"}, "nullable": False},
        {"name": "missing", "type": {"name": "null"}, "nullable": True},
    ]


def schema_evidence() -> Object:
    report = evidence()
    nested(report, "queries.1.repark_dotnet")["output_schema"] = output_schema_fields()
    return report


def scaled(data: Object, factor: float) -> Object:
    result = copy.deepcopy(data)
    timing = nested(result, "queries.1.repark_dotnet")
    for phase in ("cold", "warm"):
        samples = [value * factor for value in [1.0, 2.0, 3.0]]
        if phase == "cold":
            samples = [value * 2 for value in samples]
        timing[f"{phase}_seconds"] = samples
        timing[f"{phase}_median_seconds"] = median(samples)
    return result


def test_input_buffer_requires_an_explicit_control_difference() -> None:
    original = evidence()
    assert compare_artifacts(original, {**original, "buffer_parquet_input": False})["passed"]
    buffered = {**original, "buffer_parquet_input": True}
    with pytest.raises(ComparisonError, match="buffer_parquet_input"):
        compare_artifacts(original, buffered)
    assert compare_artifacts(original, buffered, allow_controls=["buffer_parquet_input"])["passed"]
    with pytest.raises(ComparisonError, match="buffer_parquet_input"):
        compare_artifacts(original, {**original, "buffer_parquet_input": 1}, allow_controls=["buffer_parquet_input"])


def test_matching_evidence_reports_medians_ratios_counts_and_scoped_resources() -> None:
    baseline = evidence()
    candidate = scaled(baseline, 0.5)
    report = compare_artifacts(baseline, candidate)
    assert report["comparable"] is True and report["passed"] is True
    query = nested(report, "queries.1")
    assert query["rows"] == 1 and len(str(query["output_sha256"])) == 64
    engine = nested(query, "engines.repark_dotnet")
    assert engine["cold_ratio"] == engine["warm_ratio"] == engine["session_action_ratio"] == 0.5
    assert nested(engine, "baseline")["session_action_seconds"] == [3.0, 6.0, 9.0]
    assert nested(engine, "baseline")["cold_samples"] == 3
    assert nested(engine, "candidate")["warm_median_seconds"] == 1.0
    assert nested(engine, "candidate.profile_resources")["peak_memory_bytes"] == 1024
    assert "provenance" in str(report["evidence"])


def test_structural_output_schema_is_compared_and_reported_without_changing_value_identity() -> None:
    baseline = schema_evidence()
    result = compare_artifacts(baseline, scaled(baseline, 0.5))
    assert nested(result, "queries.1")["output_schema"] == output_schema_fields()
    assert nested(result, "queries.1")["output_schema_verified"] is True
    legacy = compare_artifacts(evidence(), evidence())
    assert "output_schema" not in nested(legacy, "queries.1")
    assert nested(legacy, "queries.1")["output_schema_verified"] is False
    assert nested(result, "queries.1")["output_sha256"] == nested(legacy, "queries.1")["output_sha256"]


@pytest.mark.parametrize("legacy_baseline", [False, True])
def test_output_schema_evidence_must_be_present_on_both_sides(legacy_baseline: bool) -> None:
    baseline, candidate = (evidence(), schema_evidence()) if legacy_baseline else (schema_evidence(), evidence())
    side = "baseline" if legacy_baseline else "candidate"
    with pytest.raises(ComparisonError, match=f"output_schema evidence is missing from {side}"):
        compare_artifacts(baseline, candidate, allow_version_change=True, allow_controls=["runs"])


@pytest.mark.parametrize(
    "index,key,value",
    [
        (0, "type", {"name": "int64"}),
        (0, "type", {"name": "uint32"}),
        (0, "nullable", True),
        (1, "type", {"name": "decimal128", "precision": 21, "scale": 2}),
        (1, "type", {"name": "decimal128", "precision": 20, "scale": 3}),
        (1, "type", {"name": "decimal256", "precision": 20, "scale": 2}),
        (2, "type", {"name": "date64"}),
    ],
)
def test_identical_values_cannot_hide_output_schema_drift(index: int, key: str, value: object) -> None:
    candidate = schema_evidence()
    fields = output_schema_fields()
    fields[index][key] = value
    nested(candidate, "queries.1.repark_dotnet")["output_schema"] = fields
    with pytest.raises(ComparisonError, match="RePark .NET output_schema differs"):
        compare_artifacts(schema_evidence(), candidate)


@pytest.mark.parametrize("bad", [None, {}, "int32", [], [None]])
def test_output_schema_must_be_an_ordered_array_of_fields(bad: object) -> None:
    report = schema_evidence()
    nested(report, "queries.1.repark_dotnet")["output_schema"] = bad
    with pytest.raises(ComparisonError, match="output_schema"):
        compare_artifacts(report, report)


@pytest.mark.parametrize(
    "field",
    [
        {},
        {"name": "n", "type": {"name": "int32"}},
        {"name": "", "type": {"name": "int32"}, "nullable": False},
        {"name": 1, "type": {"name": "int32"}, "nullable": False},
        {"name": "n", "type": {"name": "int32"}, "nullable": 0},
        {"name": "n", "type": "int32", "nullable": False},
        {"name": "n", "type": {}, "nullable": False},
        {"name": "n", "type": {"name": "int128"}, "nullable": False},
        {"name": "n", "type": {"name": "null"}, "nullable": False},
        {"name": "n", "type": {"name": "int32", "bit_width": 32}, "nullable": False},
        {"name": "n", "type": {"name": "int32"}, "nullable": False, "metadata": {}},
    ],
)
def test_malformed_output_schema_fields_are_rejected(field: object) -> None:
    report = schema_evidence()
    nested(report, "queries.1.repark_dotnet")["output_schema"] = [field, *output_schema_fields()[1:]]
    with pytest.raises(ComparisonError, match="output_schema"):
        compare_artifacts(report, report)


@pytest.mark.parametrize(
    "arrow",
    [
        {"name": "decimal128", "precision": 20},
        {"name": "decimal128", "precision": 0, "scale": 2},
        {"name": "decimal128", "precision": 39, "scale": 2},
        {"name": "decimal128", "precision": True, "scale": 2},
        {"name": "decimal128", "precision": 20.0, "scale": 2},
        {"name": "decimal128", "precision": 20, "scale": True},
        {"name": "decimal128", "precision": 20, "scale": 2.0},
        {"name": "decimal128", "precision": 20, "scale": 2**31},
        {"name": "decimal128", "precision": 20, "scale": -(2**31) - 1},
        {"name": "decimal128", "precision": 20, "scale": 2, "metadata": {}},
    ],
)
def test_malformed_decimal_output_schema_is_rejected(arrow: object) -> None:
    report = schema_evidence()
    fields = output_schema_fields()
    fields[1]["type"] = arrow
    nested(report, "queries.1.repark_dotnet")["output_schema"] = fields
    with pytest.raises(ComparisonError, match="output_schema"):
        compare_artifacts(report, report)


@pytest.mark.parametrize("fault", ["order", "name", "missing", "extra"])
def test_output_schema_field_names_and_order_must_match_result_columns(fault: str) -> None:
    report = schema_evidence()
    fields = output_schema_fields()
    if fault == "order":
        fields[0], fields[1] = fields[1], fields[0]
    elif fault == "name":
        fields[0]["name"] = "renamed"
    elif fault == "missing":
        fields.pop()
    else:
        fields.append({"name": "extra", "type": {"name": "int32"}, "nullable": True})
    nested(report, "queries.1.repark_dotnet")["output_schema"] = fields
    with pytest.raises(ComparisonError, match="output_schema.*field names or order"):
        compare_artifacts(report, report)


def test_empty_results_still_require_matching_output_schema() -> None:
    baseline = schema_evidence()
    replace(baseline, "queries.1.rows", [])
    nested(baseline, "queries.1.repark_dotnet.profile").update(outputRows=0, outputBatches=0)
    assert compare_artifacts(baseline, baseline)["comparable"]
    candidate = copy.deepcopy(baseline)
    fields = output_schema_fields()
    fields[0]["type"] = {"name": "int64"}
    nested(candidate, "queries.1.repark_dotnet")["output_schema"] = fields
    with pytest.raises(ComparisonError, match="output_schema differs"):
        compare_artifacts(baseline, candidate)


def test_session_totals_group_each_cold_action_with_its_own_warm_block() -> None:
    baseline = evidence()
    baseline["warm_repeats"] = 2
    for engine in ("repark_dotnet", "duckdb"):
        nested(baseline, f"queries.1.{engine}").update(
            setup_seconds=[100.0, 200.0, 300.0],
            cold_seconds=[10.0, 1.0, 7.0],
            cold_median_seconds=7.0,
            warm_seconds=[1.0, 1.0, 2.0, 3.0, 4.0, 20.0],
            warm_median_seconds=2.5,
        )
    candidate = copy.deepcopy(baseline)
    nested(candidate, "queries.1.repark_dotnet")["warm_seconds"] = [1.0, 2.0, 4.0, 20.0, 1.0, 3.0]
    report = compare_artifacts(baseline, candidate, max_regression_percent=0)
    assert report["passed"] is True
    native = nested(report, "queries.1.engines.repark_dotnet")
    assert native["warm_ratio"] == 1.0
    assert nested(native, "baseline")["session_action_seconds"] == [12.0, 6.0, 31.0]
    assert nested(native, "candidate")["session_action_seconds"] == [13.0, 25.0, 11.0]
    assert nested(native, "candidate")["session_action_median_seconds"] == 13.0
    assert native["session_action_ratio"] == pytest.approx(13 / 12)
    assert nested(report, "queries.1.engines.duckdb")["session_action_ratio"] == 1.0


def test_session_total_rejects_nonfinite_sum_of_valid_samples() -> None:
    report = evidence()
    nested(report, "queries.1.repark_dotnet").update(
        cold_seconds=[1e308] * 3, warm_seconds=[1e308] * 3, cold_median_seconds=1e308, warm_median_seconds=1e308
    )
    with pytest.raises(ComparisonError, match="session_action_seconds"):
        compare_artifacts(report, report)


def test_version_and_execution_control_changes_require_explicit_allowances() -> None:
    baseline, candidate = evidence(), evidence()
    replace(candidate, "repark_dotnet.package", "0.34.0")
    replace(candidate, "repark_dotnet.native_identity.engineVersion", "0.34.0")
    replace(candidate, "no_parallel_join_probe", True)
    with pytest.raises(ComparisonError, match="mismatch"):
        compare_artifacts(baseline, candidate)
    with pytest.raises(ComparisonError, match="mismatch"):
        compare_artifacts(baseline, candidate, allow_version_change=True)
    result = compare_artifacts(
        baseline, candidate, allow_version_change=True, allow_controls=["no_parallel_join_probe"]
    )
    assert set(object_value(result["differences"])) == {
        "repark_dotnet.package",
        "repark_dotnet.native_identity.engineVersion",
        "no_parallel_join_probe",
    }
    with pytest.raises(ComparisonError, match="Unknown allowed controls"):
        compare_artifacts(baseline, candidate, allow_controls=["inputs"])


def test_added_worker_capability_is_explicit_and_auditable() -> None:
    baseline, candidate = evidence(), evidence()
    path = "repark_dotnet.native_identity.capabilities"
    replace(candidate, path, ["streamingStateStep", "worker"])
    with pytest.raises(ComparisonError, match="capabilities"):
        compare_artifacts(baseline, candidate, allow_version_change=True)
    result = compare_artifacts(baseline, candidate, expect_added_capability="streamingStateStep")
    assert result["passed"] and result["expect_added_capability"] == "streamingStateStep"
    assert nested(result, "differences")[path] == {
        "baseline": ["worker"],
        "candidate": ["streamingStateStep", "worker"],
    }
    replace(candidate, "repark_dotnet.native_identity.protocol", 4)
    with pytest.raises(ComparisonError, match="protocol"):
        compare_artifacts(baseline, candidate, expect_added_capability="streamingStateStep")


@pytest.mark.parametrize(
    "capabilities",
    [
        ["read", "worker"],
        ["read", "other", "worker"],
        ["read", "new", "other", "worker"],
        ["new", "worker"],
        ["worker", "new", "read"],
        ["read", "new", "worker", "new"],
    ],
)
def test_added_capability_rejects_missing_unexpected_removed_reordered_or_duplicate_entries(
    capabilities: list[str],
) -> None:
    baseline, candidate = evidence(), evidence()
    path = "repark_dotnet.native_identity.capabilities"
    replace(baseline, path, ["read", "worker"])
    replace(candidate, path, capabilities)
    with pytest.raises(ComparisonError, match="capabilit"):
        compare_artifacts(baseline, candidate, expect_added_capability="new")


def test_different_sample_counts_are_explicit_and_still_validate_every_raw_sample() -> None:
    baseline, candidate = evidence(), evidence()
    candidate["runs"] = 2
    for engine in ("repark_dotnet", "duckdb"):
        timing = nested(candidate, f"queries.1.{engine}")
        timing.update(
            setup_seconds=[0.1, 0.2],
            cold_seconds=[2.0, 4.0],
            warm_seconds=[1.0, 3.0],
            cold_median_seconds=3.0,
            warm_median_seconds=2.0,
        )
    with pytest.raises(ComparisonError, match="runs"):
        compare_artifacts(baseline, candidate)
    result = compare_artifacts(baseline, candidate, allow_controls=["runs"])
    assert nested(result, "queries.1.engines.repark_dotnet.candidate")["warm_samples"] == 2
    assert nested(result, "queries.1.engines.repark_dotnet")["session_action_ratio"] == pytest.approx(5 / 6)


@pytest.mark.parametrize(
    "path,value",
    [
        ("scale_factor", 0.01),
        ("host.node", "other-runner"),
        ("generator.threads", 2),
        ("inputs.t.sha256", "c" * 64),
        ("queries.1.repark_dotnet_sql", "rewritten"),
        ("queries.1.reference_sql", "changed-reference"),
        ("repark_dotnet.native_identity.runtimeVersion", "12.0.0"),
    ],
)
def test_workload_input_host_runtime_and_sql_mismatches_fail(path: str, value: object) -> None:
    baseline, candidate = evidence(), evidence()
    replace(candidate, path, value)
    with pytest.raises(ComparisonError, match="mismatch|differs"):
        compare_artifacts(baseline, candidate, allow_version_change=True)


@pytest.mark.parametrize(
    "rows",
    [
        [[True, {"decimal": "2.5"}, {"date": "2026-01-02"}, None]],
        [[1, {"decimal": "2.6"}, {"date": "2026-01-02"}, None]],
        [[1, {"decimal": "2.5"}, {"date": "2026-01-03"}, None]],
    ],
)
def test_typed_ordered_output_identity_is_not_python_loose_equality(rows: object) -> None:
    baseline, candidate = evidence(), evidence()
    replace(candidate, "queries.1.rows", rows)
    with pytest.raises(ComparisonError, match="output identity"):
        compare_artifacts(baseline, candidate)


@pytest.mark.parametrize(
    "path,value",
    [
        ("verified", False),
        ("queries.1.verified", False),
        ("queries.1.error", {}),
        ("queries.1.repark_dotnet.warm_seconds", [0.0, 1.0, 2.0]),
        ("queries.1.repark_dotnet.cold_seconds", [-1.0, 2.0, 3.0]),
        ("queries.1.duckdb.setup_seconds", [True, 1.0, 2.0]),
        ("queries.1.repark_dotnet.warm_seconds", [1.0]),
        ("queries.1.repark_dotnet.warm_median_seconds", 99.0),
        ("queries.1.repark_dotnet.profile.currentMemoryBytes", 1),
        ("queries.1.repark_dotnet.profile.currentSpillBytes", 1),
        ("queries.1.repark_dotnet.profile.peakMemoryBytes", 1000000),
        ("queries.1.repark_dotnet.profile.outputRows", 2),
        ("queries.1.repark_dotnet.profile.outputBatches", 0),
        ("queries.1.repark_dotnet.profile.spillBytesWritten", 10),
        ("queries.1.repark_dotnet.profile.peakSpillBytes", 1),
        ("queries.1.repark_dotnet.profile.peakMemoryBytes", True),
        ("queries.1.rows", [[1]]),
        ("queries.1.rows", [[1.0, None, None, None]]),
        ("queries.1.rows", [[1, {"decimal": "NaN"}, None, None]]),
        ("queries.1.rows", [[1, None, {"date": "2026-02-30"}, None]]),
        ("queries.1.rows", [[1, {"unknown": "value"}, None, None]]),
        ("queries.1.tables", ["missing"]),
        ("inputs.t.sha256", "not-a-digest"),
    ],
)
def test_inconsistent_or_incomplete_evidence_is_rejected(path: str, value: object) -> None:
    baseline, candidate = evidence(), evidence()
    replace(candidate, path, value)
    with pytest.raises(ComparisonError):
        compare_artifacts(baseline, candidate)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_values_are_rejected_even_outside_timing_arrays(value: float) -> None:
    data = evidence()
    data["generation_seconds"] = value
    with pytest.raises(ComparisonError, match="nonfinite"):
        compare_artifacts(data, data)


@pytest.mark.parametrize(
    "engine,counter",
    [
        ("repark_dotnet", "peakMemoryBytes"),
        ("repark_dotnet", "currentSpillBytes"),
        ("repark_dotnet", "spillRuns"),
        ("duckdb", "system"),
    ],
)
def test_required_counters_are_not_silently_defaulted_to_zero(engine: str, counter: str) -> None:
    data = evidence()
    del nested(data, f"queries.1.{engine}.profile")[counter]
    with pytest.raises(ComparisonError):
        compare_artifacts(data, data)


def test_spill_counters_must_be_consistent_and_within_the_requested_quota() -> None:
    data = evidence()
    replace(data, "repark_dotnet_limits.spill_enabled", True)
    profile = nested(data, "queries.1.repark_dotnet.profile")
    profile.update(peakSpillBytes=100, spillBytesWritten=200, spillRuns=2)
    result = compare_artifacts(data, data)
    assert nested(result, "queries.1.engines.repark_dotnet.baseline.profile_resources")["peak_spill_bytes"] == 100
    profile["peakSpillBytes"] = 40000
    with pytest.raises(ComparisonError, match="peak spill"):
        compare_artifacts(data, data)


def test_query_selection_and_execution_order_must_match() -> None:
    baseline = evidence()
    query = nested(baseline, "queries.1")
    nested(baseline, "queries")["2"] = copy.deepcopy(query)
    candidate = copy.deepcopy(baseline)
    candidate["queries"] = {"2": copy.deepcopy(query), "1": copy.deepcopy(query)}
    with pytest.raises(ComparisonError, match="execution order"):
        compare_artifacts(baseline, candidate)


def test_optional_regression_gate_uses_repark_dotnet_warm_medians_and_an_inclusive_boundary() -> None:
    baseline = evidence()
    assert compare_artifacts(baseline, scaled(baseline, 1.1), max_regression_percent=10)["passed"] is True
    report = compare_artifacts(baseline, scaled(baseline, 1.2), max_regression_percent=10)
    assert report["passed"] is False and report["regressions"] == ["1"]
    assert compare_artifacts(baseline, scaled(baseline, 1.2))["passed"] is True
    for value in (-1.0, float("nan"), float("inf")):
        with pytest.raises(ComparisonError):
            compare_artifacts(baseline, baseline, max_regression_percent=value)


@pytest.mark.parametrize("text", ['{"verified":true,"verified":false}', '{"x":NaN}', '{"x":1e999}', "{"])
def test_json_loader_rejects_duplicate_keys_nonfinite_values_and_invalid_json(tmp_path: Path, text: str) -> None:
    path = tmp_path / "invalid.json"
    path.write_text(text)
    with pytest.raises(ComparisonError):
        load_artifact(path)


def test_cli_is_stdlib_only_and_emits_json_for_success_regression_and_invalid_inputs(tmp_path: Path) -> None:
    script = Path(__file__).resolve().parents[2] / "tools/benchmarks/compare_tpch.py"
    baseline = tmp_path / "baseline.json"
    candidate = tmp_path / "candidate.json"
    output = tmp_path / "comparison.json"
    baseline.write_text(json.dumps(evidence()))
    candidate.write_text(json.dumps(scaled(evidence(), 1.2)))
    command = [sys.executable, "-I", str(script), str(baseline), str(candidate), "--output", str(output)]
    success = subprocess.run(command, capture_output=True, text=True, check=False)
    assert success.returncode == 0 and json.loads(success.stdout)["comparable"] is True
    assert json.loads(output.read_text()) == json.loads(success.stdout)
    regression = subprocess.run(
        [*command, "--max-regression-percent", "10"], capture_output=True, text=True, check=False
    )
    assert regression.returncode == 1 and json.loads(regression.stdout)["regressions"] == ["1"]
    original = baseline.read_bytes()
    alias = tmp_path / "alias.json"
    alias.hardlink_to(baseline)
    for target in (baseline, alias):
        rejected = subprocess.run([*command[:-1], str(target)], capture_output=True, text=True, check=False)
        assert rejected.returncode == 2 and json.loads(rejected.stdout)["comparable"] is False
        assert baseline.read_bytes() == original
    candidate.write_text("{}")
    invalid = subprocess.run(command, capture_output=True, text=True, check=False)
    assert invalid.returncode == 2 and json.loads(invalid.stdout)["comparable"] is False
    assert json.loads(output.read_text()) == json.loads(invalid.stdout)


def phase_evidence(repeats: int, *, schema: bool = False) -> Object:
    report = evidence()
    report["phase_timings"] = True
    phases: dict[str, list[float]] = {
        "cold_first_pull": [1.0, 1.5, 2.0],
        "cold_arrow": [1.75, 3.75, 5.75],
        "cold_python": [0.25] * 3,
        "warm_first_pull": [0.5, 1.0, 1.5],
        "warm_arrow": [0.75, 1.75, 2.75],
        "warm_python": [0.25] * 3,
        "worker_first_parse": [0.10, 0.11, 0.12],
        "worker_repeat_parse": [0.01, 0.02, 0.03],
    }
    if schema:
        report["schema_timings"] = True
        phases["cold_schema"] = [0.0, 1.5, 0.75]
        phases["warm_schema"] = [0.5, 0.1, 1.0]
    report["warm_repeats"] = repeats
    for engine in ("repark_dotnet", "duckdb"):
        nested(report, f"queries.1.{engine}")["warm_seconds"] = [1.0, 2.0, 3.0] * repeats
    for name, values in phases.items():
        if name.startswith("warm_"):
            values *= repeats
    nested(report, "queries.1.repark_dotnet")["phase_seconds"] = phases
    return report


@pytest.mark.parametrize("repeats", [1, 3])
def test_phase_timings_bind_first_pull_conversion_and_variance_to_every_sample(repeats: int) -> None:
    report = phase_evidence(repeats)
    summary = nested(compare_artifacts(report, report), "queries.1.engines.repark_dotnet.candidate")
    assert summary["warm_variance_seconds_squared"] == pytest.approx(2 / 3)
    assert nested(summary, "phase_median_seconds")["worker_first_parse"] == 0.11
    with pytest.raises(ComparisonError, match="mismatch"):
        compare_artifacts(evidence(), report)
    for name, bad in (
        ("warm_arrow", [1.0, 1.75, 2.75]),
        ("warm_first_pull", [0.8, 1.0, 1.5]),
        ("cold_python", [-0.25, 0.25, 0.25]),
        ("worker_first_parse", [0.1, 0.2]),
    ):
        broken = copy.deepcopy(report)
        nested(broken, "queries.1.repark_dotnet.phase_seconds")[name] = bad
        with pytest.raises(ComparisonError, match="phase"):
            compare_artifacts(report, broken)


@pytest.mark.parametrize("repeats", [1, 3])
def test_schema_elapsed_times_are_paired_before_pooling(repeats: int) -> None:
    report = phase_evidence(repeats, schema=True)
    comparison = compare_artifacts(report, report)
    medians = nested(comparison, "queries.1.engines.repark_dotnet.candidate.phase_median_seconds")
    # The median of the differences is not the difference of the medians.
    assert medians["cold_schema"] == 0.75
    assert medians["cold_schema_to_first_pull"] == 1.0
    assert medians["warm_schema_to_first_pull"] == 0.5
    with pytest.raises(ComparisonError, match="mismatch"):
        compare_artifacts(phase_evidence(repeats), report)


@pytest.mark.parametrize(
    ("samples", "error"),
    [
        ([0.1], "unexpected phase sample count"),
        ([-1, 0, 0], "nonnegative"),
        ([0, 1.51, 0], "inconsistent cold phase"),
        ([True, 0, 0], "expected a finite number"),
        ([0, 0, float("inf")], "nonfinite number"),
    ],
)
def test_schema_must_arrive_by_the_first_pull_for_each_action(samples: object, error: str) -> None:
    report = phase_evidence(1, schema=True)
    replace(report, "queries.1.repark_dotnet.phase_seconds.cold_schema", samples)
    with pytest.raises(ComparisonError, match=error):
        compare_artifacts(report, report)


@pytest.mark.parametrize("fault", ["missing", "undeclared", "derived", "truncated"])
def test_schema_timings_require_both_raw_series_and_no_derived_samples(fault: str) -> None:
    report = phase_evidence(3, schema=True)
    phases = nested(report, "queries.1.repark_dotnet.phase_seconds")
    if fault == "missing":
        del phases["warm_schema"]
    elif fault == "undeclared":
        del report["schema_timings"]
    elif fault == "derived":
        phases["cold_schema_to_first_pull"] = [0.0] * 3
    else:
        phases["warm_schema"] = [0.0] * 3
    with pytest.raises(ComparisonError, match="phase"):
        compare_artifacts(report, report)


@pytest.mark.parametrize("control", [True, "true", 1, None])
def test_schema_timings_require_phase_measurement(control: object) -> None:
    report = dict(evidence(), schema_timings=control)
    with pytest.raises(ComparisonError, match="schema_timings"):
        compare_artifacts(report, report)


@pytest.mark.parametrize(
    "name", ["DOTNET_TieredCompilation", "DOTNET_TieredPGO", "COMPlus_TieredCompilation", "COMPlus_TieredPGO"]
)
def test_tiering_distinguishes_unknown_unset_and_explicit_overrides(name: str) -> None:
    legacy = evidence()
    unset = dict(legacy, dotnet_tiering={})
    off = dict(legacy, dotnet_tiering={name: "0"})
    on = dict(legacy, dotnet_tiering={name: "1"})
    for baseline, candidate in [(legacy, unset), (unset, off), (off, on)]:
        with pytest.raises(ComparisonError, match="dotnet_tiering"):
            compare_artifacts(baseline, candidate)
        result = compare_artifacts(baseline, candidate, allow_controls=["dotnet_tiering"])
        assert nested(result, "differences.dotnet_tiering") == {
            "baseline": baseline.get("dotnet_tiering"),
            "candidate": candidate["dotnet_tiering"],
        }
    assert compare_artifacts(off, off)["comparable"]


@pytest.mark.parametrize(
    "bad", [None, [], {"DOTNET_TieredPGO": 0}, {"DOTNET_TieredCompilation": "false"}, {"PATH": "1"}]
)
def test_tiering_rejects_unrecognized_settings_even_when_allowed(bad: object) -> None:
    with pytest.raises(ComparisonError, match="dotnet_tiering"):
        compare_artifacts(evidence(), dict(evidence(), dotnet_tiering=bad), allow_controls=["dotnet_tiering"])


def test_batch_size_comparison_requires_an_explicit_control() -> None:
    original = evidence()
    assert compare_artifacts(original, dict(original, batch_size=8192))["comparable"]
    large = dict(original, batch_size=32768)
    with pytest.raises(ComparisonError, match="batch_size"):
        compare_artifacts(original, large)
    assert compare_artifacts(original, large, allow_controls=["batch_size"])["comparable"]


@pytest.mark.parametrize("bad", [True, None, 0, -1, 2**31, 8192.0, "8192"])
def test_invalid_batch_size_is_rejected_even_when_allowed(bad: object) -> None:
    with pytest.raises(ComparisonError, match="batch_size"):
        compare_artifacts(evidence(), dict(evidence(), batch_size=bad), allow_controls=["batch_size"])


def test_repeated_warm_actions_validate_session_counts_for_both_engines() -> None:
    original = evidence()
    assert compare_artifacts(original, dict(original, warm_repeats=1))["comparable"]
    report = evidence()
    report["warm_repeats"] = 2
    for engine in ("repark_dotnet", "duckdb"):
        nested(report, f"queries.1.{engine}")["warm_seconds"] = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
    with pytest.raises(ComparisonError, match="warm_repeats"):
        compare_artifacts(original, report)
    combined = compare_artifacts(original, report, allow_controls=["warm_repeats"])
    for engine in ("repark_dotnet", "duckdb"):
        summary = nested(combined, f"queries.1.engines.{engine}.candidate")
        assert summary["warm_samples"] == 6 and summary["cold_samples"] == 3
        assert nested(combined, f"queries.1.engines.{engine}")["session_action_ratio"] is None
        broken = copy.deepcopy(report)
        nested(broken, f"queries.1.{engine}")["warm_seconds"] = [1.0, 2.0, 3.0]
        with pytest.raises(ComparisonError, match="expected 6"):
            compare_artifacts(report, broken)


@pytest.mark.parametrize("bad", [0, -1, True, 1.0, "1", None])
def test_invalid_warm_repeat_count_is_rejected(bad: object) -> None:
    with pytest.raises(ComparisonError, match="warm_repeats"):
        compare_artifacts(evidence(), dict(evidence(), warm_repeats=bad))


def test_profile_repetitions_are_separate_from_timing_and_check_every_execution() -> None:
    single = evidence()
    assert compare_artifacts(single, dict(single, profile_repeats=1))["comparable"]
    repeated = copy.deepcopy(single)
    repeated["profile_repeats"] = 2
    native = nested(repeated, "queries.1.repark_dotnet")
    extra = copy.deepcopy(object_value(native["profile"]))
    extra["workerJit"] = {"compiledMethods": 0, "compiledILBytes": 0, "compilationMilliseconds": 0}
    native["additional_profiles"] = [extra]
    assert compare_artifacts(repeated, repeated)["passed"]
    with pytest.raises(ComparisonError, match="mismatch"):
        compare_artifacts(single, repeated)
    with pytest.raises(ComparisonError, match="profile executions"):
        compare_artifacts(repeated, dict(repeated, profile_repeats=3))
    with pytest.raises(ComparisonError, match="profile_repeats"):
        compare_artifacts(repeated, dict(repeated, profile_repeats=129))
    for key in ("currentMemoryBytes", "currentSpillBytes", "outputRows"):
        damaged = copy.deepcopy(repeated)
        nested(damaged, "queries.1.repark_dotnet")["additional_profiles"] = [dict(extra, **{key: 2})]
        with pytest.raises(ComparisonError, match="additional_profiles"):
            compare_artifacts(repeated, damaged)
    for field in ("compiledMethods", "compiledILBytes", "compilationMilliseconds"):
        original = object_value(extra["workerJit"])
        extra["workerJit"] = dict(original, **{field: -1})
        with pytest.raises(ComparisonError, match="workerJit"):
            compare_artifacts(repeated, repeated)
        extra["workerJit"] = original


def worker_gc() -> Object:
    return {
        "allocatedBytes": 1 << 40,
        "gen0Collections": 3,
        "gen1Collections": 2,
        "gen2Collections": 0,
        "pauseMilliseconds": 0.25,
        "largeObjectHeapChangeBytes": -8192,
    }


def test_optional_worker_counters_survive_comparison_with_legacy_artifacts() -> None:
    legacy = evidence()
    current = evidence()
    profile = nested(current, "queries.1.repark_dotnet.profile")
    profile["workerGc"] = worker_gc()
    profile["workerJit"] = {"compiledMethods": 7, "compiledILBytes": 423, "compilationMilliseconds": 0.125}
    for first, second, modern, older in (
        (legacy, current, "candidate", "baseline"),
        (current, legacy, "baseline", "candidate"),
    ):
        result = compare_artifacts(first, second)
        assert result["passed"]
        engine = nested(result, "queries.1.engines.repark_dotnet")
        resources = nested(engine, f"{modern}.profile_resources")
        assert resources["worker_gc"] == {
            "allocated_bytes": 1 << 40,
            "gen0_collections": 3,
            "gen1_collections": 2,
            "gen2_collections": 0,
            "pause_milliseconds": 0.25,
            "large_object_heap_change_bytes": -8192,
        }
        assert resources["worker_jit"] == {
            "compiled_methods": 7,
            "compiled_il_bytes": 423,
            "compilation_milliseconds": 0.125,
        }
        assert resources["cpu_milliseconds"] == 25 and resources["elapsed_milliseconds"] == 30
        old = nested(engine, f"{older}.profile_resources")
        assert "worker_gc" not in old and "worker_jit" not in old
        assert "additional_profile_resources" not in nested(engine, modern)


def test_repeated_worker_diagnostics_preserve_order_and_unknown_heap_changes() -> None:
    report = evidence()
    report["profile_repeats"] = 3
    native = nested(report, "queries.1.repark_dotnet")
    profile = object_value(native["profile"])
    first = worker_gc()
    del first["largeObjectHeapChangeBytes"]
    second = dict(worker_gc(), allocatedBytes=0, largeObjectHeapChangeBytes=None)
    native["additional_profiles"] = [dict(profile, workerGc=first), dict(profile, workerGc=second)]
    summary = nested(compare_artifacts(report, report), "queries.1.engines.repark_dotnet.candidate")
    assert "worker_gc" not in object_value(summary["profile_resources"])
    extra = summary["additional_profile_resources"]
    assert isinstance(extra, list) and len(extra) == 2
    counters = [nested(object_value(entry), "worker_gc") for entry in extra]
    assert [gc["allocated_bytes"] for gc in counters] == [1 << 40, 0]
    assert all(gc["large_object_heap_change_bytes"] is None for gc in counters)
    assert summary["warm_samples"] == 3 and summary["cold_samples"] == 3


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("allocatedBytes", True),
        ("allocatedBytes", -1),
        ("allocatedBytes", 1 << 63),
        ("gen0Collections", -1),
        ("gen1Collections", 1 << 31),
        ("gen2Collections", 0.5),
        ("pauseMilliseconds", -0.01),
        ("pauseMilliseconds", False),
        ("largeObjectHeapChangeBytes", "0"),
        ("largeObjectHeapChangeBytes", -(1 << 63) - 1),
    ],
)
def test_reject_malformed_worker_gc_on_every_profile(field: str, value: object) -> None:
    report = evidence()
    native = nested(report, "queries.1.repark_dotnet")
    profile = object_value(native["profile"])
    damaged = dict(profile, workerGc=dict(worker_gc(), **{field: value}))
    native["profile"] = damaged
    with pytest.raises(ComparisonError, match=f"profile.workerGc.{field}"):
        compare_artifacts(report, report)
    native["profile"] = profile
    native["additional_profiles"] = [damaged]
    report["profile_repeats"] = 2
    with pytest.raises(ComparisonError, match=rf"additional_profiles\[0\].workerGc.{field}"):
        compare_artifacts(report, report)


@pytest.mark.parametrize("invalid", [None, [], {}, {"allocatedBytes": 1}])
def test_reject_missing_worker_gc_counters(invalid: object) -> None:
    broken = evidence()
    nested(broken, "queries.1.repark_dotnet.profile")["workerGc"] = invalid
    with pytest.raises(ComparisonError, match="workerGc"):
        compare_artifacts(evidence(), broken)


def memory_evidence(group: int = 50, shift: int = 0) -> Object:
    data = evidence()
    windows: list[Object] = [
        {
            "name": name,
            "start_utc_ns": (start + shift) * 1_000_000_000,
            "end_utc_ns": (end + shift) * 1_000_000_000,
            "driver_peak_bytes": peak,
        }
        for name, start, end, peak in [
            ("generation", 1, 2, 900),
            ("1.duckdb", 2, 3, 900),
            ("1.repark_dotnet", 4, 6, 940),
        ]
    ]
    data["memory_phases"] = {"process_group": group, "windows": windows}
    return data


def synchronized_artifact(shift_ns: int = 0, generation_shift: int = 0) -> Object:
    data = memory_evidence(shift=generation_shift)
    native = nested(data, "queries.1.repark_dotnet")
    native["output_schema"] = output_schema_fields()
    native["remaining_spill_files"] = 0
    names = [f"session{run}.{phase}" for run in range(3) for phase in ("cold", "warm1")] + ["profile0"]
    native["synchronized_actions"] = [
        {
            "name": name,
            "start_utc_ns": (generation_shift + 4) * 1_000_000_000 + shift_ns + index * 200_000_000,
            "end_utc_ns": (generation_shift + 4) * 1_000_000_000 + shift_ns + index * 200_000_000 + 100_000_000,
        }
        for index, name in enumerate(names)
    ]
    return data


@pytest.mark.parametrize(
    ("fault", "match"),
    [
        ("", ""),
        ("no_overlap", "did not overlap"),
        ("missing_action", "Incomplete synchronized"),
        ("spill_files", "spill cleanup"),
        ("missing_schema", "output_schema"),
        ("outside", "outside query window"),
        ("wrong_group", "different process groups"),
        ("state_leak", "resource leak"),
        ("typed_drift", "typed output identity"),
    ],
)
def test_synchronized_clients_require_actions_types_cleanup_and_actual_overlap(fault: str, match: str) -> None:
    first = synchronized_artifact()
    second = synchronized_artifact(110_000_000 if fault == "no_overlap" else 50_000_000)
    native = nested(second, "queries.1.repark_dotnet")
    actions = native["synchronized_actions"]
    assert isinstance(actions, list)
    if fault == "missing_action":
        actions.pop()
    elif fault == "spill_files":
        native["remaining_spill_files"] = 1
    elif fault == "missing_schema":
        native.pop("output_schema")
    elif fault == "outside":
        actions[-1]["end_utc_ns"] = 7_000_000_000
    elif fault == "wrong_group":
        nested(second, "memory_phases")["process_group"] = 51
    elif fault == "state_leak":
        nested(second, "queries.1.repark_dotnet.profile")["currentMemoryBytes"] = 1
    elif fault == "typed_drift":
        nested(second, "queries.1")["rows"] = [[2, {"decimal": "2.5"}, {"date": "2026-01-02"}, None]]
    if fault:
        with pytest.raises(ValueError, match=match):
            synchronized_evidence([first, second])
        return
    result = synchronized_evidence([first, second])
    assert result["process_group"] == 50
    windows = result["actions"]
    assert isinstance(windows, list)
    assert windows[0] == {"name": "1.session0.cold", "start_utc_ns": 4_050_000_000, "end_utc_ns": 4_100_000_000}


@pytest.mark.parametrize("buffered", [None, "a", "b"])
@pytest.mark.parametrize("added", [None, "streamingStateStep"])
def test_matrix_memory_uses_simultaneous_tree_samples_and_keeps_worker_peaks_separate(
    tmp_path: Path, buffered: str | None, added: str | None
) -> None:
    matrix = tmp_path / "matrix"
    matrix.mkdir()
    plan: Object = {"synchronize_clients": True, "order": ORDER, "placements": [[0], [1]]}
    if buffered:
        plan["buffer_parquet_input"] = buffered
    if added:
        plan["expect_added_capability"] = added
    (matrix / "plan.json").write_text(json.dumps(plan))
    samples: list[tuple[float, int]] = [(0, 0)]
    for index, label in enumerate(ORDER):
        for client in range(2):
            artifact = synchronized_artifact(client * 50_000_000, index * 10)
            if added and label.startswith("b"):
                replace(artifact, "repark_dotnet.native_identity.capabilities", ["worker", added])
            if buffered:
                artifact["buffer_parquet_input"] = label[0] == buffered
            nested(artifact, "queries.1.repark_dotnet.profile")["hostPeakWorkingSetBytes"] = 8192 * (client + 1)
            (matrix / f"{label}-{client}.json").write_text(json.dumps(artifact))
        samples.extend([(index * 10 + 4.075, 1000 + index), (index * 10 + 6, 2000 + index)])

    def stamp(second: float) -> str:
        return datetime.fromtimestamp(second, timezone.utc).isoformat()

    resources = tmp_path / "resources.json"
    timeline = resources.with_suffix(".samples.jsonl")
    resources.write_text(
        json.dumps(
            {
                "timeline": timeline.name,
                "startedAt": stamp(0),
                "status": "passed",
                "childExitCode": 0,
                "childProcessGroup": 50,
                "sampleCount": len(samples),
                "peakSampledChildTreeRssBytes": 2003,
            }
        )
    )
    timeline.write_text("".join(json.dumps({"utc": stamp(t), "childTreeRssBytes": size}) + "\n" for t, size in samples))
    result = summarize_matrix(matrix, resources)
    assert result["sampled_tree_peak_bytes"] == 2003
    phases = nested(result, "phases")
    assert phases["a1.1.session0.cold"] == {"samples": 1, "sampled_tree_peak_bytes": 1000}
    assert phases["a1.1.session0.warm1"] == {
        "samples": 0,
        "sampled_tree_peak_bytes": None,
    }
    workers = nested(result, "worker_profiles.a1")
    for client_key, peak in [("0", 8192), ("1", 16384)]:
        profiles = object_value(workers[client_key])["1"]
        assert isinstance(profiles, list)
        assert object_value(profiles[0])["host_peak_working_set_bytes"] == peak
    # A mislabeled repeat must fail even if every client on that side agrees.
    if added:
        (matrix / "plan.json").write_text(json.dumps({**plan, "expect_added_capability": "other"}))
        with pytest.raises(ComparisonError, match="capability"):
            summarize_matrix(matrix, resources)
        (matrix / "plan.json").write_text(json.dumps(plan))
        # Candidate legs b1 and b2 must also match each other's capability list order.
        for client in range(2):
            b2 = json.loads((matrix / f"b2-{client}.json").read_text())
            replace(b2, "repark_dotnet.native_identity.capabilities", [added, "worker"])
            (matrix / f"b2-{client}.json").write_text(json.dumps(b2))
        with pytest.raises(ComparisonError, match="capabilities"):
            summarize_matrix(matrix, resources)
        for client in range(2):
            b2 = json.loads((matrix / f"b2-{client}.json").read_text())
            replace(b2, "repark_dotnet.native_identity.capabilities", ["worker", added])
            (matrix / f"b2-{client}.json").write_text(json.dumps(b2))
    plan["buffer_parquet_input"] = "a" if buffered != "a" else "b"
    (matrix / "plan.json").write_text(json.dumps(plan))
    with pytest.raises(ValueError, match="buffer_parquet_input"):
        summarize_matrix(matrix, resources)


def test_compare_memory_phases_requires_matching_instrumentation() -> None:
    first, second = memory_evidence(), memory_evidence(70, 8)
    windows = nested(second, "memory_phases")["windows"]
    assert isinstance(windows, list)
    windows[-1]["driver_peak_bytes"] = 2000
    assert compare_artifacts(first, second)["passed"]
    with pytest.raises(ComparisonError, match="mismatch"):
        compare_artifacts(first, evidence())


@pytest.mark.parametrize(
    ("field", "value"),
    [("start_utc_ns", 1), ("end_utc_ns", 4_000_000_000), ("driver_peak_bytes", 899), ("name", "2.repark_dotnet")],
)
def test_reject_inconsistent_memory_windows(field: str, value: object) -> None:
    data = memory_evidence()
    windows = nested(data, "memory_phases")["windows"]
    assert isinstance(windows, list)
    windows[-1][field] = value
    with pytest.raises(ComparisonError, match="memory_phases"):
        compare_artifacts(data, data)


@pytest.mark.parametrize(
    ("fault", "match"),
    [
        ("", ""),
        ("wrong_group", "process group"),
        ("failed", "successful"),
        ("missing", "sample count"),
        ("late", "starts after"),
        ("short", "ends before"),
        ("duplicate", "sample order"),
        ("peak", "peak disagrees"),
        ("bool", "childTreeRssBytes"),
        ("path", "name mismatch"),
        ("plain", "--memory-phases"),
    ],
)
def test_memory_phase_samples(tmp_path: Path, fault: str, match: str) -> None:
    benchmark = tmp_path / "tpch.json"
    benchmark.write_text(json.dumps(evidence() if fault == "plain" else memory_evidence()))
    resources = tmp_path / "guard.json"
    timeline = resources.with_suffix(".samples.jsonl")

    def stamp(second: int) -> str:
        return f"1970-01-01T00:00:0{second}+00:00"

    rows: list[Object] = [
        {"utc": stamp(second), "childTreeRssBytes": size}
        for second, size in [(0, 0), (1, 900), (3, 400), (4, 840), (5, 750), (6, 999)]
    ]
    summary: Object = {
        "timeline": "../elsewhere" if fault == "path" else timeline.name,
        "startedAt": stamp(0),
        "status": "failed" if fault == "failed" else "passed",
        "childExitCode": 0,
        "childProcessGroup": 99 if fault == "wrong_group" else 50,
        "sampleCount": len(rows),
        "peakSampledChildTreeRssBytes": 900 if fault == "peak" else 999,
    }
    if fault == "late":
        rows = rows[2:]
    elif fault == "short":
        rows.pop()
    elif fault == "duplicate":
        rows[2]["utc"] = rows[1]["utc"]
    elif fault == "missing":
        rows.pop(1)
    elif fault == "bool":
        rows[3]["childTreeRssBytes"] = True
    resources.write_text(json.dumps(summary))
    timeline.write_text("".join(json.dumps(row) + "\n" for row in rows))
    if fault:
        with pytest.raises(ValueError, match=match):
            summarize(benchmark, resources)
        return
    result = summarize(benchmark, resources)
    assert result["samples"] == 6 and result["sampled_tree_peak_bytes"] == 999
    assert result["max_sample_gap_ns"] == 2_000_000_000
    assert result["outside"] == {"samples": 3, "sampled_tree_peak_bytes": 999}
    phases = nested(result, "phases")
    assert object_value(phases["generation"])["sampled_tree_peak_bytes"] == 900
    assert object_value(phases["1.duckdb"])["sampled_tree_peak_bytes"] is None
    assert phases["1.repark_dotnet"] == {
        "samples": 2,
        "sampled_tree_peak_bytes": 840,
        "driver_peak_to_date_bytes": 940,
        "profile_worker_peak_bytes": 8192,
    }


def ordered_reports(tmp_path: Path, name: str, shift: int, factors: list[float]) -> list[Path]:
    paths = []
    for index, factor in enumerate(factors):
        data = scaled(memory_evidence(100 + index, shift + 10 * index), factor)
        path = tmp_path / f"{name}-{index}.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        paths.append(path)
    return paths


def test_orders_pool_raw_actions_and_preserve_direction_in_each_pair(tmp_path: Path) -> None:
    abba = ordered_reports(tmp_path, "ab", 60, [1, 2, 1, 4])
    baab = ordered_reports(tmp_path, "ba", 120, [2, 1, 4, 1])
    pre = ordered_reports(tmp_path, "before", 0, [1] * 4)
    post = ordered_reports(tmp_path, "after", 180, [1] * 4)
    result = summarize_orders(abba, baab, control_abba=pre, control_baab=post)
    assert result["execution_order"] == ["control_ABBA", "ABBA", "BAAB", "control_BAAB"]
    for order in ("ABBA", "BAAB"):
        native = nested(result, f"groups.{order}.1.engines.repark_dotnet")
        warm = nested(native, "warm")
        assert warm["samples_per_side"] == 6
        assert warm["baseline_seconds"] == 3.5
        assert warm["candidate_seconds"] == 2.5
        assert warm["delta_seconds"] == -1
        assert warm["ratio"] == pytest.approx(2.5 / 3.5)
        assert warm["pair_ratios"] == [2, 0.25]
        assert nested(native, "session_actions")["baseline_seconds"] == 10.5
        assert nested(native, "cold")["candidate_seconds"] == 5
        assert nested(result, f"groups.control_{order}.1.engines.repark_dotnet.warm")["pair_ratios"] == [1, 1]
        assert nested(result, f"groups.{order}.1.engines.duckdb.warm")["ratio"] == 1


@pytest.mark.parametrize("fault", ["duplicate", "swapped", "overlap", "interleaved", "missing", "unpaired", "count"])
def test_orders_reject_incomplete_or_ambiguous_sequences(tmp_path: Path, fault: str) -> None:
    abba = ordered_reports(tmp_path, "ab", 0, [1] * 4)
    baab = ordered_reports(tmp_path, "ba", 60, [1] * 4)
    if fault == "duplicate":
        abba[1] = abba[0]
    elif fault == "swapped":
        baab.reverse()
    elif fault == "overlap":
        baab = ordered_reports(tmp_path, "ba", 34, [1] * 4)
    elif fault == "interleaved":
        abba[-1], baab[0] = baab[0], abba[-1]
    elif fault == "missing":
        baab[1].write_text(json.dumps(evidence()))
    elif fault == "count":
        abba.pop()
    with pytest.raises(ComparisonError):
        summarize_orders(abba, baab, control_abba=abba if fault == "unpaired" else None)


@pytest.mark.parametrize("path", ["queries.1.repark_dotnet_sql", "inputs.t.sha256", "host.node", "queries.1.rows"])
def test_orders_reject_workload_drift_even_in_the_last_control(tmp_path: Path, path: str) -> None:
    abba = ordered_reports(tmp_path, "ab", 0, [1] * 4)
    baab = ordered_reports(tmp_path, "ba", 60, [1] * 4)
    pre = ordered_reports(tmp_path, "pre", 120, [1] * 4)
    post = ordered_reports(tmp_path, "post", 180, [1] * 4)
    data = object_value(load_artifact(post[-1]))
    if path.endswith(".rows"):
        replace(data, path, [["1", {"decimal": "2.5"}, {"date": "2026-01-02"}, None]])
    else:
        replace(data, path, "c" * 64)
    post[-1].write_text(json.dumps(data))
    with pytest.raises(ComparisonError, match="mismatch|metadata differs|typed output identity differs"):
        summarize_orders(abba, baab, control_abba=pre, control_baab=post)


def test_order_cli_suppresses_ratios_on_invalid_artifacts(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    abba = ordered_reports(tmp_path, "ab", 0, [1] * 4)
    baab = ordered_reports(tmp_path, "ba", 100, [1] * 4)
    args = ["--abba", *map(str, abba), "--baab", *map(str, baab)]
    assert orders_main(args) == 0
    assert set(json.loads(capsys.readouterr().out)["groups"]) == {"ABBA", "BAAB"}
    baab[0].write_text('{"bad": 0, "bad": 1}')
    assert orders_main(args) == 2
    output = capsys.readouterr()
    assert not output.out and "Duplicate JSON key" in json.loads(output.err)["error"]


def test_arrow_pool_change_requires_explicit_verified_controls() -> None:
    original = evidence()
    baseline, candidate = evidence(), evidence()
    for report, backend in ((baseline, "mimalloc"), (candidate, "system")):
        report["arrow_pool"] = backend
        nested(report, "queries.1.repark_dotnet")["observed_arrow_pools"] = [backend] * 3
    with pytest.raises(ComparisonError, match="arrow_pool"):
        compare_artifacts(baseline, candidate)
    assert compare_artifacts(baseline, candidate, allow_controls=["arrow_pool"])["passed"]
    with pytest.raises(ComparisonError, match="arrow_pool"):
        compare_artifacts(original, candidate, allow_controls=["arrow_pool"])
    for invalid in (None, ["system"], ["system", "mimalloc", "system"], ["system"] * 4):
        nested(candidate, "queries.1.repark_dotnet")["observed_arrow_pools"] = invalid
        with pytest.raises(ComparisonError, match="observed_arrow_pools"):
            compare_artifacts(baseline, candidate, allow_controls=["arrow_pool"])
    candidate.pop("arrow_pool")
    nested(candidate, "queries.1.repark_dotnet")["observed_arrow_pools"] = ["system"] * 3
    with pytest.raises(ComparisonError, match="observed_arrow_pools"):
        compare_artifacts(original, candidate)
