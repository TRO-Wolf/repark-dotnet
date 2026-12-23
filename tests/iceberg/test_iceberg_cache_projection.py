"""Focused correctness checks for the loopback projection/cache-pressure runner."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pyarrow as pa
import pytest


def _load_projection_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_iceberg_cache_projection.py"
    spec = importlib.util.spec_from_file_location("qualify_iceberg_cache_projection_test", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_projection_fixture_is_deterministic_and_checks_nulls_types_and_values() -> None:
    module = _load_projection_module()
    seed, expected, fingerprint = module._build_fixture(31, 2)
    repeated, _, repeated_fingerprint = module._build_fixture(31, 2)
    assert seed.equals(repeated)
    assert fingerprint == repeated_fingerprint
    assert seed.column("metric").null_count == 2
    assert seed.column("payload_00").null_count == 2
    assert expected["id_sum"] == 465
    assert expected["payload_00_length"] == 29 * 128
    narrow_sql, narrow = module._projection("glue.projection.wide", "narrow", 2, expected)
    wide_sql, wide = module._projection("glue.projection.wide", "wide", 2, expected)
    assert "payload_00" not in narrow_sql
    assert "SUM(LENGTH(payload_00))" in wide_sql
    assert wide.num_columns == narrow.num_columns + 6
    reference = module._check_result(narrow, narrow, None)
    module._check_result(narrow, narrow, reference)
    changed = narrow.set_column(0, "n", pa.array([30], pa.int64()))
    with pytest.raises(AssertionError, match="fixture aggregates"):
        module._check_result(changed, narrow, reference)
    changed_type = narrow.set_column(0, "n", pa.array([31], pa.int32()))
    with pytest.raises(AssertionError, match="types differ"):
        module._check_result(changed_type, narrow, reference)
    non_nullable = pa.schema([field.with_nullable(False) for field in narrow.schema])
    changed_schema = pa.Table.from_pylist(narrow.to_pylist(), schema=non_nullable)
    with pytest.raises(AssertionError, match="uncached reference"):
        module._check_result(changed_schema, narrow, reference)


@pytest.mark.parametrize("block_sizes", [(32 << 10,), (32 << 20,), (64 << 10, 64 << 10), ()])
def test_projection_runner_rejects_invalid_blocks_before_starting_loopback(block_sizes: tuple[int, ...]) -> None:
    module = _load_projection_module()
    with pytest.raises(ValueError):
        module.run_projection_cache_qualification(block_sizes=block_sizes)


def test_projection_runner_rejects_blocks_that_cannot_be_admitted() -> None:
    module = _load_projection_module()
    with pytest.raises(ValueError, match="half-budget"):
        module.run_projection_cache_qualification(block_sizes=(2 << 20,), memory_bytes=4 << 20)


def test_projection_cache_matches_uncached_with_measured_traffic_under_pressure() -> None:
    # Keep the two-order, multi-block sweep in the opt-in study. One block
    # size exercises both a fitting projection and a thrashing full scan.
    module = _load_projection_module()
    report = module.run_projection_cache_qualification(
        rows=8192,
        runs=1,
        payload_columns=4,
        block_sizes=(64 << 10,),
        memory_bytes=512 << 10,
        disk_bytes=1 << 20,
    )
    assert report["status"] == "passed"
    assert report["dataset_exceeds_both_caches"]
    assert len(report["cases"]) == 2
    assert {case["projection"] for case in report["cases"]} == {"narrow", "wide"}
    for case in report["cases"]:
        round_ = case["rounds"][0]
        assert round_["order"] == ["uncached", "cached"]
        samples = round_["samples"]
        for action in ("uncached_fresh", "uncached_second", "cold_cache"):
            assert samples[action]["traffic"]["parquet_payload_bytes"] > 0
        for sample in samples.values():
            transfer = sample["traffic"]
            assert transfer["s3_object_payload_bytes"] >= transfer["parquet_payload_bytes"]
            assert transfer["s3_get_requests"] >= transfer["parquet_get_requests"]
            assert sample["cache_occupancy"]["ramBytes"] <= report["memory_cache_bytes"]
            assert sample["cache_occupancy"]["diskBytes"] <= report["disk_cache_bytes"]
        if case["projection"] == "narrow":
            assert samples["ram_revisit"]["cache_counter_delta"]["ramHits"] > 0
            assert samples["disk_revisit_fresh"]["cache_counter_delta"]["diskHits"] > 0
            assert samples["ram_revisit"]["traffic"]["parquet_payload_bytes"] == 0
            assert samples["disk_revisit_fresh"]["traffic"]["parquet_payload_bytes"] == 0
        else:
            assert samples["cold_cache"]["cache_counter_delta"]["evictions"] > 0
