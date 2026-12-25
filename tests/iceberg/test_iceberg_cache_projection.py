"""Focused correctness checks for the loopback projection/cache-pressure runner."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq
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


def _range_fixture() -> tuple[ModuleType, tuple[str, str], bytes]:
    module = _load_projection_module()
    seed, _, _ = module._build_fixture(31, 2)
    output = pa.BufferOutputStream()
    pq.write_table(seed, output)
    return (
        module._load_scale_module()._load_aws_loopback_module(),
        ("private-bucket", "private-key.parquet"),
        output.getvalue().to_pybytes(),
    )


def test_parquet_ranges_account_for_coalescing_duplicates_and_real_footer() -> None:
    module, location, blob = _range_fixture()
    objects = module._ParquetRangeObjects({location: blob})
    footer = len(blob) - 8 - int.from_bytes(blob[-8:-4], "little")
    assert objects.metadata[location]["regions"]["footer"] == (footer, len(blob))
    assert footer > 96
    reference = module._ParquetRangeTrace(objects)
    for interval in ((0, 4), (0, 4), (8, 20), (20, 32), (footer, len(blob))):
        reference.record(location, blob, interval, interval)
    trace = module._ParquetRangeTrace(objects)
    trace.record(location, blob, (0, 64), (0, 64))
    trace.record(location, blob, (32, 96), (32, 96))
    # The HTTP request can extend beyond EOF, but only actual response bytes count as served.
    trace.record(location, blob, (footer, len(blob) + 128), (footer, len(blob)))
    report = trace.summary(reference)
    assert report["reference_comparison_complete"]
    assert report["served_bytes"] == 128 + len(blob) - footer
    assert report["requested_bytes"] == report["served_bytes"] + 128
    assert report["served_unique_bytes"] == 96 + len(blob) - footer
    assert report["served_duplicate_bytes"] == 32
    assert report["overfetch_unique_bytes"] == 68
    obj = report["objects"][0]
    assert obj["served_intervals"] == [(0, 96), (footer, len(blob))]
    assert obj["reference_served_intervals"] == [(0, 4), (8, 32), (footer, len(blob))]
    assert obj["regions"]["payload"]["overfetch_unique_bytes"] == 68
    assert obj["regions"]["footer"]["overfetch_unique_bytes"] == 0
    classes = report["requests_by_reference_region"]
    assert classes["mixed"]["requests"] == 1
    assert classes["unmatched"]["requests"] == 1
    assert classes["footer"]["requests"] == 1
    assert sum(value["served_bytes"] for value in classes.values()) == report["served_bytes"]
    assert reference.summary(reference)["served_duplicate_bytes"] == 4
    assert all(secret not in json.dumps(report) for secret in location)


def test_parquet_ranges_classify_boundary_only_requests_by_reference_overlap() -> None:
    module, location, blob = _range_fixture()
    objects = module._ParquetRangeObjects({location: blob})
    footer = objects.metadata[location]["regions"]["footer"][0]
    reference = module._ParquetRangeTrace(objects)
    for interval in ((0, 4), (footer, len(blob))):
        reference.record(location, blob, interval, interval)
    trace = module._ParquetRangeTrace(objects)
    for interval in ((0, 64), (footer - 64, len(blob))):
        trace.record(location, blob, interval, interval)
    report = trace.summary(reference)
    classes = report["requests_by_reference_region"]
    assert classes["header"]["requests"] == classes["footer"]["requests"] == 1
    assert classes["header"]["overfetch_bytes"] == 60
    assert classes["footer"]["overfetch_bytes"] == 64
    assert report["objects"][0]["regions"]["payload"]["overfetch_unique_bytes"] == 124


def test_parquet_ranges_keep_distinct_objects_separate_and_allow_no_gets() -> None:
    module, location, blob = _range_fixture()
    second = (location[0], "another-private-key.parquet")
    objects = module._ParquetRangeObjects({location: blob, second: blob})
    reference = module._ParquetRangeTrace(objects)
    for key in (location, second):
        reference.record(key, blob, (0, 4), (0, 4))
    report = reference.summary(reference)
    assert report["served_unique_bytes"] == 8
    assert len(report["objects"]) == 2
    empty = module._ParquetRangeTrace(objects).summary(reference)
    assert empty["reference_comparison_complete"]
    assert empty["served_bytes"] == empty["served_unique_bytes"] == empty["served_duplicate_bytes"] == 0
    assert empty["requests_by_reference_region"]["header"]["requests"] == 0


def test_parquet_ranges_bound_capture_and_refuse_identity_or_invalid_comparisons() -> None:
    module, location, blob = _range_fixture()
    objects = module._ParquetRangeObjects({location: blob})
    reference = module._ParquetRangeTrace(objects)
    trace = module._ParquetRangeTrace(objects, max_requests=2)
    for _ in range(5):
        trace.record(location, blob, (0, 4), (0, 4))
    assert len(trace.requests) == 2
    assert trace.summary(reference)["dropped_requests"] == 3
    assert not trace.summary(reference)["reference_comparison_complete"]
    for name, key, data, requested, served in (
        ("changed_object_requests", location, blob[:4] + b"changed" + blob[11:], (0, 4), (0, 4)),
        ("unregistered_object_requests", ("other", "unknown.parquet"), blob, (0, 4), (0, 4)),
        ("invalid_interval_requests", location, blob, (0, 4), (0, 5)),
    ):
        rejected = module._ParquetRangeTrace(objects)
        rejected.record(key, data, requested, served)
        report = rejected.summary(reference)
        assert report[name] == 1
        assert not report["complete"]
        assert not report["reference_comparison_complete"]
        if name != "invalid_interval_requests":
            assert not report["reference_identity_matches"]
        assert report["requests_by_reference_region"] is None
        assert report["objects"][0]["regions"]["header"]["overfetch_unique_bytes"] is None
    relocated = module._ParquetRangeTrace(module._ParquetRangeObjects({("other", "same-bytes.parquet"): blob}))
    assert not reference.summary(relocated)["reference_identity_matches"]
    with pytest.raises(ValueError, match="1 to 16"):
        module._ParquetRangeObjects({(str(i), "x.parquet"): blob for i in range(17)})
    with pytest.raises(ValueError, match="footer length"):
        module._ParquetRangeObjects({location: blob[:-8] + len(blob).to_bytes(4, "little") + b"PAR1"})


@pytest.mark.parametrize("block_kib", [64, 512])
def test_projection_cache_matches_uncached_with_measured_traffic_under_pressure(block_kib: int) -> None:
    # Compare the explicit small layout with a configured size large enough
    # for automatic selection. Leave larger fixtures and timing to local runs.
    module = _load_projection_module()
    report = module.run_projection_cache_qualification(
        rows=8192,
        runs=1,
        payload_columns=4 if block_kib == 64 else 6,
        block_sizes=(block_kib << 10,),
        memory_bytes=(512 if block_kib == 64 else 1280) << 10,
        disk_bytes=1 << 20,
        trace_parquet_ranges=True,
    )
    assert report["status"] == "passed"
    assert report["dataset_exceeds_both_caches"]
    assert report["parquet_data_bytes"] >= 4 * (block_kib << 10)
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
            ranges = sample["parquet_ranges"]
            assert ranges["reference_comparison_complete"]
            assert ranges["served_bytes"] == transfer["parquet_payload_bytes"]
            assert ranges["captured_requests"] == transfer["parquet_get_requests"]
            assert sample["cache_occupancy"]["ramBytes"] <= report["memory_cache_bytes"]
            assert sample["cache_occupancy"]["diskBytes"] <= report["disk_cache_bytes"]
        if case["projection"] == "narrow":
            # A single configured 512 KiB miss would already exceed this
            # bound. This catches a lost link between the scan and stream.
            assert samples["cold_cache"]["traffic"]["parquet_payload_bytes"] < 512 << 10
            assert samples["ram_revisit"]["cache_counter_delta"]["ramHits"] > 0
            assert samples["disk_revisit_fresh"]["cache_counter_delta"]["diskHits"] > 0
            assert samples["ram_revisit"]["traffic"]["parquet_payload_bytes"] == 0
            assert samples["disk_revisit_fresh"]["traffic"]["parquet_payload_bytes"] == 0
        else:
            if block_kib == 512:
                # The wide read must retain large requests.
                assert (
                    samples["cold_cache"]["traffic"]["parquet_get_requests"] * (64 << 10) < report["parquet_data_bytes"]
                )
            assert samples["cold_cache"]["cache_counter_delta"]["evictions"] > 0
