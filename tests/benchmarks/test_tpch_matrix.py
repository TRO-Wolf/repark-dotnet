"""Verify experiment controls independently of timing on a shared machine."""

from __future__ import annotations

import pytest

from tools.benchmarks.run_tpch_matrix import MODES, Interval, check_plan, overlap


def test_client_placement_and_active_load() -> None:
    cpus = [6, 3, 5, 1]
    assert MODES["serial"].placements(cpus) == [[6]]
    assert MODES["bounded"].placements(cpus) == [[6]]
    assert MODES["spill"].placements(cpus) == [[6]]
    assert MODES["parallel-spill"].placements(cpus) == [cpus]
    assert MODES["parallel"].placements(cpus) == [cpus]
    assert MODES["concurrent"].placements(cpus) == [[6], [3]]
    for invalid in ([6, 6], [6], []):
        with pytest.raises(ValueError, match="distinct CPUs"):
            MODES["concurrent"].placements(invalid)
    assert overlap([Interval(0, 10), Interval(1, 4)]) == 3
    with pytest.raises(RuntimeError, match="overlap"):
        overlap([Interval(1, 4), Interval(4, 6)])


@pytest.mark.parametrize("name", list(MODES))
def test_load_must_match_the_requested_mode_even_if_all_clients_agree(name: str) -> None:
    mode = MODES[name]
    expected_threads = 4 if name in ("parallel", "parallel-spill") else 1
    bounded = name == "bounded"
    spill = name in ("spill", "parallel-spill", "bounded")
    arguments = mode.arguments()
    for flag in ("--execution-parallelism", "--parquet-parallelism", "--duckdb-threads"):
        assert int(arguments[arguments.index(flag) + 1]) == expected_threads
    assert ("--no-spill" in arguments) != spill
    assert ("--max-state-rows" in arguments) == bounded
    assert ("--max-memory-bytes" in arguments) == bounded
    limits = {
        "max_memory_bytes": (64 if bounded else 256) << 20,
        "max_state_rows": 32768 if bounded else 1_000_000,
        "max_spill_bytes": 1 << 30,
        "spill_enabled": spill,
    }
    report = {
        "queries": {str(i): {} for i in range(1, 23)},
        "runs": 3,
        "scale_factor": 0.1,
        "phase_timings": True,
        "execution_parallelism": expected_threads,
        "parquet_parallelism": expected_threads,
        "duckdb_threads": expected_threads,
        "qengine_limits": limits,
    }
    check_plan(report, mode, 3)
    check_plan({**report, "warm_repeats": 4}, mode, 3, 4)
    with pytest.raises(ValueError, match="warm_repeats"):
        check_plan(report, mode, 3, 4)
    with pytest.raises(ValueError, match="warm_repeats"):
        check_plan({**report, "warm_repeats": True}, mode, 3)
    for key, bad in (("runs", 2), ("phase_timings", False), ("execution_parallelism", 6), ("queries", {"1": {}})):
        with pytest.raises(ValueError):
            check_plan({**report, key: bad}, mode, 3)
    with pytest.raises(ValueError, match="qengine_limits"):
        check_plan({**report, "qengine_limits": {**limits, "spill_enabled": not spill}}, mode, 3)
    with pytest.raises(ValueError, match="qengine_limits"):
        check_plan({**report, "qengine_limits": {**limits, "max_state_rows": 1}}, mode, 3)
