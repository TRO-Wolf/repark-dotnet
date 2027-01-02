"""Verify experiment controls independently of timing on a shared machine."""

from __future__ import annotations

from pathlib import Path

import pytest

from tools.benchmarks.run_tpch_matrix import MODES, Interval, Mode, Workload, check_plan, overlap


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


@pytest.mark.parametrize("readers", [1, 4, 8])
def test_reader_sweep_keeps_execution_lanes_and_cpu_groups_fixed(readers: int) -> None:
    mode = Mode(threads=4, clients=2, readers=readers)
    assert mode.placements(list(range(8))) == [list(range(4)), list(range(4, 8))]
    arguments = mode.arguments()
    assert arguments[arguments.index("--parquet-parallelism") + 1] == str(readers)
    for flag in ("--execution-parallelism", "--duckdb-threads"):
        assert arguments[arguments.index(flag) + 1] == "4"


def test_single_thread_reference_keeps_four_lanes_and_independent_readers() -> None:
    mode = Mode(threads=4, clients=2, readers=3, duckdb_threads=1)
    assert mode.placements(list(range(8))) == [list(range(4)), list(range(4, 8))]
    arguments = mode.arguments()
    assert arguments[arguments.index("--duckdb-threads") + 1] == "1"
    assert arguments[arguments.index("--execution-parallelism") + 1] == "4"
    assert arguments[arguments.index("--parquet-parallelism") + 1] == "3"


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
        "repark_dotnet_limits": limits,
    }
    check_plan(report, mode, 3)
    reference = 1 if expected_threads == 4 else 2
    override = Mode(threads=mode.threads, clients=mode.clients, spill=mode.spill, duckdb_threads=reference)
    check_plan({**report, "duckdb_threads": reference}, override, 3)
    with pytest.raises(ValueError, match="duckdb_threads"):
        check_plan(report, override, 3)
    focused = Workload(1.0, (17, 9))
    subset = {**report, "scale_factor": 1.0, "queries": {"17": {}, "9": {}}}
    check_plan(subset, mode, 3, workload=focused)
    timed = Workload(1.0, (17, 9), schema_timings=True)
    assert timed.arguments() == [*focused.arguments(), "--schema-timings"]
    check_plan({**subset, "schema_timings": True}, mode, 3, workload=timed)
    with pytest.raises(ValueError, match="schema_timings"):
        check_plan(subset, mode, 3, workload=timed)
    with pytest.raises(ValueError, match="schema_timings"):
        check_plan({**subset, "schema_timings": True}, mode, 3, workload=focused)
    large = Workload(1.0, (17, 9), 32768)
    check_plan({**subset, "batch_size": 32768}, mode, 3, workload=large)
    with pytest.raises(ValueError, match="batch_size"):
        check_plan(subset, mode, 3, workload=large)
    with pytest.raises(ValueError, match="batch_size"):
        check_plan({**subset, "batch_size": 32768}, mode, 3, workload=focused)
    with pytest.raises(ValueError, match="scale_factor"):
        check_plan({**subset, "scale_factor": 0.1}, mode, 3, workload=focused)
    with pytest.raises(ValueError, match="queries"):
        check_plan({**subset, "queries": {"9": {}, "17": {}}}, mode, 3, workload=focused)
    check_plan({**report, "warm_repeats": 4}, mode, 3, 4)
    with pytest.raises(ValueError, match="warm_repeats"):
        check_plan(report, mode, 3, 4)
    with pytest.raises(ValueError, match="warm_repeats"):
        check_plan({**report, "warm_repeats": True}, mode, 3)
    for key, bad in (("runs", 2), ("phase_timings", False), ("execution_parallelism", 6), ("queries", {"1": {}})):
        with pytest.raises(ValueError):
            check_plan({**report, key: bad}, mode, 3)
    with pytest.raises(ValueError, match="repark_dotnet_limits"):
        check_plan({**report, "repark_dotnet_limits": {**limits, "spill_enabled": not spill}}, mode, 3)
    with pytest.raises(ValueError, match="repark_dotnet_limits"):
        check_plan({**report, "repark_dotnet_limits": {**limits, "max_state_rows": 1}}, mode, 3)


def test_query_selection_and_scale_reach_the_driver() -> None:
    assert Workload().arguments() == [
        "--scale-factor",
        "0.1",
        "--queries",
        ",".join(map(str, range(1, 23))),
        "--batch-size",
        "8192",
    ]
    assert Workload(0.25, (17, 9), 32768).arguments() == [
        "--scale-factor",
        "0.25",
        "--queries",
        "17,9",
        "--batch-size",
        "32768",
    ]
    for size in (True, 0, -1, 2**31):
        with pytest.raises(ValueError, match="batch-size"):
            Workload(batch_size=size)
    for scale in (True, float("nan"), 0.0, 0.0009, 1.1):
        with pytest.raises(ValueError, match="scale-factor"):
            Workload(scale)
    with pytest.raises(ValueError, match="schema-timings"):
        Workload(schema_timings=1)  # type: ignore[arg-type]
    for selection in ((), (9, 9), (17, 0), (23,)):
        with pytest.raises(ValueError, match="query numbers"):
            Workload(queries=selection)


def test_empty_expect_added_capability_fails_fast_and_checks_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tools.benchmarks.run_tpch_matrix import check_input_buffer, main

    with pytest.raises(ValueError, match="Invalid matrix leg label"):
        check_input_buffer({}, None, "")
    out_dir = tmp_path / "matrix-out"
    monkeypatch.setattr(
        "sys.argv",
        [
            "run_tpch_matrix",
            "--baseline",
            str(tmp_path / "a"),
            "--candidate",
            str(tmp_path / "b"),
            "--mode",
            "serial",
            "--cpus",
            "0",
            "--output-dir",
            str(out_dir),
            "--expect-added-capability",
            "",
        ],
    )
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    assert not out_dir.exists()
