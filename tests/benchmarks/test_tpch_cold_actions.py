from __future__ import annotations

import argparse
import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet._worker import WorkerSlot

from tools.benchmarks import tpch_cold_actions as cold


def stat(user: int = 5, system: int = 2, started: int = 100) -> str:
    fields = ["S", *(["0"] * 19)]
    for index, value in ((11, user), (12, system), (19, started)):
        fields[index] = str(value)
    return "123 (worker ) with spaces) " + " ".join(fields)


def status(voluntary: int = 3, involuntary: int = 2) -> str:
    return f"Name:\tworker\nvoluntary_ctxt_switches:\t{voluntary}\nnonvoluntary_ctxt_switches:\t{involuntary}\n"


def write_task(root: Path, tid: int, wait: int) -> None:
    task = root / "123/task" / str(tid)
    task.mkdir(parents=True)
    (task / "stat").write_text(stat(started=tid))
    (task / "schedstat").write_text(f"100 {wait} 2\n")
    (task / "status").write_text(status())


def test_residency_rechecks_identity_and_reports_bytes(tmp_path: Path) -> None:
    process = tmp_path / "123"
    process.mkdir()
    (process / "stat").write_text(stat())
    (process / "status").write_text(status() + "VmHWM:\t2048 kB\nVmRSS: 127 kB\n")
    counters = cold.counter_delta(cold.Snapshot(0, 1, None), cold.Snapshot(1, 2, 123, 100, 7), 100)
    sample = cold.worker_residency(counters, tmp_path)
    assert sample["read_end_ns"] >= sample["read_start_ns"]
    assert sample["resident_bytes"] == 127 * 1024
    assert sample["process_peak_resident_bytes"] == 2 << 20
    (process / "stat").write_text(stat(started=101))
    with pytest.raises(ValueError, match="identity changed"):
        cold.worker_residency(counters, tmp_path)


@pytest.mark.parametrize("extra", ["", "VmRSS: 99 kB", "VmRSS: -1 kB", "VmRSS: 1 B", "VmRSS: 2 kB\nVmRSS: 2 kB"])
def test_residency_rejects_missing_or_invalid_counters(tmp_path: Path, extra: str) -> None:
    process = tmp_path / "123"
    process.mkdir()
    (process / "stat").write_text(stat())
    (process / "status").write_text("VmHWM: 10 kB\n" + extra)
    with pytest.raises(ValueError, match="residency|VmRSS"):
        cold.worker_residency({"after": {"pid": 123, "process_start_ticks": 100}}, tmp_path)


def test_proc_cpu_uses_all_process_ticks_and_schedstats_require_enablement(tmp_path: Path) -> None:
    setting = tmp_path / "sys/kernel/sched_schedstats"
    setting.parent.mkdir(parents=True)
    setting.write_text("1\n")
    write_task(tmp_path, 123, 30)
    write_task(tmp_path, 124, 50)
    (tmp_path / "123/stat").write_text(stat())
    captured = cold.snapshot(123, tmp_path)
    assert captured.cpu_ticks == 7 and captured.start_ticks == 100
    assert captured.scheduler_threads is None
    assert "thread_scheduler" not in cold.counter_delta(cold.Snapshot(0, 1, None), captured, 100)
    assert captured.wait_available and captured.waits == {
        123: cold.ThreadWait(123, 30),
        124: cold.ThreadWait(124, 50),
    }
    setting.write_text("0\n")
    disabled = cold.snapshot(123, tmp_path)
    assert disabled.cpu_ticks == 7 and not disabled.wait_available and not disabled.waits
    assert "disabled" in disabled.errors[0]
    assert cold.counter_delta(cold.Snapshot(0, 1, None), disabled, 100)["runnable_wait_seconds_lower_bound"] is None


def test_proc_thread_disappearance_and_missing_scheduler_setting_are_explicit(tmp_path: Path) -> None:
    setting = tmp_path / "sys/kernel/sched_schedstats"
    setting.parent.mkdir(parents=True)
    setting.write_text("1\n")
    write_task(tmp_path, 123, 30)
    (tmp_path / "123/stat").write_text(stat())
    (tmp_path / "123/task/123/schedstat").unlink()
    captured = cold.snapshot(123, tmp_path)
    assert captured.wait_available and captured.unread_threads == 1 and not captured.waits
    assert cold.counter_delta(cold.Snapshot(0, 1, None), captured, 100)["runnable_wait_seconds_lower_bound"] is None
    setting.unlink()
    captured = cold.snapshot(123, tmp_path)
    assert not captured.wait_available and captured.errors


@pytest.mark.parametrize("setting", ["0\n", None])
def test_opt_in_context_switches_work_without_schedstats(tmp_path: Path, setting: str | None) -> None:
    if setting is not None:
        path = tmp_path / "sys/kernel/sched_schedstats"
        path.parent.mkdir(parents=True)
        path.write_text(setting)
    write_task(tmp_path, 123, 9_000_000)
    (tmp_path / "123/stat").write_text(stat())
    before = cold.snapshot(123, tmp_path, thread_scheduler=True)
    (tmp_path / "123/task/123/status").write_text(status(8, 9))
    (tmp_path / "123/task/123/stat").write_text(stat(user=11, system=3, started=123))
    after = cold.snapshot(123, tmp_path, thread_scheduler=True)
    delta = cold.counter_delta(before, after, 100)
    assert delta["runnable_wait_seconds_lower_bound"] is None
    scheduler = cast(dict[str, object], delta["thread_scheduler"])
    assert scheduler["voluntary_context_switches_lower_bound"] == 5
    assert scheduler["involuntary_context_switches_lower_bound"] == 7
    assert scheduler["context_switch_threads"] == scheduler["observed_threads"] == 1
    assert scheduler["cpu_threads"] == 1
    assert scheduler["observed_cpu_seconds"] == 0.07
    assert scheduler["cpu_resolution_seconds"] == 0.01
    assert scheduler["threads"] == [
        {
            "tid": 123,
            "cpu_seconds": 0.07,
            "thread_start_ticks": 123,
            "voluntary_context_switches": 5,
            "involuntary_context_switches": 7,
            "runnable_wait_seconds_lower_bound": None,
        }
    ]
    assert (
        scheduler["before"]
        == scheduler["after"]
        == {
            "listed_thread_count": 1,
            "unread_identity_thread_ids": [],
            "unread_context_switch_thread_ids": [],
        }
    )


def test_scheduler_coverage_discloses_unread_status_identity_and_directory(tmp_path: Path) -> None:
    write_task(tmp_path, 123, 30)
    write_task(tmp_path, 124, 50)
    (tmp_path / "123/stat").write_text(stat())
    (tmp_path / "123/task/123/status").unlink()
    (tmp_path / "123/task/124/stat").unlink()
    captured = cold.snapshot(123, tmp_path, thread_scheduler=True)
    fresh = cold.Snapshot(0, 1, None, scheduler_threads={})
    scheduler = cast(dict[str, object], cold.counter_delta(fresh, captured, 100)["thread_scheduler"])
    assert scheduler["voluntary_context_switches_lower_bound"] is None
    assert scheduler["involuntary_context_switches_lower_bound"] is None
    assert scheduler["context_switch_threads"] == 0
    assert scheduler["after"] == {
        "listed_thread_count": 2,
        "unread_identity_thread_ids": [124],
        "unread_context_switch_thread_ids": [123],
    }
    assert any("thread 123 status unavailable" in error for error in captured.errors)
    assert any("thread 124 stat unavailable" in error for error in captured.errors)
    (tmp_path / "123/task").rename(tmp_path / "123/hidden-task")
    missing = cold.snapshot(123, tmp_path, thread_scheduler=True)
    scheduler = cast(dict[str, object], cold.counter_delta(fresh, missing, 100)["thread_scheduler"])
    assert scheduler["observed_threads"] == 0
    assert cast(dict[str, object], scheduler["after"])["listed_thread_count"] is None
    assert scheduler["voluntary_context_switches_lower_bound"] is None


@pytest.mark.parametrize(
    "text", ["bad", status(-1), status().replace("3", "bad"), status() + "voluntary_ctxt_switches:\t4\n"]
)
def test_reject_missing_duplicate_malformed_or_negative_context_switches(text: str) -> None:
    with pytest.raises(ValueError):
        cold.status_switches(text)


def test_scheduler_deltas_exclude_new_exited_reused_threads_and_keep_fresh_lifetime_scope() -> None:
    before = cold.Snapshot(
        0,
        1,
        123,
        100,
        10,
        waits={1: cold.ThreadWait(10, 20)},
        wait_available=True,
        scheduler_threads={
            1: cold.ThreadSwitches(10, 5, 3),
            2: cold.ThreadSwitches(20, 100, 10),
            3: cold.ThreadSwitches(30, 4, 4),
        },
        scheduler_task_ids=[1, 2, 3],
    )
    after = cold.Snapshot(
        20,
        21,
        123,
        100,
        60,
        waits={1: cold.ThreadWait(10, 70), 3: cold.ThreadWait(99, 100), 4: cold.ThreadWait(40, 200)},
        wait_available=True,
        scheduler_threads={
            1: cold.ThreadSwitches(10, 7, 6),
            3: cold.ThreadSwitches(99, 100, 50),
            4: cold.ThreadSwitches(40, 8, 9),
            5: cold.ThreadSwitches(50),
        },
        scheduler_task_ids=[1, 3, 4, 5, 6],
    )
    scheduler = cast(dict[str, object], cold.counter_delta(before, after, 100)["thread_scheduler"])
    assert scheduler["voluntary_context_switches_lower_bound"] == 2
    assert scheduler["involuntary_context_switches_lower_bound"] == 3
    assert scheduler["unmatched_before_thread_ids"] == [2, 3]
    assert scheduler["unmatched_after_thread_ids"] == [3, 4, 5]
    assert scheduler["missing_after_thread_ids"] == [2]
    assert scheduler["reused_thread_ids"] == [3]
    assert scheduler["cpu_threads"] == 0
    assert scheduler["observed_cpu_seconds"] is None
    assert scheduler["threads"] == [
        {
            "tid": 1,
            "cpu_seconds": None,
            "thread_start_ticks": 10,
            "voluntary_context_switches": 2,
            "involuntary_context_switches": 3,
            "runnable_wait_seconds_lower_bound": 50 / 1e9,
        }
    ]
    fresh = cold.Snapshot(0, 1, None, scheduler_threads={})
    scheduler = cast(dict[str, object], cold.counter_delta(fresh, after, 100)["thread_scheduler"])
    assert scheduler["voluntary_context_switches_lower_bound"] == 115
    assert scheduler["involuntary_context_switches_lower_bound"] == 65
    assert scheduler["observed_threads"] == 4 and scheduler["context_switch_threads"] == 3
    assert scheduler["unmatched_after_thread_ids"] == []
    assert scheduler["missing_after_thread_ids"] is None


def test_thread_cpu_keeps_zero_and_excludes_missing_new_and_reused_identities() -> None:
    before = cold.Snapshot(
        0, 1, 123, 100, 10, scheduler_threads={1: cold.ThreadSwitches(10, cpu_ticks=3), 2: cold.ThreadSwitches(20)}
    )
    after = cold.Snapshot(
        2,
        3,
        123,
        100,
        20,
        scheduler_threads={
            1: cold.ThreadSwitches(10, cpu_ticks=3),
            2: cold.ThreadSwitches(20, cpu_ticks=2),
            3: cold.ThreadSwitches(30, cpu_ticks=4),
        },
    )
    scheduler = cold.scheduler_delta(before, after, 100, fresh=False)
    assert scheduler["cpu_threads"] == 1
    assert scheduler["observed_cpu_seconds"] == 0
    fresh = cold.scheduler_delta(cold.Snapshot(0, 1, None, scheduler_threads={}), after, 100, fresh=True)
    assert fresh["cpu_threads"] == 3
    assert fresh["observed_cpu_seconds"] == 0.09
    before.scheduler_threads = {1: cold.ThreadSwitches(11, cpu_ticks=4)}
    assert cold.scheduler_delta(before, after, 100, fresh=False)["observed_cpu_seconds"] is None
    before.scheduler_threads = {1: cold.ThreadSwitches(10, cpu_ticks=4)}
    with pytest.raises(ValueError, match="Thread CPU counter decreased"):
        cold.scheduler_delta(before, after, 100, fresh=False)


@pytest.mark.parametrize("count", [0, 4])
def test_observed_zero_context_switches_remains_zero_and_decreases_are_rejected(count: int) -> None:
    before = cold.Snapshot(0, 1, 123, 100, 10, scheduler_threads={1: cold.ThreadSwitches(10, count, 1)})
    after = cold.Snapshot(2, 3, 123, 100, 20, scheduler_threads={1: cold.ThreadSwitches(10, 0, 1)})
    if count:
        with pytest.raises(ValueError, match="context-switch counter decreased"):
            cold.counter_delta(before, after, 100)
    else:
        scheduler = cast(dict[str, object], cold.counter_delta(before, after, 100)["thread_scheduler"])
        assert scheduler["voluntary_context_switches_lower_bound"] == 0
        assert scheduler["involuntary_context_switches_lower_bound"] == 0


def birth_snapshots() -> tuple[cold.Snapshot, cold.Snapshot]:
    before = cold.Snapshot(
        0,
        1,
        123,
        10,
        20,
        scheduler_threads={},
        scheduler_task_ids=[],
        boot_start_ns=1_000_000_000,
        boot_end_ns=1_019_000_000,
    )
    after = cold.Snapshot(
        20,
        21,
        123,
        10,
        40,
        scheduler_threads={4: cold.ThreadSwitches(102, 8, 9, 3)},
        scheduler_task_ids=[4],
        boot_start_ns=1_109_000_000,
        boot_end_ns=1_120_000_000,
    )
    return before, after


def born_report(before: cold.Snapshot, after: cold.Snapshot, ticks: int = 100) -> dict[str, object]:
    scheduler = cast(dict[str, object], cold.counter_delta(before, after, ticks)["thread_scheduler"])
    return cast(dict[str, object], scheduler["born_during_interval"])


def test_birth_tick_bins_add_separate_lower_bounds_without_changing_strict_coverage() -> None:
    before, after = birth_snapshots()
    before.scheduler_threads = {
        1: cold.ThreadSwitches(10, 5, 3),
        2: cold.ThreadSwitches(20, 100, 10),
        3: cold.ThreadSwitches(30, 4, 4),
    }
    before.scheduler_task_ids = [1, 2, 3, 9]
    before.wait_available = after.wait_available = True
    before.waits = {1: cold.ThreadWait(10, 20)}
    after.scheduler_threads = {
        1: cold.ThreadSwitches(10, 7, 6),
        3: cold.ThreadSwitches(105, 100, 50, 100),  # Reused ID, even though its new birth is inside.
        4: cold.ThreadSwitches(102, 8, 9, 3),
        5: cold.ThreadSwitches(90, 100, 100, 100),  # Unobserved pre-existing thread.
        6: cold.ThreadSwitches(101, 100, 100, 100),  # Birth tick overlaps the lower fence.
        7: cold.ThreadSwitches(110, 100, 100, 100),  # Birth tick overlaps the upper fence.
        8: cold.ThreadSwitches(111, 100, 100, 100),  # Born during the after snapshot.
        9: cold.ThreadSwitches(103, 100, 100, 100),  # Previously listed, but identity was unreadable.
        10: cold.ThreadSwitches(109, 0, 0, 0),
        12: cold.ThreadSwitches(104, cpu_ticks=7),  # Status unavailable; CPU remains observed.
        13: cold.ThreadSwitches(105, 0, 0),  # CPU missing and wait belongs to another identity.
    }
    after.scheduler_task_ids = [1, 3, *range(4, 14)]  # Thread 11's identity is unreadable.
    after.waits = {
        1: cold.ThreadWait(10, 70),
        4: cold.ThreadWait(102, 20),
        10: cold.ThreadWait(109, 0),
        13: cold.ThreadWait(106, 100),
    }
    delta = cold.counter_delta(before, after, 100)
    scheduler = cast(dict[str, object], delta["thread_scheduler"])
    born = cast(dict[str, object], scheduler["born_during_interval"])
    assert delta["worker_cpu_seconds"] == 0.2
    assert delta["runnable_wait_seconds_lower_bound"] == 50 / 1e9
    assert scheduler["voluntary_context_switches_lower_bound"] == 2
    assert scheduler["involuntary_context_switches_lower_bound"] == 3
    assert scheduler["observed_threads"] == 1
    assert scheduler["unmatched_after_thread_ids"] == [3, *range(4, 11), 12, 13]
    assert scheduler["unmatched_before_thread_ids"] == [2, 3]
    assert scheduler["reused_thread_ids"] == [3]
    assert scheduler["missing_after_thread_ids"] == [2]
    assert cast(dict[str, object], scheduler["after"])["unread_identity_thread_ids"] == [11]
    assert born["available"] is True and born["unavailable_reasons"] == []
    assert born["before_boot_end_ns"] == before.boot_end_ns
    assert born["after_boot_start_ns"] == after.boot_start_ns
    assert born["lower_exclusive_start_tick"] == 101 and born["upper_exclusive_start_tick"] == 110
    assert born["observed_threads"] == 4 and born["context_switch_threads"] == 3
    assert born["voluntary_context_switches_lower_bound"] == 8
    assert born["involuntary_context_switches_lower_bound"] == 9
    assert born["cpu_threads"] == 3 and born["cpu_seconds_lower_bound"] == 0.1
    assert born["cpu_resolution_seconds"] == 0.01
    assert born["wait_accounting_available"] is True
    assert born["wait_threads"] == 2 and born["runnable_wait_seconds_lower_bound"] == 20 / 1e9
    assert born["excluded_thread_ids"] == {
        "seen_before": [3, 9],
        "preexisting": [5],
        "tick_ambiguous": [6, 7],
        "after_interval": [8],
        "unknown_boundaries": [],
    }
    rows = cast(list[dict[str, object]], born["threads"])
    assert [row["tid"] for row in rows] == [4, 10, 12, 13]
    assert rows[0] == {
        "tid": 4,
        "thread_start_ticks": 102,
        "voluntary_context_switches": 8,
        "involuntary_context_switches": 9,
        "cpu_seconds_lower_bound": 0.03,
        "runnable_wait_seconds_lower_bound": 20 / 1e9,
    }
    assert rows[1]["cpu_seconds_lower_bound"] == rows[1]["runnable_wait_seconds_lower_bound"] == 0
    assert rows[2]["voluntary_context_switches"] is rows[2]["runnable_wait_seconds_lower_bound"] is None
    assert rows[3]["cpu_seconds_lower_bound"] is rows[3]["runnable_wait_seconds_lower_bound"] is None


@pytest.mark.parametrize(
    ("side", "field", "value", "reason"),
    [
        ("before", "scheduler_task_ids", None, "missing_task_listing"),
        ("after", "scheduler_task_ids", None, "missing_task_listing"),
        ("before", "boot_end_ns", None, "missing_boot_clock_fence"),
        ("after", "boot_start_ns", None, "missing_boot_clock_fence"),
        ("before", "boot_end_ns", -1, "invalid_fence_order"),
        ("after", "boot_start_ns", 1_000_000_000, "invalid_fence_order"),
        ("before", "read_end_ns", 22, "invalid_fence_order"),
    ],
)
def test_birth_coverage_requires_known_ordered_fences_and_task_listings(
    side: str, field: str, value: object, reason: str
) -> None:
    before, after = birth_snapshots()
    setattr(before if side == "before" else after, field, value)
    born = born_report(before, after)
    assert born["available"] is False and reason in cast(list[str], born["unavailable_reasons"])
    assert born["observed_threads"] == born["cpu_threads"] == born["context_switch_threads"] == 0
    assert born["cpu_seconds_lower_bound"] is born["voluntary_context_switches_lower_bound"] is None
    assert cast(dict[str, list[int]], born["excluded_thread_ids"])["unknown_boundaries"] == [4]


def test_fresh_lifetimes_are_never_counted_again_as_born_threads() -> None:
    before, after = birth_snapshots()
    before.pid = None
    scheduler = cast(dict[str, object], cold.counter_delta(before, after, 100)["thread_scheduler"])
    assert scheduler["voluntary_context_switches_lower_bound"] == 8
    assert scheduler["unmatched_after_thread_ids"] == []
    born = cast(dict[str, object], scheduler["born_during_interval"])
    assert born["available"] is False and born["observed_threads"] == 0
    assert born["unavailable_reasons"] == ["fresh_process_already_uses_lifetime_baseline"]


@pytest.mark.parametrize("enabled_before,enabled_after", [(False, False), (True, False), (False, True), (True, True)])
def test_birth_waits_require_accounting_at_both_fences_and_observed_zero_stays_zero(
    enabled_before: bool, enabled_after: bool
) -> None:
    before, after = birth_snapshots()
    before.wait_available, after.wait_available = enabled_before, enabled_after
    after.waits = {4: cold.ThreadWait(102, 0)}
    born = born_report(before, after)
    available = enabled_before and enabled_after
    assert born["wait_accounting_available"] is available
    assert born["wait_threads"] == int(available)
    assert born["runnable_wait_seconds_lower_bound"] == (0 if available else None)
    assert born["cpu_seconds_lower_bound"] == 0.03


def test_no_proven_births_report_null_totals_and_integer_tick_conversion_handles_large_uptime() -> None:
    before, after = birth_snapshots()
    after.scheduler_threads = {}
    assert born_report(before, after)["cpu_seconds_lower_bound"] is None
    assert born_report(before, after)["runnable_wait_seconds_lower_bound"] is None
    base_ns = 10**20
    before.boot_end_ns, after.boot_start_ns = base_ns + 1, base_ns + 40_000_000
    tick = base_ns * 100 // 1_000_000_000
    after.scheduler_threads = {4: cold.ThreadSwitches(tick + 1, 0, 0, 0)}
    born = born_report(before, after)
    assert born["lower_exclusive_start_tick"] == tick
    assert born["observed_threads"] == born["cpu_threads"] == 1
    assert born["voluntary_context_switches_lower_bound"] == born["cpu_seconds_lower_bound"] == 0


@pytest.mark.parametrize("counter", ["voluntary", "involuntary", "cpu_ticks", "wait_ns"])
def test_birth_lifetime_counters_reject_negative_values(counter: str) -> None:
    before, after = birth_snapshots()
    before.wait_available = after.wait_available = True
    if counter == "wait_ns":
        after.waits = {4: cold.ThreadWait(102, -1)}
    else:
        after.scheduler_threads = {4: replace(cold.ThreadSwitches(102, 8, 9, 3), **{counter: -1})}
    with pytest.raises(ValueError, match="Negative thread"):
        born_report(before, after)


def test_boot_fences_and_thread_cpu_are_opt_in_and_default_mode_adds_no_clock_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_task(tmp_path, 123, 30)
    (tmp_path / "123/stat").write_text(stat())
    boot_calls: list[object] = []
    values = iter([1_000_000_001, 1_000_000_002])

    def boot(errors: list[str]) -> int:
        boot_calls.append(errors)
        return next(values)

    monkeypatch.setattr(cold, "boot_clock_ns", boot)
    default = cold.snapshot(123, tmp_path)
    assert not boot_calls and default.boot_start_ns is default.boot_end_ns is None
    assert "boot_start_ns" not in default.boundary()
    observed = cold.snapshot(123, tmp_path, thread_scheduler=True)
    assert len(boot_calls) == 2
    assert observed.boundary()["boot_start_ns"] == 1_000_000_001
    assert observed.boundary()["boot_end_ns"] == 1_000_000_002
    assert observed.scheduler_threads == {123: cold.ThreadSwitches(123, 3, 2, 7)}


def test_unreadable_boot_clock_preserves_strict_signals_and_discloses_unavailable_birth_coverage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_task(tmp_path, 123, 30)
    (tmp_path / "123/stat").write_text(stat())

    def missing_clock(clock: int) -> int:
        raise OSError("unavailable")

    monkeypatch.setattr(cold.time, "clock_gettime_ns", missing_clock)
    before = cold.snapshot(123, tmp_path, thread_scheduler=True)
    (tmp_path / "123/task/123/status").write_text(status(8, 9))
    (tmp_path / "123/task/123/stat").write_text(stat(user=11, system=3, started=123))
    after = cold.snapshot(123, tmp_path, thread_scheduler=True)
    assert before.boot_start_ns is before.boot_end_ns is None
    assert any("boot clock unavailable" in error for error in before.errors)
    scheduler = cast(dict[str, object], cold.counter_delta(before, after, 100)["thread_scheduler"])
    assert scheduler["voluntary_context_switches_lower_bound"] == 5
    assert scheduler["involuntary_context_switches_lower_bound"] == 7
    born = cast(dict[str, object], scheduler["born_during_interval"])
    assert born["available"] is False and born["unavailable_reasons"] == ["missing_boot_clock_fence"]


@pytest.mark.parametrize("failure", ["reuse", "exit", "malformed"])
def test_thread_identity_recheck_excludes_changed_or_unreadable_tasks(
    failure: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    setting = tmp_path / "sys/kernel/sched_schedstats"
    setting.parent.mkdir(parents=True)
    setting.write_text("1\n")
    write_task(tmp_path, 123, 30)
    (tmp_path / "123/stat").write_text(stat())
    task_stat = tmp_path / "123/task/123/stat"
    original = Path.read_text
    reads = 0

    def read(path: Path) -> str:
        nonlocal reads
        if path == task_stat:
            reads += 1
            if reads == 2:
                if failure == "exit":
                    raise FileNotFoundError("exited")
                return stat(started=124) if failure == "reuse" else "bad"
        return original(path)

    monkeypatch.setattr(Path, "read_text", read)
    monkeypatch.setattr(cold, "boot_clock_ns", lambda errors: 1_000_000_000)
    captured = cold.snapshot(123, tmp_path, thread_scheduler=True)
    assert reads == 2 and captured.scheduler_task_ids == [123]
    assert captured.scheduler_threads == {} and captured.waits == {}
    assert captured.wait_available and captured.unread_threads == 1
    assert any("identity recheck unavailable" in error for error in captured.errors)


@pytest.mark.parametrize("text", ["bad", stat(user=-1), stat(started=-1)])
def test_reject_malformed_or_negative_process_counters(text: str) -> None:
    with pytest.raises(ValueError):
        cold.stat_counters(text)


def test_action_cpu_is_process_wide_and_wait_excludes_new_exited_and_reused_threads() -> None:
    before = cold.Snapshot(
        0,
        1,
        123,
        start_ticks=100,
        cpu_ticks=10,
        waits={1: cold.ThreadWait(10, 20), 2: cold.ThreadWait(20, 30), 3: cold.ThreadWait(30, 40)},
        wait_available=True,
    )
    after = cold.Snapshot(
        20,
        21,
        123,
        start_ticks=100,
        cpu_ticks=60,
        waits={1: cold.ThreadWait(10, 70), 3: cold.ThreadWait(99, 100), 4: cold.ThreadWait(40, 200)},
        wait_available=True,
        unread_threads=1,
    )
    delta = cold.counter_delta(before, after, 100)
    assert delta["worker_cpu_seconds"] == 0.5
    assert delta["runnable_wait_seconds_lower_bound"] == 50 / 1e9
    assert delta["wait_threads"] == 1
    assert delta["unmatched_before_threads"] == delta["unmatched_after_threads"] == 2
    assert delta["unread_threads"] == 1
    assert delta["before"] == before.boundary() and delta["after"] == after.boundary()
    fresh = cold.counter_delta(cold.Snapshot(0, 1, None), after, 100)
    assert fresh["worker_cpu_seconds"] == 0.6
    assert fresh["runnable_wait_seconds_lower_bound"] == 370 / 1e9
    assert fresh["fresh_process_zero_baseline"] is True


@pytest.mark.parametrize("changed", [cold.Snapshot(0, 1, 124, 100, 20), cold.Snapshot(0, 1, 123, 101, 20)])
def test_reject_worker_replacement_including_reused_pid(changed: cold.Snapshot) -> None:
    with pytest.raises(ValueError, match="Worker changed"):
        cold.counter_delta(cold.Snapshot(0, 1, 123, 100, 10), changed, 100)


def test_prestart_is_parse_only_on_the_session_worker_and_has_a_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    slot = SimpleNamespace(_process=None)
    session = cast(Session, SimpleNamespace(_worker=slot))
    observations = iter([cold.Snapshot(0, 1, None), cold.Snapshot(5, 6, 123, 100, 20)])
    monkeypatch.setattr(cold, "snapshot", lambda pid, *, thread_scheduler: next(observations))

    def parse(request: dict[str, object], *, worker: WorkerSlot | None) -> str:
        assert worker is slot
        assert request["action"] == "parseSql" and request["sql"] == "SELECT id FROM probe"
        assert request["options"] == {"timeoutMilliseconds": 1250}
        assert "sources" not in request and "plan" not in request
        slot._process = SimpleNamespace(pid=123)
        return '{"op":"project"}'

    monkeypatch.setattr(cold, "text_result", parse)
    clocks = iter([2, 4])
    monkeypatch.setattr(cold, "perf_counter_ns", lambda: next(clocks))
    result = cold.parse_action(session, 1.25, 100)
    assert result["start_ns"] == 2 and result["end_ns"] == 4 and result["seconds"] == 2e-9


def test_totals_require_original_worker_and_complete_finite_counters(monkeypatch: pytest.MonkeyPatch) -> None:
    slot = SimpleNamespace(_process=SimpleNamespace(pid=123))
    session = cast(Session, SimpleNamespace(_worker=slot))
    jit: dict[str, object] = {"compiledMethods": 5, "compiledILBytes": 78, "compilationMilliseconds": 0.3}
    gc = dict(allocatedBytes=100, gen0Collections=1, gen1Collections=0, gen2Collections=0, pauseMilliseconds=0)
    report: dict[str, object] = {"workerPid": 123, "scope": "process_lifetime", "workerJit": jit, "workerGc": gc}

    def observe(request: dict[str, object], *, worker: WorkerSlot | None) -> str:
        assert worker is slot
        assert request["action"] == "workerRuntime" and request["version"] == 3
        assert request["options"] == {"timeoutMilliseconds": 1500}
        assert "plan" not in request and "sql" not in request
        return json.dumps(report)

    monkeypatch.setattr(cold, "text_result", observe)
    assert cold.runtime_totals(session, 123, 1.5) == report
    with pytest.raises(ValueError, match="original worker"):
        cold.runtime_totals(session, None, 1.5)
    report["workerPid"] = 456
    with pytest.raises(ValueError, match="original worker"):
        cold.runtime_totals(session, 123, 1.5)
    report["workerPid"] = 123
    for bad in (False, -1, None, float("nan"), float("inf")):
        jit["compilationMilliseconds"] = bad
        with pytest.raises(ValueError, match="compilationMilliseconds"):
            cold.runtime_totals(session, 123, 1.5)


def runtime_report(value: int = 1, pid: int = 123) -> cold.RuntimeTotals:
    return {
        "workerPid": pid,
        "scope": "process_lifetime",
        "workerJit": {
            "compiledMethods": value,
            "compiledILBytes": value * 10,
            "compilationMilliseconds": value * 0.25,
        },
        "workerGc": {
            "allocatedBytes": value * 100,
            "gen0Collections": value,
            "gen1Collections": value,
            "gen2Collections": value,
            "pauseMilliseconds": value * 0.5,
        },
    }


def runtime_capture(offset: int, value: int = 1, pid: int = 123, started: int = 100) -> cold.RuntimeObservation:
    return cold.RuntimeObservation(
        cold.Snapshot(offset, offset + 1, pid, started),
        offset + 2,
        offset + 3,
        cold.Snapshot(offset + 4, offset + 5, pid, started),
        runtime_report(value, pid),
    )


def test_runtime_observer_has_its_own_monotonic_and_process_identity_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = cast(Session, SimpleNamespace(_worker=SimpleNamespace(_process=SimpleNamespace(pid=123))))
    observations = iter([cold.Snapshot(1, 2, 123, 100), cold.Snapshot(5, 6, 123, 100)])
    events: list[str] = []

    def capture(pid: int | None) -> cold.Snapshot:
        assert pid == 123
        events.append("identity")
        return next(observations)

    def totals(current: Session, pid: int | None, timeout: float) -> cold.RuntimeTotals:
        assert current is session and pid == 123 and timeout == 1.5
        events.append("runtime")
        return runtime_report()

    monkeypatch.setattr(cold, "snapshot", capture)
    monkeypatch.setattr(cold, "runtime_totals", totals)
    clocks = iter([3, 4])
    monkeypatch.setattr(cold, "perf_counter_ns", lambda: next(clocks))
    observed = cold.runtime_observation(session, 123, 1.5)
    assert events == ["identity", "runtime", "identity"]
    assert observed.report() == {
        "start_ns": 3,
        "end_ns": 4,
        "seconds": 1e-9,
        "before": observed.before.boundary(),
        "after": observed.after.boundary(),
        "totals": runtime_report(),
    }


def test_runtime_delta_retains_cumulative_readings_and_reports_all_incremental_counters() -> None:
    before, after = runtime_capture(0, 10), runtime_capture(30, 12)
    delta = cold.runtime_delta(before, after, action_start_ns=10, action_end_ns=20)
    assert delta == {
        "workerPid": 123,
        "process_start_ticks": 100,
        "scope": "between_worker_runtime_samples",
        "before": before.report(),
        "after": after.report(),
        "workerJit": {"compiledMethods": 2, "compiledILBytes": 20, "compilationMilliseconds": 0.5},
        "workerGc": {
            "allocatedBytes": 200,
            "gen0Collections": 2,
            "gen1Collections": 2,
            "gen2Collections": 2,
            "pauseMilliseconds": 1.0,
        },
    }
    zero = cold.runtime_delta(before, runtime_capture(30, 10))
    assert all(value == 0 for value in zero["workerJit"].values())
    assert all(value == 0 for value in zero["workerGc"].values())


@pytest.mark.parametrize(
    ("category", "field"),
    [
        ("workerJit", "compiledMethods"),
        ("workerJit", "compiledILBytes"),
        ("workerJit", "compilationMilliseconds"),
        ("workerGc", "allocatedBytes"),
        ("workerGc", "gen0Collections"),
        ("workerGc", "gen1Collections"),
        ("workerGc", "gen2Collections"),
        ("workerGc", "pauseMilliseconds"),
    ],
)
def test_runtime_deltas_reject_each_missing_invalid_or_decreasing_counter(category: str, field: str) -> None:
    before = runtime_capture(0, 10)
    for invalid in (False, -1, None, float("nan"), float("inf"), "3"):
        after = runtime_capture(30, 12)
        metrics = cast(dict[str, object], cast(dict[str, object], after.totals)[category])
        metrics[field] = invalid
        with pytest.raises(ValueError, match=field):
            cold.runtime_delta(before, after)
    after = runtime_capture(30, 12)
    metrics = cast(dict[str, object], cast(dict[str, object], after.totals)[category])
    del metrics[field]
    with pytest.raises(ValueError, match=field):
        cold.runtime_delta(before, after)
    metrics[field] = 0
    with pytest.raises(ValueError, match="counter decreased"):
        cold.runtime_delta(before, after)


@pytest.mark.parametrize("category", ["workerJit", "workerGc"])
def test_runtime_deltas_reject_missing_categories(category: str) -> None:
    after = runtime_capture(30)
    del cast(dict[str, object], after.totals)[category]
    with pytest.raises(ValueError, match=category):
        cold.runtime_delta(runtime_capture(0), after)


@pytest.mark.parametrize(
    ("field", "value"), [("scope", None), ("scope", "query"), ("workerPid", None), ("workerPid", True)]
)
def test_runtime_deltas_require_process_scope_and_valid_worker_pid(field: str, value: object) -> None:
    after = runtime_capture(30)
    cast(dict[str, object], after.totals)[field] = value
    with pytest.raises(ValueError, match="original worker"):
        cold.runtime_delta(runtime_capture(0), after)


@pytest.mark.parametrize(
    "changed",
    [
        runtime_capture(30, pid=456),
        runtime_capture(30, started=101),
        replace(runtime_capture(30), after=cold.Snapshot(34, 35, 123, 101)),
        replace(runtime_capture(30), before=cold.Snapshot(30, 31, None)),
        runtime_capture(30, pid=-1),
        runtime_capture(30, started=-1),
        replace(runtime_capture(30), after=cold.Snapshot(34, 35, None)),
        replace(runtime_capture(30), totals=runtime_report(pid=456)),
    ],
)
def test_runtime_deltas_reject_missing_replaced_and_reused_worker_identities(changed: cold.RuntimeObservation) -> None:
    with pytest.raises(ValueError, match="[Ww]orker"):
        cold.runtime_delta(runtime_capture(0), changed)


@pytest.mark.parametrize(
    "changed",
    [
        runtime_capture(1),
        replace(runtime_capture(30), start_ns=29),
        replace(runtime_capture(30), end_ns=31),
        replace(runtime_capture(30), after=cold.Snapshot(35, 34, 123, 100)),
        replace(runtime_capture(30), before=cold.Snapshot(-1, 31, 123, 100)),
    ],
)
def test_runtime_deltas_reject_nonmonotonic_or_overlapping_observations(changed: cold.RuntimeObservation) -> None:
    with pytest.raises(ValueError, match="monotonic"):
        cold.runtime_delta(runtime_capture(0), changed)


@pytest.mark.parametrize("bounds", [(4, 20), (10, 31), (20, 10), (10, None), (None, 20)])
def test_runtime_observers_must_be_outside_the_actual_action_timer(bounds: tuple[int | None, int | None]) -> None:
    with pytest.raises(ValueError, match="enclose"):
        cold.runtime_delta(runtime_capture(0), runtime_capture(30), action_start_ns=bounds[0], action_end_ns=bounds[1])


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("thread_scheduler", [False, True])
@pytest.mark.parametrize("schema_timings", [False, True])
def test_query_first_pull_and_whole_action_have_their_own_counter_boundaries(
    empty: bool, thread_scheduler: bool, schema_timings: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch = pa.record_batch({"n": pa.array([1], type=pa.int32())})
    slot = SimpleNamespace(_process=None)
    captures: list[int | None] = []
    scheduler_captures: list[bool] = []
    before = cold.Snapshot(0, 1, None)
    pulled = cold.Snapshot(30, 35, 123, 100, 20)
    after = cold.Snapshot(70, 75, 123, 100, 30)
    observations = iter([before, pulled, after])

    def capture(pid: int | None, *, thread_scheduler: bool) -> cold.Snapshot:
        captures.append(pid)
        scheduler_captures.append(thread_scheduler)
        return next(observations)

    class Frame:
        @contextmanager
        def iter_batches(self) -> Iterator[pa.RecordBatchReader]:
            slot._process = SimpleNamespace(pid=123)
            yield pa.RecordBatchReader.from_batches(batch.schema, [] if empty else [batch])

    class QuerySession:
        _worker = slot

        def sql(self, sql: str) -> Frame:
            assert sql == "SELECT n FROM t"
            return Frame()

    monkeypatch.setattr(cold, "snapshot", capture)
    clocks = iter([10, 12, 17, 20, 50, 60] if schema_timings else [10, 20, 50, 60])
    monkeypatch.setattr(cold, "perf_counter_ns", lambda: next(clocks))
    table, rows, result = cold.query_action(
        cast(Session, QuerySession()),
        "SELECT n FROM t",
        100,
        thread_scheduler=thread_scheduler,
        schema_timings=schema_timings,
    )
    assert rows == ([] if empty else [{"n": 1}])
    assert table.schema == batch.schema
    assert captures == [None, 123, 123]
    assert scheduler_captures == [thread_scheduler] * 3
    if schema_timings:
        assert result["sql_seconds"] == 2e-9
        assert result["schema_seconds"] == 7e-9
        assert result["schema_to_first_pull_seconds"] == 3e-9
    else:
        assert not {"sql_seconds", "schema_seconds", "schema_to_first_pull_seconds"}.intersection(result)
    assert result["first_pull_seconds"] == 10e-9
    assert result["seconds"] == 50e-9 and result["included_observation_seconds"] == 5e-9
    first = result["first_pull_counters"]
    whole = result["action_counters"]
    assert first["worker_cpu_seconds"] == 0.2 and whole["worker_cpu_seconds"] == 0.3
    assert first["after"] == pulled.boundary() and whole["after"] == after.boundary()


def test_default_controls_are_omitted_for_baseline_wheel_compatibility() -> None:
    args = argparse.Namespace(
        no_filter_distinct_count=False, no_typed_distinct_count=False, no_fuse_distinct_count=False
    )
    assert cold.controls(args) == {}
    args.no_filter_distinct_count = args.no_typed_distinct_count = args.no_fuse_distinct_count = True
    assert cold.controls(args) == {
        "filter_distinct_count": False,
        "typed_distinct_count": False,
        "fuse_distinct_count": False,
    }


@pytest.mark.parametrize("prestarted", [False, True])
@pytest.mark.parametrize("no_spill", [False, True])
@pytest.mark.parametrize("thread_scheduler", [False, True])
@pytest.mark.parametrize("worker_totals", [False, True])
@pytest.mark.parametrize("expected_pool", [None, "system"])
def test_session_control_keeps_parse_probes_before_queries_and_checks_every_result(
    expected_pool: str | None,
    prestarted: bool,
    no_spill: bool,
    thread_scheduler: bool,
    worker_totals: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    scheduler_options: list[bool] = []
    slot = SimpleNamespace(_process=None)

    class View:
        def createOrReplaceTempView(self, name: str) -> None:
            assert name == "t"
            events.append("register")

    class Reader:
        def parquet(self, path: Path) -> View:
            assert path == tmp_path / "t.parquet"
            return View()

    session = cast(Session, SimpleNamespace(_worker=slot, read=Reader()))

    @contextmanager
    def create_session(**options: object) -> Iterator[Session]:
        assert options["reuse_worker"] is True and options["timeout_seconds"] == 2
        assert options["spill_directory"] == (None if no_spill else tmp_path / "repark-spill")
        assert not any(
            name in options for name in ("filter_distinct_count", "typed_distinct_count", "fuse_distinct_count")
        )
        yield session
        events.append("close")

    def parse(
        current: Session, timeout_seconds: float, ticks_per_second: int, *, thread_scheduler: bool
    ) -> dict[str, object]:
        assert current is session and timeout_seconds == 2 and ticks_per_second > 0
        events.append("parse")
        scheduler_options.append(thread_scheduler)
        slot._process = SimpleNamespace(pid=123)
        return {"seconds": 0}

    def query(
        current: Session, sql: str, ticks_per_second: int, *, thread_scheduler: bool, schema_timings: bool
    ) -> tuple[pa.Table, list[dict[str, object]], dict[str, object]]:
        assert schema_timings
        assert current is session and sql == "SELECT n FROM t" and ticks_per_second > 0
        assert (slot._process is not None) == (prestarted or "query" in events)
        events.append("query")
        scheduler_options.append(thread_scheduler)
        slot._process = SimpleNamespace(pid=123)
        table = pa.table({"n": pa.array([1], type=pa.int32())})
        return table, [{"n": 1}], {"seconds": 0}

    monkeypatch.setattr(cold, "Session", create_session)
    monkeypatch.setattr(cold, "parse_action", parse)
    monkeypatch.setattr(cold, "query_action", query)

    def totals(current: Session, pid: int | None, timeout: float) -> cold.RuntimeTotals:
        assert current is session and pid == 123 and timeout == 2
        events.append("totals")
        return runtime_report()

    def pool(current: Session, expected: str) -> str:
        assert current is session and expected == expected_pool
        events.append("pool")
        return expected

    monkeypatch.setattr(cold.tpch, "worker_arrow_pool", pool)
    monkeypatch.setattr(cold, "runtime_totals", totals)

    def unexpected_observer(*args: object) -> cold.RuntimeObservation:
        raise AssertionError("Ordinary fresh/prestarted controls must not invoke a runtime baseline observer")

    monkeypatch.setattr(cold, "runtime_observation", unexpected_observer)
    args = argparse.Namespace(
        batch_size=8192,
        execution_parallelism=1,
        parquet_parallelism=1,
        max_memory_bytes=1 << 20,
        max_state_rows=1000,
        max_spill_bytes=1 << 20,
        no_spill=no_spill,
        timeout_seconds=2,
        warm_repeats=1,
        worker_totals=worker_totals,
        expect_arrow_pool=expected_pool,
        worker_residency=False,
        thread_scheduler=thread_scheduler,
        schema_timings=True,
        no_filter_distinct_count=False,
        no_typed_distinct_count=False,
        no_fuse_distinct_count=False,
    )
    checked: list[object] = []
    check = cold.tpch.check

    def verify(columns: list[str], rows: cold.tpch.Rows, names: list[str], expected: cold.tpch.Rows) -> None:
        checked.append(rows)
        check(columns, rows, names, expected)

    monkeypatch.setattr(cold.tpch, "check", verify)
    result, schema = cold.session_sample(
        tmp_path, cold.tpch.Workload(("t",), "SELECT n FROM t"), ["n"], [[1]], args, prestarted, None
    )
    assert checked == [[[1]], [[1]]]
    assert events == [
        "register",
        *(["parse", "parse"] if prestarted else []),
        "query",
        "query",
        *(["totals"] if worker_totals else []),
        *(["pool"] if expected_pool else []),
        "close",
    ]
    if expected_pool:
        assert result["observed_arrow_pool"] == expected_pool
    else:
        assert "observed_arrow_pool" not in result
    assert scheduler_options == [thread_scheduler] * (4 if prestarted else 2)
    assert result["worker_pid"] == 123 and result["verified"] is True
    assert result["worker_runtime_totals"] == (runtime_report() if worker_totals else None)
    assert "worker_runtime_diagnostic" not in result
    assert result["remaining_spill_files"] == (None if args.no_spill else 0)
    actions = cast(list[dict[str, object]], result["actions"])
    assert [action["kind"] for action in actions] == ["first_query", "warm_query"]
    assert schema == [{"name": "n", "type": {"name": "int32"}, "nullable": True}]
    if not no_spill:
        slot._process = None
        events.clear()
        (tmp_path / "repark-spill" / "leftover").touch()
        with pytest.raises(ValueError, match="Spill directory"):
            cold.session_sample(
                tmp_path, cold.tpch.Workload(("t",), "SELECT n FROM t"), ["n"], [[1]], args, prestarted, None
            )


@pytest.mark.parametrize("worker_totals", [False, True])
def test_separate_runtime_arm_primes_the_observer_and_bounds_each_actual_query(
    worker_totals: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    slot = SimpleNamespace(_process=None)
    view = SimpleNamespace(createOrReplaceTempView=lambda name: events.append("register"))
    session = cast(Session, SimpleNamespace(_worker=slot, read=SimpleNamespace(parquet=lambda path: view)))

    @contextmanager
    def create_session(**options: object) -> Iterator[Session]:
        yield session
        events.append("close")

    def parse(*args: object, **kwargs: object) -> dict[str, object]:
        events.append("parse")
        slot._process = SimpleNamespace(pid=123)
        return {"seconds": 0}

    captures = [runtime_capture(offset, value) for offset, value in ((0, 1), (10, 2), (30, 7), (40, 8), (60, 11))]
    observations = iter(captures)

    def observe(current: Session, pid: int | None, timeout: float) -> cold.RuntimeObservation:
        assert current is session and pid == 123 and timeout == 2
        events.append("runtime")
        return next(observations)

    query_bounds = iter([(20, 25), (50, 55)])

    def query(*args: object, **kwargs: object) -> tuple[pa.Table, list[dict[str, object]], dict[str, object]]:
        assert events[-1] == "runtime"
        events.append("query")
        start, end = next(query_bounds)
        return pa.table({"n": pa.array([1], type=pa.int32())}), [{"n": 1}], {"start_ns": start, "end_ns": end}

    def totals(*args: object) -> cold.RuntimeTotals:
        events.append("totals")
        return runtime_report(12)

    monkeypatch.setattr(cold, "Session", create_session)
    monkeypatch.setattr(cold, "parse_action", parse)
    monkeypatch.setattr(cold, "query_action", query)
    monkeypatch.setattr(cold, "runtime_observation", observe)
    monkeypatch.setattr(cold, "runtime_totals", totals)
    args = argparse.Namespace(
        batch_size=8192,
        execution_parallelism=1,
        parquet_parallelism=1,
        max_memory_bytes=1 << 20,
        max_state_rows=1000,
        max_spill_bytes=1 << 20,
        no_spill=True,
        timeout_seconds=2,
        warm_repeats=1,
        worker_totals=worker_totals,
        worker_residency=False,
        thread_scheduler=False,
        schema_timings=False,
        no_filter_distinct_count=False,
        no_typed_distinct_count=False,
        no_fuse_distinct_count=False,
    )
    result, _ = cold.session_sample(
        tmp_path, cold.tpch.Workload(("t",), "SELECT n FROM t"), ["n"], [[1]], args, True, None, runtime_deltas=True
    )
    assert events == [
        "register",
        "parse",
        "parse",
        "runtime",
        "runtime",
        "query",
        "runtime",
        "runtime",
        "query",
        "runtime",
        *(["totals"] if worker_totals else []),
        "close",
    ]
    assert result["mode"] == "prestarted_runtime" and result["verified"] is True
    assert result["worker_runtime_totals"] == (runtime_report(12) if worker_totals else None)
    diagnostic = cast(dict[str, object], result["worker_runtime_diagnostic"])
    assert diagnostic["observer_startup"] == captures[0].report()
    assert diagnostic["settled_baseline"] == captures[1].report()
    assert diagnostic["observer_startup_delta"] == cold.runtime_delta(captures[0], captures[1])
    actions = cast(list[dict[str, object]], result["actions"])
    assert actions[0]["worker_runtime_delta"] == cold.runtime_delta(
        captures[1], captures[2], action_start_ns=20, action_end_ns=25
    )
    assert actions[1]["worker_runtime_delta"] == cold.runtime_delta(
        captures[3], captures[4], action_start_ns=50, action_end_ns=55
    )
    with pytest.raises(ValueError, match="separate prestarted"):
        cold.session_sample(
            tmp_path,
            cold.tpch.Workload(("t",), "SELECT n FROM t"),
            ["n"],
            [[1]],
            args,
            False,
            None,
            runtime_deltas=True,
        )


@pytest.mark.parametrize("runtime_deltas", [False, True])
def test_runtime_arm_keeps_fresh_and_prestarted_controls_and_reverses_the_whole_order(runtime_deltas: bool) -> None:
    expected = [(False, False), (True, False), *([(True, True)] if runtime_deltas else [])]
    assert cold.session_modes(0, runtime_deltas=runtime_deltas) == expected
    assert cold.session_modes(1, runtime_deltas=runtime_deltas) == expected[::-1]


def test_adjacent_filter_pairs_balance_order_independently_of_session_mode() -> None:
    args = argparse.Namespace(
        pair_filter_distinct_count=False,
        no_filter_distinct_count=False,
        no_typed_distinct_count=False,
        no_fuse_distinct_count=False,
    )
    assert cold.filter_variants(args, 0) == (args,)
    args.pair_filter_distinct_count = True
    orders: set[tuple[tuple[bool, bool], bool]] = set()
    for run in range(8):
        first, second = cold.filter_variants(args, run)
        assert first.no_filter_distinct_count is not second.no_filter_distinct_count
        assert first.no_filter_distinct_count == (run % 4 in (1, 2))
        on, off = (second, first) if first.no_filter_distinct_count else (first, second)
        assert cold.controls(on) == {}
        assert cold.controls(off) == {"filter_distinct_count": False}
        assert not args.no_filter_distinct_count
        orders.add((cold.session_modes(run, runtime_deltas=True)[0], first.no_filter_distinct_count))
    assert len(orders) == 4


@pytest.mark.parametrize("control", ["filter", "fuse", "typed"])
def test_filter_pairs_reject_conflicting_controls(monkeypatch: pytest.MonkeyPatch, control: str) -> None:
    monkeypatch.setattr("sys.argv", ["diagnostic", "--pair-filter-distinct-count", f"--no-{control}-distinct-count"])
    with pytest.raises(SystemExit) as error:
        cold.main()
    assert error.value.code == 2


@pytest.mark.parametrize(
    "status_text",
    [
        "VmHWM:\t0 kB\nVmRSS:\t0 kB\n",
        "VmHWM:\t١٢٣ kB\nVmRSS:\t١٢٣ kB\n",
    ],
)
def test_worker_residency_rejects_zero_and_non_ascii_digits(tmp_path: Path, status_text: str) -> None:
    proc = tmp_path / "proc"
    pid_dir = proc / "42"
    pid_dir.mkdir(parents=True)
    (pid_dir / "status").write_text(status_text)
    (pid_dir / "stat").write_text("42 (RePark.Cli) S " + "0 " * 18 + "777 0\n")
    counters: dict[str, object] = {"after": {"pid": 42, "process_start_ticks": 777}}
    with pytest.raises(ValueError):
        cold.worker_residency(counters, proc=proc)


def test_session_sample_collects_worker_residency_before_runtime_observation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    slot = SimpleNamespace(_process=None)
    session = cast(
        Session,
        SimpleNamespace(
            _worker=slot,
            read=SimpleNamespace(parquet=lambda path: SimpleNamespace(createOrReplaceTempView=lambda name: None)),
        ),
    )

    @contextmanager
    def create_session(**options: object) -> Iterator[Session]:
        yield session

    def query(*args: object, **kwargs: object) -> tuple[pa.Table, list[dict[str, object]], dict[str, object]]:
        events.append("query")
        slot._process = SimpleNamespace(pid=42)
        return (
            pa.table({"n": pa.array([1], type=pa.int32())}),
            [{"n": 1}],
            {"start_ns": 1, "end_ns": 2, "action_counters": {"after": {"pid": 42, "process_start_ticks": 777}}},
        )

    def residency(counters: dict[str, object]) -> dict[str, int]:
        events.append("residency")
        return {
            "pid": 42,
            "process_start_ticks": 777,
            "read_start_ns": 3,
            "read_end_ns": 4,
            "resident_bytes": 1024,
            "process_peak_resident_bytes": 2048,
        }

    monkeypatch.setattr(cold, "Session", create_session)
    monkeypatch.setattr(cold, "query_action", query)
    monkeypatch.setattr(cold, "worker_residency", residency)
    args = argparse.Namespace(
        batch_size=8192,
        execution_parallelism=1,
        parquet_parallelism=1,
        max_memory_bytes=1 << 20,
        max_state_rows=1000,
        max_spill_bytes=1 << 20,
        no_spill=True,
        timeout_seconds=2,
        warm_repeats=0,
        worker_totals=False,
        worker_residency=True,
        thread_scheduler=False,
        schema_timings=False,
        no_filter_distinct_count=False,
        no_typed_distinct_count=False,
        no_fuse_distinct_count=False,
    )
    result, _ = cold.session_sample(
        tmp_path, cold.tpch.Workload(("t",), "SELECT n FROM t"), ["n"], [[1]], args, False, None
    )
    assert events == ["query", "residency"]
    actions = cast(list[dict[str, object]], result["actions"])
    assert actions[0]["residency"] == {
        "pid": 42,
        "process_start_ticks": 777,
        "read_start_ns": 3,
        "read_end_ns": 4,
        "resident_bytes": 1024,
        "process_peak_resident_bytes": 2048,
    }
