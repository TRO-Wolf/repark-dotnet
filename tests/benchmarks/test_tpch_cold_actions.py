from __future__ import annotations

import argparse
import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pyarrow as pa
import pytest
from qengine import Session
from qengine._worker import WorkerSlot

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
    after = cold.snapshot(123, tmp_path, thread_scheduler=True)
    delta = cold.counter_delta(before, after, 100)
    assert delta["runnable_wait_seconds_lower_bound"] is None
    scheduler = cast(dict[str, object], delta["thread_scheduler"])
    assert scheduler["voluntary_context_switches_lower_bound"] == 5
    assert scheduler["involuntary_context_switches_lower_bound"] == 7
    assert scheduler["context_switch_threads"] == scheduler["observed_threads"] == 1
    assert scheduler["threads"] == [
        {
            "tid": 123,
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
    assert scheduler["threads"] == [
        {
            "tid": 1,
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


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("thread_scheduler", [False, True])
def test_query_first_pull_and_whole_action_have_their_own_counter_boundaries(
    empty: bool, thread_scheduler: bool, monkeypatch: pytest.MonkeyPatch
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
    clocks = iter([10, 20, 50, 60])
    monkeypatch.setattr(cold, "perf_counter_ns", lambda: next(clocks))
    table, rows, result = cold.query_action(
        cast(Session, QuerySession()), "SELECT n FROM t", 100, thread_scheduler=thread_scheduler
    )
    assert rows == ([] if empty else [{"n": 1}])
    assert table.schema == batch.schema
    assert captures == [None, 123, 123]
    assert scheduler_captures == [thread_scheduler] * 3
    assert result["first_pull_seconds"] == 10e-9
    assert result["seconds"] == 50e-9 and result["included_observation_seconds"] == 5e-9
    first = cast(dict[str, object], result["first_pull_counters"])
    whole = cast(dict[str, object], result["action_counters"])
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
def test_session_control_keeps_parse_probes_before_queries_and_checks_every_result(
    prestarted: bool, no_spill: bool, thread_scheduler: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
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
        assert options["spill_directory"] == (None if no_spill else tmp_path / "qengine-spill")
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
        current: Session, sql: str, ticks_per_second: int, *, thread_scheduler: bool
    ) -> tuple[pa.Table, list[dict[str, object]], dict[str, object]]:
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
        worker_totals=False,
        thread_scheduler=thread_scheduler,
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
    assert events == ["register", *(["parse", "parse"] if prestarted else []), "query", "query", "close"]
    assert scheduler_options == [thread_scheduler] * (4 if prestarted else 2)
    assert result["worker_pid"] == 123 and result["verified"] is True
    assert result["worker_runtime_totals"] is None
    assert result["remaining_spill_files"] == (None if args.no_spill else 0)
    actions = cast(list[dict[str, object]], result["actions"])
    assert [action["kind"] for action in actions] == ["first_query", "warm_query"]
    assert schema == [{"name": "n", "type": {"name": "int32"}, "nullable": True}]
    if not no_spill:
        slot._process = None
        events.clear()
        (tmp_path / "qengine-spill" / "leftover").touch()
        with pytest.raises(ValueError, match="Spill directory"):
            cold.session_sample(
                tmp_path, cold.tpch.Workload(("t",), "SELECT n FROM t"), ["n"], [[1]], args, prestarted, None
            )
