from __future__ import annotations

import argparse
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
import pytest

from tools.benchmarks import tpch
from tools.benchmarks.compare_tpch import SWITCHES


@pytest.mark.parametrize(
    "dtype,arrow",
    [
        (pa.int8(), {"name": "int8"}),
        (pa.int16(), {"name": "int16"}),
        (pa.int32(), {"name": "int32"}),
        (pa.int64(), {"name": "int64"}),
        (pa.uint32(), {"name": "uint32"}),
        (pa.uint64(), {"name": "uint64"}),
        (pa.float32(), {"name": "float32"}),
        (pa.float64(), {"name": "float64"}),
        (pa.bool_(), {"name": "bool"}),
        (pa.string(), {"name": "string"}),
        (pa.large_string(), {"name": "large_string"}),
        (pa.date32(), {"name": "date32"}),
        (pa.date64(), {"name": "date64"}),
        (pa.null(), {"name": "null"}),
        (pa.decimal128(20, 2), {"name": "decimal128", "precision": 20, "scale": 2}),
        (pa.decimal128(20, -2), {"name": "decimal128", "precision": 20, "scale": -2}),
        (pa.decimal256(40, 4), {"name": "decimal256", "precision": 40, "scale": 4}),
    ],
)
def test_output_schema_records_exact_scalar_types_without_metadata(
    dtype: pa.DataType, arrow: dict[str, object]
) -> None:
    nullable = pa.types.is_null(dtype)
    schema = pa.schema(
        [pa.field("value", dtype, nullable=nullable, metadata={b"field": b"volatile"})],
        metadata={b"query": b"volatile"},
    )
    assert tpch.output_schema(schema) == [{"name": "value", "type": arrow, "nullable": nullable}]
    assert tpch.output_schema(schema.remove_metadata()) == tpch.output_schema(schema)


def test_output_schema_keeps_field_order_and_nullability_for_empty_results() -> None:
    schema = pa.schema([pa.field("b", pa.int64(), False), pa.field("a", pa.decimal128(20, 2), True)])
    empty = pa.Table.from_batches([], schema=schema)
    assert tpch.output_schema(empty.schema) == [
        {"name": "b", "type": {"name": "int64"}, "nullable": False},
        {"name": "a", "type": {"name": "decimal128", "precision": 20, "scale": 2}, "nullable": True},
    ]
    assert tpch.output_schema(pa.schema([])) == []


def test_output_schema_rejects_unsupported_types_instead_of_using_display_text() -> None:
    with pytest.raises(ValueError, match="Unsupported RePark .NET output Arrow type"):
        tpch.output_schema(pa.schema([pa.field("values", pa.list_(pa.int32()))]))


def query_arguments(runs: int, phases: bool) -> argparse.Namespace:
    controls: dict[str, object] = {name: False for name in SWITCHES}
    controls.update(
        runs=runs,
        warm_repeats=1,
        profile_repeats=1,
        phase_timings=phases,
        schema_timings=False,
        batch_size=8192,
        execution_parallelism=1,
        parquet_parallelism=1,
        buffer_parquet_input=False,
        max_memory_bytes=256 << 20,
        max_state_rows=1_000_000,
        max_spill_bytes=1 << 30,
        no_spill=False,
        join_strategy="auto",
    )
    return argparse.Namespace(**controls)


class Frame:
    def __init__(self, table: pa.Table) -> None:
        self.table = table

    def toArrow(self) -> pa.Table:
        return self.table

    def iter_batches(self) -> pa.RecordBatchReader:
        return pa.RecordBatchReader.from_batches(self.table.schema, self.table.to_batches())

    def profile(self) -> dict[str, object]:
        return {"spillBytesWritten": 0, "currentMemoryBytes": 0, "currentSpillBytes": 0, "outputRows": len(self.table)}


class QuerySession:
    def __init__(self, tables: Iterator[pa.Table]) -> None:
        self.tables = tables
        self.read = self

    def parquet(self, path: Path) -> QuerySession:
        return self

    def createOrReplaceTempView(self, name: str) -> None:
        pass

    def sql(self, sql: str) -> Frame:
        return Frame(next(self.tables))


@pytest.mark.parametrize("buffered", [False, True])
@pytest.mark.parametrize("phases", [False, True])
@pytest.mark.parametrize("runs,drift_at", [(1, 1), (2, 2), (2, None)])
def test_query_checks_schema_across_warm_actions_and_sessions_without_a_worker(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, phases: bool, runs: int, drift_at: int | None, buffered: bool
) -> None:
    tables = iter(
        pa.table({"n": pa.array([1], type=pa.int64() if index == drift_at else pa.int32())})
        for index in range(2 * runs)
    )

    @contextmanager
    def session(**options: object) -> Iterator[QuerySession]:
        assert options.get("buffer_parquet_input") is (True if buffered else None)
        yield QuerySession(tables)

    clock_calls = 0
    schema_calls = 0
    describe = tpch.output_schema

    def clock() -> float:
        nonlocal clock_calls
        clock_calls += 1
        return float(clock_calls)

    def describe_after_timer(
        schema: pa.Schema, previous: list[dict[str, object]] | None = None
    ) -> list[dict[str, object]]:
        nonlocal schema_calls
        # Each session has two setup clock reads and two actions. Phased
        # actions also read first-pull and Arrow-completion clocks.
        assert clock_calls == 2 * (schema_calls // 2 + 1) + (4 if phases else 2) * (schema_calls + 1)
        schema_calls += 1
        return describe(schema, previous)

    monkeypatch.setattr(tpch, "Session", session)
    monkeypatch.setattr(tpch, "worker_probe", lambda: (1.0, 0.1))
    monkeypatch.setattr(tpch, "perf_counter", clock)
    monkeypatch.setattr(tpch, "output_schema", describe_after_timer)
    workload = tpch.Workload(("t",), "SELECT n FROM t")
    args = query_arguments(runs, phases)
    args.buffer_parquet_input = buffered
    if drift_at is not None:
        with pytest.raises(ValueError, match="output_schema changed"):
            tpch.repark_dotnet_query(tmp_path, workload, ["n"], [[1]], args)
    else:
        result = tpch.repark_dotnet_query(tmp_path, workload, ["n"], [[1]], args)
        assert result["output_schema"] == [{"name": "n", "type": {"name": "int32"}, "nullable": True}]


def test_output_schema_allows_only_metadata_to_change_between_actions() -> None:
    first = pa.schema([pa.field("n", pa.int32(), False, metadata={b"field": b"first"})])
    second = pa.schema([pa.field("n", pa.int32(), False, metadata={b"field": b"second"})])
    assert tpch.output_schema(second.with_metadata({b"query": b"second"}), tpch.output_schema(first)) == [
        {"name": "n", "type": {"name": "int32"}, "nullable": False}
    ]


def test_local_barrier_releases_all_clients_and_rejects_reused_markers(tmp_path: Path) -> None:
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(tpch.query_barrier, tmp_path, "q17.cold", index, 2, 10) for index in range(2)]
        for future in futures:
            future.result()
    with pytest.raises(FileExistsError):
        tpch.query_barrier(tmp_path, "q17.cold", 0, 2, 10)


def test_missing_or_failed_client_aborts_other_barriers_without_timing_assertions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    ticks = iter([0.0, 1.0])
    monkeypatch.setattr(tpch, "monotonic", lambda: next(ticks))
    with pytest.raises(TimeoutError, match="waiting for synchronized action"):
        tpch.query_barrier(tmp_path, "q17.cold", 0, 2, 0.5)
    assert (tmp_path / "aborted").is_file()
    monkeypatch.setattr(tpch, "monotonic", lambda: 0.0)
    with pytest.raises(RuntimeError, match="client failed"):
        tpch.query_barrier(tmp_path, "q18.cold", 1, 2, 10)


def test_failed_action_aborts_peers_and_never_records_a_successful_window(tmp_path: Path) -> None:
    args = argparse.Namespace(
        synchronize_directory=tmp_path,
        synchronize_query=17,
        synchronize_client=0,
        synchronize_clients=1,
        synchronize_timeout=10,
    )
    observations: list[dict[str, object]] = []
    with pytest.raises(ValueError, match="synthetic failure"):
        with tpch.synchronized_action(args, "cold", observations):
            raise ValueError("synthetic failure")
    assert observations == [] and (tmp_path / "aborted").is_file()


def test_pool_probe_checks_the_worker_identity_and_backend_without_release(monkeypatch: pytest.MonkeyPatch) -> None:
    import json
    from types import SimpleNamespace
    from typing import cast

    from repark_dotnet import Session, _transport

    slot = SimpleNamespace(_process=SimpleNamespace(pid=81))
    session = cast(Session, SimpleNamespace(_worker=slot))
    reply: dict[str, object] = {
        "workerPid": 81,
        "scope": "process_snapshot",
        "releaseUnusedRequested": False,
        "defaultPool": {"backendName": "system"},
    }

    def respond(request: dict[str, object], *, worker: object) -> str:
        assert worker is slot and request["action"] == "workerMemory" and request["releaseUnused"] is False
        return json.dumps(reply)

    monkeypatch.setattr(_transport, "text_result", respond)
    assert tpch.worker_arrow_pool(session, "system") == "system"
    with pytest.raises(ValueError, match="Expected Arrow pool"):
        tpch.worker_arrow_pool(session, "mimalloc")
    reply["workerPid"] = 82
    with pytest.raises(ValueError, match="identity"):
        tpch.worker_arrow_pool(session, "system")
    reply.update(workerPid=81, releaseUnusedRequested=True)
    with pytest.raises(ValueError, match="observation"):
        tpch.worker_arrow_pool(session, "system")


def test_pool_probe_runs_after_timed_work_in_each_disposable_session(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    events: list[str] = []

    class ObservedFrame(Frame):
        def toArrow(self) -> pa.Table:
            events.append("action")
            return super().toArrow()

        def profile(self) -> dict[str, object]:
            events.append("profile")
            return super().profile()

    class ObservedSession(QuerySession):
        def sql(self, sql: str) -> Frame:
            return ObservedFrame(next(self.tables))

    @contextmanager
    def session(**options: object) -> Iterator[QuerySession]:
        yield ObservedSession(iter([pa.table({"n": [1]})] * 2))
        events.append("closed")

    def probe(session: QuerySession, expected: str) -> str:
        events.append("probe")
        return expected

    monkeypatch.setattr(tpch, "Session", session)
    monkeypatch.setattr(tpch, "worker_arrow_pool", probe)
    args = query_arguments(2, False)
    args.expect_arrow_pool = "system"
    result = tpch.repark_dotnet_query(tmp_path, tpch.Workload(("t",), "SELECT n FROM t"), ["n"], [[1]], args)
    assert result["observed_arrow_pools"] == ["system", "system"]
    assert events == ["action", "action", "probe", "closed", "action", "action", "profile", "probe", "closed"]
