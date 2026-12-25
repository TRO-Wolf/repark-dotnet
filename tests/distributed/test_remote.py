from __future__ import annotations

import hashlib
import socket
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
from time import monotonic, sleep
from typing import TYPE_CHECKING, Any, BinaryIO

import pyarrow as pa
import pytest
from repark_dotnet import remote
from repark_dotnet.jobs import JobError
from repark_dotnet.remote import RemoteReducerPool, WorkerLimits

InputFile = tuple[Path, dict[str, Any]]

if TYPE_CHECKING:
    from repark_dotnet._remote_wire import Wire
    from repark_dotnet.remote import ReducerServer
    from repark_dotnet.shuffle import GroupedJobResult

    from tests.conftest import RemoteWorkers, ServiceFactory


def source(tmp_path: Path, n: int = 8) -> InputFile:
    path = tmp_path / "input.arrows"
    table = pa.table({"g": [i % 2 for i in range(n)], "v": list(range(n))})
    with pa.ipc.new_stream(str(path), table.schema) as writer:
        writer.write_table(table)
    return path, {"rows": n, "bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def reducer(pool: RemoteReducerPool, path: Path, info: dict[str, Any], out: Path, **options: int) -> str:
    return pool.reduce(
        0,
        path,
        out,
        groups=["g"],
        measures=[{"fn": "sum", "column": "v", "name": "s"}],
        options=options,
        check=lambda: None,
        expected_rows=info["rows"],
        expected_sha256=info["sha256"],
    )


def await_cleanup(server: ReducerServer) -> None:
    deadline = monotonic() + 3
    while any(server.scratch.iterdir()):
        assert monotonic() < deadline, "Worker retained a completed or interrupted attempt"
        sleep(0.01)


def test_remote_services_execute_the_native_group_aggregate(remote_workers: RemoteWorkers, tmp_path: Path) -> None:
    pool, servers = remote_workers
    records = pool.ready()
    assert len({r["worker"] for r in records}) == 2
    assert len({r["binarySha256"] for r in records}) == 1 and records[0]["engine"]["protocol"] == 3
    path, info = source(tmp_path)
    for number, record in enumerate(records):
        output = tmp_path / f"out{number}"
        worker = pool.reduce(
            number,
            path,
            output,
            groups=["g"],
            measures=[{"fn": "sum", "column": "v", "name": "s"}],
            options={"spill": True, "batchSize": 2},
            check=lambda: None,
            expected_sha256=info["sha256"],
            expected_rows=8,
        )
        assert worker == record["worker"]
        with pa.ipc.open_stream(output) as reader:
            assert sorted(reader.read_all().to_pylist(), key=lambda r: r["g"]) == [{"g": 0, "s": 12}, {"g": 1, "s": 16}]
        await_cleanup(servers[number])


@pytest.mark.parametrize("client,wrong_name", [("stranger", False), ("peer", False), ("coordinator", True)])
def test_only_pinned_coordinator_and_verified_server_are_accepted(
    reducer_services: ServiceFactory, reducer_pki: Path, client: str, wrong_name: bool
) -> None:
    baseline, servers = reducer_services()
    host, port, name = baseline.endpoints[0]
    pool = RemoteReducerPool(
        [(host, port, "wrong.test" if wrong_name else name)],
        ca=reducer_pki / "ca.pem",
        cert=reducer_pki / f"{client}.pem",
        key=reducer_pki / f"{client}.key",
    )
    with pytest.raises(JobError) as rejected:
        pool.ready()
    assert rejected.value.code == "unauthorized" and not rejected.value.retryable
    assert baseline.ready()[0]["worker"] and not any(servers[0].scratch.iterdir())


def test_worker_rejects_oversized_input_output_and_checks_hash_before_execution(
    reducer_services: ServiceFactory, tmp_path: Path
) -> None:
    path, info = source(tmp_path)
    pool, servers = reducer_services(limits=WorkerLimits(max_input_bytes=info["bytes"] - 1))
    output = tmp_path / "out"
    with pytest.raises(JobError) as size:
        reducer(pool, path, info, output)
    assert size.value.code == "resource_limit"
    # Use independently enforced server limits. A client cap can only lower the accepted size.
    servers[0].limits = WorkerLimits(max_output_bytes=12)
    with pytest.raises(JobError) as bad_hash:
        reducer(pool, path, {**info, "sha256": "0" * 64}, output)
    assert bad_hash.value.code == "integrity_error"
    with pytest.raises(JobError) as cap:
        reducer(pool, path, info, output)
    assert cap.value.code == "resource_limit"
    assert not output.exists()
    await_cleanup(servers[0])


def test_build_mismatch_and_unrestricted_plans_do_not_receive_upload_permission(
    reducer_services: ServiceFactory, tmp_path: Path
) -> None:
    pool, servers = reducer_services()
    _, info = source(tmp_path)
    request = {
        "version": 1,
        "action": "reduce",
        "groups": ["g"],
        "measures": [],
        "options": {},
        "input": info,
        "build": pool.identity,
    }
    invalid_requests: list[tuple[dict[str, Any], str]] = [
        ({"build": {**pool.identity, "binarySha256": "f" * 64}}, "engine_identity"),
        ({"plan": {"op": "scan", "name": "other"}}, "invalid_request"),
        ({"options": {"spillDirectory": "/another/path"}}, "invalid_request"),
        ({"measures": [{"fn": "sum", "name": "s", "expr": {"col": "v"}}]}, "invalid_request"),
    ]
    for changed, expected in invalid_requests:
        with pool._connection(pool.endpoints[0], 3, lambda: None) as wire:
            wire.send_header({**request, **changed})
            response = wire.header()
            assert response["status"] == "error" and response["code"] == expected
    assert not any(servers[0].scratch.iterdir())


def test_interrupted_upload_releases_scratch_and_reconnects(reducer_services: ServiceFactory, tmp_path: Path) -> None:
    pool, servers = reducer_services()
    path, info = source(tmp_path, 12000)
    request = {
        "version": 1,
        "action": "reduce",
        "groups": ["g"],
        "measures": [],
        "options": {},
        "input": info,
        "build": pool.identity,
    }
    with pool._connection(pool.endpoints[0], 3, lambda: None) as wire:
        wire.send_header(request)
        assert wire.header()["status"] == "upload"
        wire.send(b"partial upload")
    await_cleanup(servers[0])
    assert reducer(pool, path, info, tmp_path / "retry") == pool.ready()[0]["worker"]


def test_interrupted_result_transfer_cleans_local_output_and_retries(
    reducer_services: ServiceFactory, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pool, servers = reducer_services()
    path, info = source(tmp_path)
    output = tmp_path / "out"
    original = remote.Wire.send_file

    def interrupt(wire: Wire, file: BinaryIO, size: int) -> None:
        if file.name.endswith("result.arrows"):
            wire.send(file.read(min(size, 37)))
            wire.sock.shutdown(socket.SHUT_RDWR)
            return
        original(wire, file, size)

    with monkeypatch.context() as inject:
        inject.setattr(remote.Wire, "send_file", interrupt)
        with pytest.raises(JobError) as broken:
            reducer(pool, path, info, output)
    assert broken.value.retryable and not output.exists()
    assert reducer(pool, path, info, output)
    await_cleanup(servers[0])


def test_concurrent_incomplete_upload_is_bounded_and_deadline_releases_slot(
    reducer_services: ServiceFactory, tmp_path: Path
) -> None:
    pool, servers = reducer_services(limits=WorkerLimits(max_concurrency=1, timeout_seconds=0.7))
    path, info = source(tmp_path)
    request = {
        "version": 1,
        "action": "reduce",
        "groups": ["g"],
        "measures": [],
        "options": {},
        "input": info,
        "build": pool.identity,
    }
    with pool._connection(pool.endpoints[0], 3, lambda: None) as wire:
        wire.send_header(request)
        assert wire.header()["status"] == "upload"
        with pytest.raises(JobError) as busy:
            pool.ready()
        assert busy.value.retryable
        await_cleanup(servers[0])
    assert pool.ready()


def test_result_hash_mismatch_removes_private_bytes_before_retry(
    reducer_services: ServiceFactory, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pool, servers = reducer_services()
    path, info = source(tmp_path)
    output = tmp_path / "out"
    original = remote.Wire.send_header

    def wrong_hash(wire: Wire, header: dict[str, Any]) -> None:
        if header.get("status") == "result":
            header = {**header, "sha256": "f" * 64}
        original(wire, header)

    with monkeypatch.context() as inject:
        inject.setattr(remote.Wire, "send_header", wrong_hash)
        with pytest.raises(JobError) as failure:
            reducer(pool, path, info, output)
    assert failure.value.code == "integrity_error" and not failure.value.retryable
    assert not output.exists() and reducer(pool, path, info, output)
    await_cleanup(servers[0])


def test_coordinator_cancel_aborts_worker_computation_and_cleans_staging(
    reducer_services: ServiceFactory, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pool, servers = reducer_services()
    path, info = source(tmp_path)
    in_reduce = threading.Event()
    released = threading.Event()

    def block_until_disconnect(
        command: Sequence[str],
        request: dict[str, Any],
        stage: Path,
        lease: Path,
        check: Callable[[], None],
        timeout: float,
        cap: int,
    ) -> None:
        in_reduce.set()
        try:
            deadline = monotonic() + 5
            while monotonic() < deadline:
                check()
                sleep(0.01)
            raise AssertionError("Worker failed to observe the coordinator's disconnect")
        finally:
            released.set()

    def check() -> None:
        if in_reduce.is_set():
            raise JobError("cancelled", "Cancelled by test coordinator")

    with monkeypatch.context() as inject:
        inject.setattr(remote.jobs, "_execute", block_until_disconnect)
        with pytest.raises(JobError) as stopped:
            pool.reduce(
                0,
                path,
                tmp_path / "out",
                groups=["g"],
                measures=[{"fn": "count", "name": "n"}],
                options={},
                check=check,
                expected_sha256=info["sha256"],
                expected_rows=info["rows"],
            )
        assert stopped.value.code == "cancelled" and released.wait(timeout=2)
    await_cleanup(servers[0])
    assert not (tmp_path / "out").exists() and pool.ready()


def test_shuffle_retries_unreachable_endpoint_and_resumes_with_workers_offline(
    remote_workers: RemoteWorkers, tmp_path: Path
) -> None:
    from repark_dotnet.jobs import Partition
    from repark_dotnet.shuffle import run_grouped_aggregate

    pool, servers = remote_workers
    worker = pool.ready()[1]["worker"]
    servers[0].shutdown()
    servers[0].server_close()
    path, _ = source(tmp_path, 128)
    checkpoint = tmp_path / "grouped"

    def run() -> GroupedJobResult:
        return run_grouped_aggregate(
            [Partition("one", path, "ipc")],
            checkpoint,
            reducers=2,
            max_attempts=2,
            backend=pool,
            keys=["g"],
            metrics=[{"fn": "sum", "column": "v", "name": "s"}],
        )

    first = run()
    assert [r.worker for r in first.reducers] == [worker, worker]
    with pa.Table.from_batches(first.iter_batches()).to_reader() as reader:
        assert sorted(reader.read_all().to_pylist(), key=lambda r: r["g"]) == [{"g": 0, "s": 4032}, {"g": 1, "s": 4096}]
    servers[1].shutdown()
    servers[1].server_close()
    resumed = run()
    assert [r.attempt for r in first.reducers] == [r.attempt for r in resumed.reducers]


@pytest.mark.parametrize("failure", ["unavailable globalization", "incorrect result"])
def test_worker_requires_real_native_grouping_before_binding(
    reducer_services: ServiceFactory, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, failure: str
) -> None:
    bound = []

    def bad_native(
        command: Sequence[str],
        request: dict[str, Any],
        stage: Path,
        lease: Path,
        check: Callable[[], None],
        timeout: float,
        output_limit: int,
    ) -> None:
        assert request["plan"]["op"] == "aggregate" and request["plan"]["keys"] == ["region"]
        with pa.ipc.open_stream(request["sources"]["input"]) as source:
            assert source.schema.field("amount").type == pa.decimal128(28, 7)
            assert source.read_all().column("region")[0].as_py() == "東京 / été"
        if failure == "unavailable globalization":
            raise JobError("host_failed", "Injected unavailable ICU globalization library")
        wrong = pa.table({"region": ["x", None], "total": [123, None], "n": [2, 1]})
        with pa.ipc.new_stream(str(stage / "result.arrows"), wrong.schema) as writer:
            writer.write_table(wrong)

    monkeypatch.setattr(remote.jobs, "_execute", bad_native)
    monkeypatch.setattr(remote.ReducerServer, "server_bind", lambda self: bound.append(True))
    with pytest.raises(JobError, match="startup probe failed") as rejected:
        reducer_services()
    assert rejected.value.code == "worker_startup"
    assert not bound and not list(tmp_path.rglob(".attempt-*"))
