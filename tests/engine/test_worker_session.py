"""End-to-end checks for process ownership, response framing and failure atomicity."""

from __future__ import annotations

import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import monotonic, sleep

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session, _transport
from repark_dotnet.spark.sql import SparkSession


def test_reuse_correlates_each_action_and_rebinds_sources(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = tmp_path / "changing.parquet"
    caplog.set_level(logging.INFO, logger="repark_dotnet.query")
    with Session() as s:
        pq.write_table(pa.table({"v": [1, 2, 3]}), path)
        frame = s.read.parquet(path)
        with frame.iter_batches() as stream:
            proc = stream._process
            assert proc is not None and [b.num_rows for b in stream] == [3]
        assert proc.poll() is None
        assert "parquet" in frame.explain()
        before = frame.profile()
        assert before["workerPid"] == proc.pid and before["outputRows"] == 3
        pq.write_table(pa.table({"v": [7]}), path)
        assert frame.collect() == [{"v": 7}]
        with pytest.raises(QueryError) as err:
            frame.select("missing").collect()
        assert err.value.code == "invalid_query"
        after = frame.profile()
        assert after["workerPid"] == proc.pid and after["outputRows"] == 1
        assert before["queryId"] != after["queryId"]
        assert before["parquetRowGroupsRead"] == after["parquetRowGroupsRead"] == 1
        assert after["currentMemoryBytes"] == after["currentSpillBytes"] == 0
    assert proc.poll() == 0
    records = [vars(r) for r in caplog.records if r.name == "repark_dotnet.query"]
    assert len({r["query_id"] for r in records}) == len(records) == 6
    assert [r["query_status"] for r in records] == ["ok", "ok", "ok", "ok", "invalid_query", "ok"]


def test_one_shot_and_automatic_external_host_modes(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(TypeError, match="reuse_worker"):
        Session(reuse_worker=1)  # type: ignore[arg-type]
    command = _transport._host_command()
    for mode in (False, None):
        if mode is None:
            monkeypatch.setenv("REPARK_CLI", command[-1])
        with Session(reuse_worker=mode) as s:
            with s.createDataFrame({"x": [2]}).iter_batches() as stream:
                assert [b.num_rows for b in stream] == [1]
            assert stream._process is not None and stream._process.poll() == 0


def test_overlapping_results_and_session_isolation() -> None:
    with Session(batch_size=2) as s, Session() as other:
        df = s.createDataFrame({"x": list(range(8))})
        with df.iter_batches() as first:
            original = first._process
            assert original is not None
            assert next(first).column(0).to_pylist() == [0, 1]
            with df.iter_batches() as second:
                assert [v for b in second for v in b.column(0).to_pylist()] == list(range(8))
                assert second._process is not original
            assert second._process is not None and second._process.poll() == 0
            assert other.createDataFrame({"y": [1]}).profile()["workerPid"] != original.pid
            assert [v for b in first for v in b.column(0).to_pylist()] == list(range(2, 8))
        assert df.profile()["workerPid"] == original.pid
        original.kill()
        original.wait()
        assert df.profile()["workerPid"] != original.pid


def test_early_close_discards_worker_and_action_directory(tmp_path: Path) -> None:
    with Session(batch_size=5, spill_directory=tmp_path) as s:
        frame = s.createDataFrame({"payload": ["a" * 131072] * 40})
        with frame.iter_batches() as stream:
            assert next(stream).column(0)[0].as_py() == "a" * 131072
            proc = stream._process
        assert proc is not None and proc.poll() is not None
        assert not list(tmp_path.iterdir())
        assert frame.profile()["workerPid"] != proc.pid
        with frame.iter_batches() as stream:
            assert sum(b.num_rows for b in stream) == 40
        assert not list(tmp_path.iterdir())


def test_spark_analysis_shares_the_worker_with_execution() -> None:
    with SparkSession.builder.create() as spark:
        df = spark.createDataFrame([(1,), (2,)], "id INT").select("id")
        assert df.columns == ["id"]
        worker = spark._session._worker
        assert worker is not None
        proc = worker._process
        assert proc is not None and proc.poll() is None
        assert df.collect() == [(1,), (2,)]
        assert proc.poll() is None
    assert proc.poll() is not None


def fake_worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mode: str) -> None:
    sink = pa.BufferOutputStream()
    table = pa.table({"v": [41]})
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    response = tmp_path / "raw.ipc"
    response.write_bytes(sink.getvalue().to_pybytes())
    child = """
import json, pathlib, struct, sys, time
mode, path = sys.argv[1:3]
read = sys.stdin.buffer.read
out = sys.stdout.buffer
header = struct.Struct("<i")
request = json.loads(read(header.unpack(read(4))[0]))
qid = request['queryId']
pathlib.Path(path + '.ids').open('a').write(qid + '\\n')
if mode == 'blocked':
    time.sleep(60)
data = pathlib.Path(path).read_bytes()
if mode == 'no_eos': data = data[:-8]
if mode == 'trailing': data += b'x'
if mode == 'oversize':
    out.write(header.pack(65537))
else:
    for i in range(0, len(data), 7):
        chunk = data[i:i+7]
        out.write(header.pack(len(chunk)) + chunk)
    out.flush()
    if mode == 'late':
        time.sleep(60)
    elif mode == 'crash':
        sys.exit(17)
    elif mode == 'failed':
        msg = json.dumps({'queryId': qid, 'code': 'io_error', 'message': 'late failure'}).encode()
        out.write(header.pack(-len(msg)) + msg)
    else:
        out.write(header.pack(0) + (qid.encode() if mode != 'wrong_id' else b'0' * 36))
out.flush()
sys.stdin.buffer.read()
"""
    monkeypatch.setattr(_transport, "_host_command", lambda: [sys.executable, "-c", child, mode, str(response)])


@pytest.mark.parametrize(
    "mode, code",
    [
        ("no_eos", "invalid_response"),
        ("trailing", "invalid_response"),
        ("wrong_id", "invalid_response"),
        ("oversize", "invalid_response"),
        ("crash", "host_failed"),
        ("failed", "io_error"),
        ("late", "deadline_exceeded"),
    ],
)
def test_partial_worker_result_never_publishes_or_replays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str, code: str
) -> None:
    fake_worker(monkeypatch, tmp_path, mode)
    target = tmp_path / "output.arrow"
    target.write_bytes(b"previous")
    with Session(reuse_worker=True, timeout_seconds=1.5) as s:
        with pytest.raises(QueryError) as error:
            s.createDataFrame({"v": [1]}).write.mode("overwrite").arrow(target)
        assert error.value.code == code
        assert (tmp_path / "raw.ipc.ids").read_text().splitlines() == [error.value.query_id]
        assert target.read_bytes() == b"previous"
        if mode != "failed":
            assert s._worker is not None and s._worker._process is None


def test_close_interrupts_a_blocked_schema_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_worker(monkeypatch, tmp_path, "blocked")
    with Session(reuse_worker=True, timeout_seconds=10) as s, ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(s.createDataFrame({"v": [1]}).collect)
        limit = monotonic() + 5
        while not (tmp_path / "raw.ipc.ids").exists():
            assert monotonic() < limit
            sleep(0.01)
        s.close()
        with pytest.raises(QueryError) as error:
            pending.result(timeout=2)
        assert error.value.code == "host_failed"


def test_worker_timeout_then_fresh_action(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with Session(reuse_worker=True, timeout_seconds=1.5, spill_directory=tmp_path) as s:
        frame = s.createDataFrame({"v": [1]})
        with monkeypatch.context() as patch:
            fake_worker(patch, tmp_path, "blocked")
            with pytest.raises(QueryError) as err:
                frame.profile()
            assert err.value.code == "deadline_exceeded"
        assert not list(tmp_path.glob("repark-action-*"))
        assert frame.collect() == [{"v": 1}]


def test_worker_midstream_loss_restarts_only_on_next_action() -> None:
    with Session(batch_size=1) as s:
        frame = s.createDataFrame({"v": ["z" * 131072] * 8})
        with frame.iter_batches() as stream:
            proc = stream._process
            assert proc is not None
            assert next(stream).num_rows == 1
            proc.kill()
            proc.wait()
            with pytest.raises(QueryError) as err:
                list(stream)
            assert err.value.code == "host_failed"
            assert err.value.query_id == stream.query_id
        assert frame.count() == 8


def test_worker_recovers_after_numeric_error_and_expired_previous_timer() -> None:
    with Session(batch_size=1, timeout_seconds=5) as s:
        frame = s.createDataFrame({"v": [0, 2**63 - 1]})
        pid = frame.profile()["workerPid"]
        with pytest.raises(QueryError) as err:
            frame.select((frame["v"] + 1).alias("result")).collect()
        assert err.value.code == "numeric_overflow"
        assert frame.profile()["workerPid"] == pid
        # The previous timer must never expire during a later action.
        s._options["timeoutMilliseconds"] = 150
        assert frame.profile()["workerPid"] == pid
        s._options["timeoutMilliseconds"] = 5000
        with frame.iter_batches() as stream:
            sleep(0.25)
            assert sum(b.num_rows for b in stream) == 2
        assert frame.profile()["workerPid"] == pid


@pytest.mark.parametrize("batch_size", [512, 8192, 65536])
def test_worker_result_buffers_outlive_following_queries_and_close(batch_size: int) -> None:
    expected = pa.table({"n": range(12001), "s": ["arrow" * 11, None, "x" * 65537] + ["z" * 23] * 11998})
    with Session(batch_size=batch_size) as s:
        frame = s.createDataFrame(expected)
        first = frame.toArrow()
        assert frame.select("n").toArrow().equals(expected.select(["n"]))
        assert frame.count() == expected.num_rows
    assert first.equals(expected)
