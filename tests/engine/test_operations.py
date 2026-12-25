from __future__ import annotations

import logging
import sys
from pathlib import Path
from uuid import UUID

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session, _transport


@pytest.mark.parametrize("value", [0, -1, True, float("nan"), float("inf"), 2147484])
def test_deadline_configuration(value: int | float) -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        Session(timeout_seconds=value)


@pytest.mark.parametrize("action", ["execute", "explain", "profile"])
def test_deadline_reaps_nonresponding_host(
    action: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(
        _transport, "_host_command", lambda: [sys.executable, "-c", "import sys,time; sys.stdin.read(); time.sleep(60)"]
    )
    caplog.set_level(logging.INFO, logger="repark_dotnet.query")
    with Session(timeout_seconds=0.15, spill_directory=tmp_path) as session:
        frame = session.createDataFrame({"secret_account": [91173]})
        with pytest.raises(QueryError) as raised:
            {"execute": frame.collect, "explain": frame.explain, "profile": frame.profile}[action]()
        assert raised.value.code == "deadline_exceeded"
        (record,) = [r for r in caplog.records if r.name == "repark_dotnet.query"]
        assert UUID(raised.value.query_id) == UUID(vars(record)["query_id"])
        assert (vars(record)["query_action"], vars(record)["query_status"]) == (action, "deadline_exceeded")
        assert 0 < vars(record)["elapsed_ms"] < 10000
        assert "secret_account" not in str(record.__dict__) and "91173" not in record.getMessage()
    assert list(tmp_path.iterdir()) == []


def test_deadline_after_arrow_eos_preserves_sink(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Replay valid pre-encoded IPC without importing PyArrow in the child.
    stream = pa.BufferOutputStream()
    table = pa.table({"id": [7]})
    with pa.ipc.new_stream(stream, table.schema) as writer:
        writer.write_table(table)
    ipc = tmp_path / "data.ipc"
    ipc.write_bytes(stream.getvalue().to_pybytes())
    child = "import sys,time; sys.stdin.read(); sys.stdout.buffer.write(open(sys.argv[1],'rb').read()); sys.stdout.flush(); time.sleep(60)"
    monkeypatch.setattr(_transport, "_host_command", lambda: [sys.executable, "-c", child, str(ipc)])
    target = tmp_path / "target.arrow"
    target.write_bytes(b"previous version")
    with Session(timeout_seconds=0.5, spill_directory=tmp_path) as session:
        frame = session.createDataFrame(table)
        with frame.iter_batches() as batches:
            assert next(batches).to_pylist() == [{"id": 7}]
            with pytest.raises(QueryError) as raised:
                next(batches)
            assert raised.value.code == "deadline_exceeded"
            assert raised.value.query_id == batches.query_id
            assert batches._process is not None and batches._process.poll() is not None
        with pytest.raises(QueryError) as raised:
            frame.write.mode("overwrite").arrow(target)
        assert raised.value.code == "deadline_exceeded"
    assert target.read_bytes() == b"previous version"
    assert set(tmp_path.iterdir()) == {target, ipc}


def test_correlation_real_host(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="repark_dotnet.query")
    with Session() as session:
        frame = session.createDataFrame({"id": [1, 2]})
        profile = frame.profile()
        assert profile["cpuMilliseconds"] >= 0
        assert profile["hostPeakWorkingSetBytes"] > 0
        with pytest.raises(QueryError) as raised:
            frame.select("missing").collect()
    reports = [r for r in caplog.records if r.name == "repark_dotnet.query"]
    assert [(vars(r)["query_id"], vars(r)["query_status"]) for r in reports] == [
        (profile["queryId"], "ok"),
        (raised.value.query_id, "invalid_query"),
    ]
    assert len({UUID(vars(r)["query_id"]) for r in reports}) == 2


@pytest.mark.parametrize("damage", ["omit_end", "append_bytes"])
def test_successful_exit_requires_one_complete_arrow_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, damage: str
) -> None:
    table = pa.table({"x": [1, 2, 3]})
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, table.schema) as writer:
        writer.write_table(table)
    raw = output.getvalue().to_pybytes()
    assert raw[-8:] == bytes.fromhex("ffffffff00000000")
    response = tmp_path / "response.arrows"
    response.write_bytes(raw[:-8] if damage == "omit_end" else raw + b"unexpected")
    child = "import sys; sys.stdin.read(); sys.stdout.buffer.write(open(sys.argv[1],'rb').read())"
    monkeypatch.setattr(_transport, "_host_command", lambda: [sys.executable, "-c", child, str(response)])
    target = tmp_path / "existing.arrow"
    target.write_bytes(b"previous results")
    with Session() as session:
        with pytest.raises(QueryError) as raised:
            session.createDataFrame(table).write.mode("overwrite").arrow(target)
    assert raised.value.code == "invalid_response"
    assert target.read_bytes() == b"previous results"


@pytest.mark.parametrize("fmt", ["arrow", "parquet"])
def test_file_sync_failure_preserves_previous_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str) -> None:
    import os

    target = tmp_path / "target"
    target.write_bytes(b"previous")
    with Session() as session:
        writer = session.createDataFrame({"x": [7]}).write.mode("overwrite")

        def failed_sync(_: object) -> None:
            raise OSError("storage sync failed")

        monkeypatch.setattr(os, "fsync", failed_sync)
        with pytest.raises(OSError, match="storage sync failed"):
            getattr(writer, fmt)(target)
    assert target.read_bytes() == b"previous"
    assert list(tmp_path.iterdir()) == [target]
