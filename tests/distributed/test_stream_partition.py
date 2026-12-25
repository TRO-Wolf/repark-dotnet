from __future__ import annotations

import json
import struct
import subprocess
import sys
from collections.abc import Iterator
from threading import Event

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, _transport
from repark_dotnet._partition import execute_partition
from repark_dotnet._stream_partition import stream_partition


def test_output_arrives_before_input_partition_is_complete() -> None:
    schema = pa.schema([("x", pa.int64())])
    first = pa.record_batch([[1, 2, 3]], schema=schema)
    released = Event()

    def packets() -> Iterator[pa.RecordBatch]:
        yield first
        assert released.wait(timeout=3), "duplex result waited for the entire input"
        yield first

    try:
        with stream_partition("SELECT x + 1 AS next FROM input", schema, packets(), timeout_ms=5000) as result:
            assert result.schema.names == ["next"]
            assert next(result).to_pylist() == [{"next": x} for x in (2, 3, 4)]
            released.set()
            assert [batch.to_pylist() for batch in result] == [[{"next": x} for x in (2, 3, 4)]]
    finally:
        released.set()


def test_pipe_transfers_partition_larger_than_staging_quota() -> None:
    batch = pa.record_batch({"s": ["v" * 65536]})
    cap = pa.ipc.get_record_batch_size(batch) + 1024
    batches = [batch] * 8
    sql = "SELECT * FROM input"
    with pytest.raises(QueryError, match="staging"):
        with execute_partition(sql, batch.schema, batches, max_stage_bytes=cap, timeout_ms=3000):
            pytest.fail("Input must exceed the staging budget")
    with stream_partition(sql, batch.schema, batches, timeout_ms=5000, max_batch_bytes=cap) as result:
        assert list(result) == batches


def test_empty_partition_has_schema_and_verified_end() -> None:
    schema = pa.schema([pa.field("x", pa.int32(), nullable=False)])
    with stream_partition("SELECT x + 1 AS result FROM input", schema, [], timeout_ms=5000) as result:
        assert result.schema == pa.schema([pa.field("result", pa.int32(), nullable=False)])
        assert list(result) == []


def test_per_batch_quota_and_producer_error_abort_native_process() -> None:
    schema = pa.schema([("s", pa.string())])
    batch = pa.record_batch([["x" * 65536]], schema=schema)
    with pytest.raises(QueryError) as failure:
        with stream_partition("SELECT * FROM input", schema, [batch], timeout_ms=5000, max_batch_bytes=512) as result:
            list(result)
    assert failure.value.code == "resource_limit"

    def broken_input() -> Iterator[pa.RecordBatch]:
        yield batch
        raise ValueError("broken input iterator")

    with pytest.raises(ValueError, match="broken input iterator"):
        with stream_partition("SELECT * FROM input", schema, broken_input(), timeout_ms=5000) as result:
            list(result)


def test_native_diagnostics_have_query_identity() -> None:
    schema = pa.schema([("s", pa.string())])
    batch = pa.record_batch([["invalid"]], schema=schema)
    with pytest.raises(QueryError) as failure:
        with stream_partition("SELECT CAST(s AS INT) FROM input", schema, [batch], timeout_ms=5000) as result:
            query_id = result.query_id
            list(result)
    assert failure.value.code == "invalid_query"
    assert failure.value.query_id == query_id


def test_early_exit_reaps_host_with_blocked_pipes() -> None:
    batch = pa.record_batch({"s": ["x" * 262144]})

    def packets() -> Iterator[pa.RecordBatch]:
        while True:
            yield batch

    with stream_partition("SELECT * FROM input", batch.schema, packets(), timeout_ms=5000) as result:
        assert next(result) == batch
        process = result._process
    assert process.poll() is not None
    assert result._producer is not None and not result._producer.is_alive()
    assert not result._diagnostics.is_alive()


def test_deadline_aborts_a_blocked_read_before_first_input_batch() -> None:
    stopped = Event()
    schema = pa.schema([("x", pa.int32())])

    def packets() -> Iterator[pa.RecordBatch]:
        stopped.wait(timeout=5)
        yield pa.record_batch([[1]], schema=schema)

    try:
        with pytest.raises(QueryError) as failure:
            with stream_partition("SELECT * FROM input", schema, packets(), timeout_ms=700) as result:
                process = result._process
                next(result)
        assert failure.value.code == "deadline_exceeded"
        assert process.poll() is not None
    finally:
        stopped.set()


@pytest.mark.parametrize("incomplete", [b"", b"\xff\xff\xff\xff\x00\x00\x00\x00tail"])
def test_native_requires_explicit_input_end_and_no_trailing_bytes(incomplete: bool) -> None:
    schema = pa.schema([("x", pa.int64())])
    request = json.dumps({"version": 3, "action": "executePartitionStream", "sql": "SELECT * FROM input"}).encode()
    result = subprocess.run(
        [*_transport._host_command(), "--stream-partition"],
        input=struct.pack("<I", len(request)) + request + schema.serialize().to_pybytes() + incomplete,
        capture_output=True,
        timeout=5,
        check=False,
    )
    assert result.returncode == 1
    assert "Missing Arrow input end marker or trailing input bytes." in json.loads(result.stderr)["message"]


@pytest.mark.parametrize(
    ("tail", "failure_code"),
    [
        ("", "invalid_response"),
        ("ffffffff0000000074", "invalid_response"),
        ("crash", "host_failed"),
    ],
)
def test_output_end_and_worker_exit_are_verified(
    monkeypatch: pytest.MonkeyPatch, tail: bytes, failure_code: str
) -> None:
    code = """
import sys
if sys.argv[-1] == "--identity":
    print('{"protocol":3,"capabilities":["executePartitionStream"]}')
    sys.exit()
sys.stdin.buffer.read()
if sys.argv[1] == "crash":
    sys.exit(10)
sys.stdout.buffer.write(bytes.fromhex(sys.argv[2] + sys.argv[1]))
"""
    schema = pa.schema([("x", pa.int64())])
    monkeypatch.setattr(
        _transport, "_host_command", lambda: [sys.executable, "-c", code, tail, schema.serialize().hex()]
    )
    with pytest.raises(QueryError) as failure:
        with stream_partition("SELECT * FROM input", schema, [], timeout_ms=5000) as result:
            list(result)
    assert failure.value.code == failure_code


def test_streaming_fails_before_input_when_capability_is_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    code = "import json; print(json.dumps(dict(protocol=3)))"
    monkeypatch.setattr(_transport, "_host_command", lambda: [sys.executable, "-c", code])
    schema = pa.schema([("x", pa.int64())])

    def packets() -> Iterator[pa.RecordBatch]:
        pytest.fail("host capability must be checked before reading input")
        yield

    with pytest.raises(QueryError) as failure:
        with stream_partition("SELECT * FROM input", schema, packets(), timeout_ms=5000):
            pytest.fail("Host did not advertise support for duplex execution")
    assert failure.value.code == "unsupported_host"
