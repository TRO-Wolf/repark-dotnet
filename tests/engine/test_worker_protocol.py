"""Raw CLI worker tests; deliberately independent of Python's worker transport."""

from __future__ import annotations

import json
import struct
import subprocess
from io import BytesIO
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from repark_dotnet import _transport

MAX_FRAME = 65536
MAX_REQUEST = 4 * 1024 * 1024
EOS = bytes.fromhex("ffffffff00000000")


def _request(action: str, **fields: Any) -> dict[str, Any]:
    return {"version": 3, "action": action, "queryId": str(uuid4()), **fields}


def _frame(payload: bytes) -> bytes:
    return struct.pack("<i", len(payload)) + payload


def _encode(request: dict[str, Any]) -> bytes:
    return _frame(json.dumps(request).encode())


def _read_response(source: BytesIO, query_id: str) -> tuple[bytes, dict[str, Any] | None, list[int]]:
    data: list[bytes] = []
    sizes: list[int] = []
    while True:
        length = struct.unpack("<i", source.read(4))[0]
        assert -MAX_FRAME <= length <= MAX_FRAME
        if length == 0:
            assert source.read(36).decode("ascii") == str(UUID(query_id))
            return b"".join(data), None, sizes
        chunk = source.read(abs(length))
        assert len(chunk) == abs(length)
        if length < 0:
            error = json.loads(chunk)
            assert error["queryId"] == str(UUID(query_id))
            assert isinstance(error["message"], str)
            return b"".join(data), error, sizes
        data.append(chunk)
        sizes.append(length)


def _run(input_data: bytes) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [*_transport._host_command(), "--worker"],
        input=input_data,
        capture_output=True,
        timeout=15,
        check=False,
    )


def _write_source(path: Path, batches: list[pa.RecordBatch]) -> dict[str, str]:
    with pa.ipc.new_stream(str(path), batches[0].schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
    return {"t": str(path)}


def _assert_arrow(data: bytes, expected: pa.Table) -> None:
    assert data.endswith(EOS)
    source = pa.BufferReader(data)
    with pa.ipc.open_stream(source) as reader:
        assert reader.read_all().equals(expected)
    assert source.tell() == len(data)


def test_worker_identity_and_idle_eof() -> None:
    result = subprocess.run([*_transport._host_command(), "--identity"], capture_output=True, timeout=10, check=True)
    identity = json.loads(result.stdout)
    assert identity["protocol"] == 3
    assert "worker" in identity["capabilities"]
    idle = _run(b"")
    assert idle.returncode == 0 and idle.stdout == idle.stderr == b""


def test_worker_reuses_process_for_all_supported_actions(tmp_path: Path) -> None:
    batches = [pa.record_batch({"s": [str(i), "a" * 150000]}) for i in range(4)]
    table = pa.Table.from_batches(batches)
    sources = _write_source(tmp_path / "source.arrow", batches)
    select = {"sources": sources, "sql": "SELECT * FROM t"}
    requests = [
        _request("execute", **select, queryId=str(uuid4()).upper()),
        _request("analyze", **select),
        _request("execute", sources=sources, sql="SELECT * FROM t LIMIT 0"),
        _request("explain", **select),
        _request("profile", **select),
        _request("parseSql", sql="SELECT s FROM t"),
        _request("profile", **select),
    ]
    result = _run(b"".join(map(_encode, requests)))
    assert result.returncode == 0 and result.stderr == b""
    stream = BytesIO(result.stdout)
    responses = [_read_response(stream, request["queryId"]) for request in requests]
    assert stream.read() == b""
    assert all(error is None for _, error, _ in responses)
    _assert_arrow(responses[0][0], table)
    assert MAX_FRAME in responses[0][2]
    _assert_arrow(responses[1][0], table.slice(0, 0))
    _assert_arrow(responses[2][0], table.slice(0, 0))
    assert responses[3][0].decode().startswith("Local Arrow execution")
    assert json.loads(responses[5][0])["op"] == "project"
    first, last = (json.loads(responses[i][0]) for i in (4, 6))
    assert first["workerPid"] == last["workerPid"] > 0
    assert first["hostPeakWorkingSetScope"] == last["hostPeakWorkingSetScope"] == "process_lifetime"
    assert first["outputRows"] == last["outputRows"] == table.num_rows
    assert first["queryId"] == requests[4]["queryId"]
    assert first["currentMemoryBytes"] == last["currentMemoryBytes"] == 0


def test_worker_coalesces_small_arrow_writes_without_delaying_batches(tmp_path: Path) -> None:
    # Each tiny batch is one frame; the schema and EOS each have their own frame.
    batches = [pa.record_batch({"i": [i], "s": [str(i)]}) for i in range(500)]
    sources = _write_source(tmp_path / "source.arrow", batches)
    request = _request("execute", sources=sources, sql="SELECT * FROM t", options={"batchSize": 1})
    result = _run(_encode(request))
    assert result.returncode == 0 and result.stderr == b""
    data, error, sizes = _read_response(BytesIO(result.stdout), request["queryId"])
    assert error is None
    _assert_arrow(data, pa.Table.from_batches(batches))
    assert len(sizes) == len(batches) + 2
    assert sizes[-1] == len(EOS)


def test_worker_partial_error_is_terminal_and_state_is_reset(tmp_path: Path) -> None:
    good = pa.record_batch({"s": ["1", "2"]})
    bad = pa.record_batch({"s": ["invalid"]})
    sources = _write_source(tmp_path / "source.arrow", [good, bad])
    request = _request("execute", sources=sources, sql="SELECT CAST(s AS INT) AS n FROM t")
    following = _request("profile", sources=sources, sql="SELECT * FROM t")
    result = _run(_encode(request) + _encode(following))
    assert result.returncode == 0 and result.stderr == b""
    stream = BytesIO(result.stdout)
    data, error, sizes = _read_response(stream, request["queryId"])
    assert len(sizes) >= 2  # Schema and first batch were sent before the failed second batch.
    with pa.ipc.open_stream(data) as reader:
        assert reader.read_next_batch().to_pylist() == [{"n": 1}, {"n": 2}]
    assert error and error["code"] == "invalid_query"
    payload, error, _ = _read_response(stream, following["queryId"])
    assert error is None
    metrics = json.loads(payload)
    assert metrics["outputRows"] == 3 and metrics["currentMemoryBytes"] == 0
    assert stream.read() == b""


@pytest.mark.parametrize(
    "data",
    [
        struct.pack("<i", 0),
        struct.pack("<i", -1),
        struct.pack("<i", -(2**31)),
        struct.pack("<i", MAX_REQUEST + 1),
        b"\x12\x00",
        struct.pack("<i", 100) + b"{}",
        _frame(b"{"),
        _frame(b"[]"),
        _frame(b'{"version":3,"action":"parseSql","sql":"SELECT s FROM t"}'),
        _encode(_request("parseSql", queryId="not a uuid", sql="SELECT s FROM t")),
        _encode(_request("parseSql", queryId=None, sql="SELECT s FROM t")),
    ],
)
def test_worker_invalid_frame_or_id_is_fatal(data: bytes) -> None:
    result = _run(data)
    assert result.returncode == 1 and result.stderr == b""
    stream = BytesIO(result.stdout)
    payload, error, sizes = _read_response(stream, str(UUID(int=0)))
    assert payload == b"" and not sizes and error and error["code"] == "invalid_query"
    assert stream.read() == b""


def test_worker_typed_errors_are_recoverable_and_bounded(tmp_path: Path) -> None:
    requests = [
        _request("parseSql", version=2, sql="SELECT s FROM t"),
        _request("executePartitionStream"),
        _request("parseSql", sql="SELECT s FROM t", options={"timeoutMilliseconds": 0}),
        _request("execute", sql="SELECT * FROM t", sources={"t": str(tmp_path / "missing.arrow")}),
        _request("unrecognized" + "Ω" * (MAX_FRAME * 2)),
        _request("parseSql", sql="SELECT s FROM t"),
    ]
    result = _run(b"".join(map(_encode, requests)))
    assert result.returncode == 0 and result.stderr == b""
    stream = BytesIO(result.stdout)
    for request, code in zip(
        requests[:-1], ["invalid_query", "invalid_query", "invalid_query", "io_error", "invalid_query"]
    ):
        payload, error, sizes = _read_response(stream, request["queryId"])
        assert payload == b"" and not sizes and error and error["code"] == code
    payload, error, _ = _read_response(stream, requests[-1]["queryId"])
    assert error is None and json.loads(payload)["op"] == "project"
    assert stream.read() == b""


def test_worker_query_deadline_does_not_poison_next_query(tmp_path: Path) -> None:
    # The tiny timeout is deliberately dwarfed by parsing, binding and streaming.
    batches = [pa.record_batch({"i": list(range(10000))})]
    sources = _write_source(tmp_path / "source.arrow", batches)
    expired = _request(
        "execute", sources=sources, sql="SELECT i + 1 FROM t", options={"timeoutMilliseconds": 1, "batchSize": 1}
    )
    following = _request("parseSql", sql="SELECT s FROM t")
    result = _run(_encode(expired) + _encode(following))
    assert result.returncode == 0 and result.stderr == b""
    stream = BytesIO(result.stdout)
    _, error, _ = _read_response(stream, expired["queryId"])
    assert error and error["code"] == "deadline_exceeded"
    payload, error, _ = _read_response(stream, following["queryId"])
    assert error is None and json.loads(payload)["op"] == "project"
    assert stream.read() == b""


def test_worker_exits_on_broken_output() -> None:
    with subprocess.Popen(
        [*_transport._host_command(), "--worker"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    ) as process:
        assert process.stdin is not None and process.stdout is not None
        process.stdout.close()
        try:
            process.stdin.write(_encode(_request("parseSql", sql="SELECT s FROM t")))
            process.stdin.flush()
            assert process.wait(timeout=5) == 0
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()


def test_worker_request_options_and_sources_are_not_retained(tmp_path: Path) -> None:
    batches = [pa.record_batch({"k": [1, 2, 3], "v": [2**63 - 1, 1, 0]})]
    sources = _write_source(tmp_path / "source.arrow", batches)
    requests = [
        _request("execute", sources=sources, sql="SELECT * FROM t ORDER BY k", options={"maxStateRows": 1}),
        _request("execute", sources=sources, sql="SELECT SUM(v) FROM t"),
        _request("analyze", sources={}, sql="SELECT * FROM t"),
        _request("execute", sources=sources, sql="SELECT * FROM t ORDER BY k"),
    ]
    result = _run(b"".join(map(_encode, requests)))
    assert result.returncode == 0 and result.stderr == b""
    stream = BytesIO(result.stdout)
    for request, code in zip(requests[:-1], ["resource_limit", "numeric_overflow", "invalid_query"]):
        _, error, _ = _read_response(stream, request["queryId"])
        assert error and error["code"] == code
    payload, error, _ = _read_response(stream, requests[-1]["queryId"])
    assert error is None
    _assert_arrow(payload, pa.Table.from_batches(batches))
    assert stream.read() == b""


def test_worker_does_not_resynchronize_after_malformed_frame() -> None:
    result = _run(_frame(b"{") + _encode(_request("parseSql", sql="SELECT s FROM t")))
    assert result.returncode == 1 and result.stderr == b""
    stream = BytesIO(result.stdout)
    payload, error, sizes = _read_response(stream, str(UUID(int=0)))
    assert payload == b"" and not sizes and error and error["code"] == "invalid_query"
    assert stream.read() == b""
