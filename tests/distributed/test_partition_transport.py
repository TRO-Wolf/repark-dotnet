from __future__ import annotations

import json
import sys
from collections.abc import Iterator
from pathlib import Path
from time import monotonic

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, _transport
from repark_dotnet._partition import analyze_partition, analyze_partition_columns, execute_partition
from repark_dotnet._staging import write_arrow_stage


@pytest.mark.parametrize("empty", [False, True])
def test_exact_ipc_cap_includes_schema_and_eos(tmp_path: Path, empty: bool) -> None:
    schema = pa.schema([pa.field("id", pa.int16(), nullable=False)])
    batches = [] if empty else [pa.record_batch([[7, 9]], schema=schema)]
    stage = tmp_path / "input.arrows"
    expected = write_arrow_stage(stage, schema, iter(batches))
    assert expected == stage.stat().st_size
    assert stage.read_bytes()[-8:] == bytes.fromhex("ffffffff00000000")
    stage.unlink()
    with pytest.raises(QueryError) as failure:
        write_arrow_stage(stage, schema, iter(batches), max_bytes=expected - 1)
    assert failure.value.code == "resource_limit"
    assert not stage.exists()
    assert write_arrow_stage(stage, schema, iter(batches), max_bytes=expected) == expected
    with pa.ipc.open_stream(stage) as stream:
        assert stream.schema == schema
        assert list(stream) == batches


def test_stage_checks_schema_and_deadline_and_preserves_existing_file(tmp_path: Path) -> None:
    schema = pa.schema([("id", pa.int16())])
    stage = tmp_path / "input.arrows"
    stage.write_bytes(b"existing")
    with pytest.raises(FileExistsError):
        write_arrow_stage(stage, schema, [])
    assert stage.read_bytes() == b"existing"
    stage.unlink()
    with pytest.raises(ValueError, match="batch schema"):
        write_arrow_stage(stage, schema, [pa.record_batch({"other": [1]})])
    assert not stage.exists()
    with pytest.raises(QueryError) as failure:
        write_arrow_stage(stage, schema, [], deadline=monotonic() - 1)
    assert failure.value.code == "deadline_exceeded"
    assert not stage.exists()


def test_partition_requests_and_stage_lifetime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    schema = pa.schema([("id", pa.int32())])
    batch = pa.record_batch([[42]], schema=schema)
    reply = tmp_path / "schema.arrows"
    write_arrow_stage(reply, schema, [])
    log = tmp_path / "request.json"
    child = """
import json, pathlib, sys
request = json.load(sys.stdin)
pathlib.Path(sys.argv[1]).write_text(json.dumps(request))
path = sys.argv[2] if request['action'] == 'analyzePartition' else request['sources']['input']
sys.stdout.buffer.write(pathlib.Path(path).read_bytes())
"""
    monkeypatch.setattr(_transport, "_host_command", lambda: [sys.executable, "-c", child, str(log), str(reply)])
    sql = "SELECT id FROM input"
    assert analyze_partition(sql, schema, timeout_ms=3000) == schema
    request = json.loads(log.read_text())
    assert (request["version"], request["action"], request["sql"]) == (3, "analyzePartition", sql)
    from base64 import b64decode

    assert pa.ipc.read_schema(pa.BufferReader(b64decode(request["inputSchema"]))) == schema
    for packets in ([batch], []):
        with execute_partition(sql, schema, iter(packets), max_stage_bytes=1000, timeout_ms=3000) as (stream, size):
            request = json.loads(log.read_text())
            assert (request["action"], request["sql"]) == ("executePartition", sql)
            path = Path(request["sources"]["input"])
            assert path.stat().st_size == size
            assert stream.schema == schema
            assert list(stream) == packets
        assert not path.parent.exists()


def test_stage_deadline_prevents_native_start(monkeypatch: pytest.MonkeyPatch) -> None:
    schema = pa.schema([("id", pa.int32())])

    def batches() -> Iterator[pa.RecordBatch]:
        from time import sleep

        sleep(0.03)
        yield pa.record_batch([[7]], schema=schema)

    def unexpected_host() -> None:
        pytest.fail("The host should never start for an expired stage")

    monkeypatch.setattr(_transport, "_host_command", unexpected_host)
    with pytest.raises(QueryError) as failure:
        with execute_partition("SELECT * FROM input", schema, batches(), max_stage_bytes=1000, timeout_ms=10):
            pytest.fail("Staging should have failed")
    assert failure.value.code == "deadline_exceeded"


def test_native_analysis_returns_ordinals_and_preserves_schema_metadata() -> None:
    metadata = {b"repark.partition.required_ordinals": b"user-value", b"owner": b"fixture"}
    schema = pa.schema([("id", pa.int64()), ("unused", pa.string()), ("flag", pa.bool_())], metadata=metadata)
    result, ordinals = analyze_partition_columns("SELECT id AS selected FROM input WHERE flag", schema, timeout_ms=5000)
    assert result == pa.schema([("selected", pa.int64())])
    assert ordinals == (0, 2)
    result, ordinals = analyze_partition_columns("SELECT * FROM input", schema, timeout_ms=5000)
    assert result.equals(schema, check_metadata=True)
    assert ordinals == (0, 1, 2)
    assert analyze_partition_columns("SELECT 1 AS constant FROM input", schema, timeout_ms=5000)[1] == ()
