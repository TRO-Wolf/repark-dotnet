"""Cross-layer checks for native Parquet, query budgets and external sort."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet._transport import _host_command


def test_parquet_projection_filter_and_sort_share_one_execution_budget(tmp_path: Path) -> None:
    source = tmp_path / "events.parquet"
    work = tmp_path / "spill"
    work.mkdir()
    sentinel = work / "caller-owned"
    sentinel.write_text("keep")
    rows = 4096
    keys = [(i * 119 % 433) if i % 29 else None for i in range(rows)]
    pq.write_table(
        pa.table(
            {
                "id": range(rows),
                "part": [i // 128 for i in range(rows)],
                "score": keys,
                "unused": ["unused payload" * 12] * rows,
            }
        ),
        source,
        row_group_size=128,
    )

    with Session(batch_size=32, max_memory_bytes=32 * 1024, spill_directory=work) as session:
        session.read.parquet(source).createOrReplaceTempView("events")
        query = session.sql("SELECT score, id FROM events WHERE part >= 16 ORDER BY score DESC, id")
        assert not list(Path(session._temp.name).iterdir())
        stats = query.profile()
        expected = sorted(range(2048, rows), key=lambda i: (keys[i] is None, -(keys[i] or 0), i))
        assert [row["id"] for row in query.collect()] == expected
        assert stats["outputRows"] == len(expected)
        assert stats["parquetRowGroupsRead"] == stats["parquetRowGroupsSkipped"] == 16
        assert stats["parquetColumnChunksRead"] == 48
        assert 0 < stats["peakMemoryBytes"] <= 32 * 1024
        assert stats["spillRuns"] > 1 and stats["spillBytesWritten"] >= stats["peakSpillBytes"] > 0
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0

        # The caller may abandon a streaming result with merge files still open.
        with query.iter_batches() as batches:
            assert next(batches).num_rows > 0
        assert list(work.iterdir()) == [sentinel]


def test_quota_failure_preserves_parquet_output_and_private_spill_parent(tmp_path: Path) -> None:
    target = tmp_path / "out.parquet"
    old = pa.table({"keep": [123]})
    pq.write_table(old, target)
    spill = tmp_path / "work"
    spill.mkdir()
    with Session(batch_size=8, max_state_rows=16, spill_directory=spill, max_spill_bytes=64) as session:
        frame = session.createDataFrame({"x": list(reversed(range(500)))})
        with pytest.raises(QueryError) as failure:
            frame.orderBy("x").write.mode("overwrite").parquet(target)
        assert failure.value.code == "resource_limit"
    assert pq.read_table(target).equals(old)
    assert list(spill.iterdir()) == []


def test_standalone_sql_uses_explicit_parquet_source_descriptor(tmp_path: Path) -> None:
    path = tmp_path / "data"
    pq.write_table(pa.table({"n": [2, 1, 3]}), path, row_group_size=1)
    request = {
        "version": 2,
        "action": "profile",
        "sql": "SELECT n FROM t WHERE n = 2",
        "sources": {"t": {"format": "parquet", "path": str(path)}},
    }
    result = subprocess.run(_host_command(), input=json.dumps(request), capture_output=True, text=True, check=True)
    profile = json.loads(result.stdout)
    assert (profile["outputRows"], profile["parquetRowGroupsRead"], profile["parquetRowGroupsSkipped"]) == (1, 1, 2)


@pytest.mark.parametrize(
    "option", [{"max_memory_bytes": 0}, {"max_spill_bytes": True}, {"max_memory_bytes": 2**63}, {"max_spill_bytes": -1}]
)
def test_session_rejects_invalid_byte_options(option: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        Session(**option)


def test_python_reaps_spill_files_left_by_a_terminated_host(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    import sys

    script = """
import json, pathlib, sys, time
import pyarrow as pa
request = json.load(sys.stdin)
pathlib.Path(request['options']['spillDirectory'], 'partial-run').write_bytes(b'contents')
table = pa.table({'v': [1]})
writer = pa.ipc.new_stream(sys.stdout.buffer, table.schema)
writer.write_table(table)
sys.stdout.buffer.flush()
time.sleep(60)
"""
    monkeypatch.setattr("repark_dotnet._transport._host_command", lambda: [sys.executable, "-c", script])
    with Session(spill_directory=tmp_path) as session:
        with session.createDataFrame({"v": [1]}).iter_batches() as stream:
            assert next(stream).num_rows == 1
            assert len(list(tmp_path.glob("*/partial-run"))) == 1
        assert list(tmp_path.iterdir()) == []


def test_spill_write_io_failure_cleans_completed_and_partial_runs(tmp_path: Path) -> None:
    # A per-process file-size ceiling exercises a real filesystem write error
    # without exhausting space on the machine running the tests.
    import signal

    resource = pytest.importorskip("resource")
    if not hasattr(resource, "prlimit") or not hasattr(signal, "SIGXFSZ"):
        pytest.skip("Requires per-process file-size limits on Linux")
    source = tmp_path / "rows.arrow"
    table = pa.table({"n": range(400), "text": [str(i) * 100 for i in range(400)]})
    with pa.ipc.new_stream(str(source), table.schema) as out:
        out.write_table(table)
    spill = tmp_path / "work"
    spill.mkdir()
    request = {
        "version": 2,
        "action": "profile",
        "sources": {"t": str(source)},
        "sql": "SELECT * FROM t ORDER BY text",
        "options": {"batchSize": 4, "maxStateRows": 4, "spillDirectory": str(spill)},
    }

    def ignore_file_size_signal() -> None:
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)

    with subprocess.Popen(
        _host_command(),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        preexec_fn=ignore_file_size_signal,
    ) as host:
        # More whitespace than the pipe can buffer ensures the running CLR has
        # reached ReadRequest. Apply the limit to spill I/O after runtime startup.
        assert host.stdin is not None
        host.stdin.write(b" " * (2 << 20))
        host.stdin.flush()
        resource.prlimit(host.pid, resource.RLIMIT_FSIZE, (2048, 2048))
        _, stderr = host.communicate(json.dumps(request).encode(), timeout=15)
        assert host.returncode and json.loads(stderr)["code"] == "io_error", stderr
    assert list(spill.iterdir()) == []


def test_new_client_prevents_old_hosts_from_ignoring_query_budgets(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys

    host = """
import json, sys
request = json.load(sys.stdin)
if request['version'] != 1:
    print(json.dumps({'code': 'invalid_query', 'message': 'Expected protocol version 1.'}), file=sys.stderr)
    sys.exit(1)
raise RuntimeError('Old host would silently ignore the memory budget')
"""
    monkeypatch.setattr("repark_dotnet._transport._host_command", lambda: [sys.executable, "-c", host])
    with Session(max_memory_bytes=1) as session, pytest.raises(QueryError) as error:
        session.createDataFrame({"x": [1]}).collect()
    assert error.value.code == "invalid_query"
