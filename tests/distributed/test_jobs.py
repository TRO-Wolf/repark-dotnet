from __future__ import annotations

import concurrent.futures
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session, jobs
from repark_dotnet.jobs import JobError, Partition, run_partitions, run_query_job

if TYPE_CHECKING:
    from repark_dotnet._job_checkpoint import PartitionResult


def write_partition(folder: Path, name: str, table: pa.Table, fmt: str = "ipc") -> Partition:
    path = folder / f"{name}.{fmt}"
    if fmt == "parquet":
        pq.write_table(table, path)
    else:
        with pa.ipc.new_stream(str(path), table.schema) as writer:
            writer.write_table(table)
    return Partition(name, path, fmt)


def read(result: PartitionResult) -> pa.Table:
    with pa.ipc.open_stream(result.path) as reader:
        return reader.read_all()


def run_killed_coordinator(script: str, *args: str | Path) -> None:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path(jobs.__file__).resolve().parents[1])
    result = subprocess.run(
        [sys.executable, "-c", script, *map(str, args)], env=env, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == -signal.SIGKILL, result.stderr


def test_real_workers_restart_and_reject_changed_inputs_or_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    input1 = write_partition(tmp_path, "west", pa.table({"k": [1, 2, 3]}))
    input2 = write_partition(tmp_path, "east", pa.table({"k": [4, 5, 6]}), "parquet")
    parts = [input1, input2]
    folder = tmp_path / "checkpoint"
    sql = "SELECT k * 2 AS y FROM input WHERE k >= 2 ORDER BY y DESC"
    job = run_partitions(sql, parts, folder, max_workers=2)
    with Session() as session:
        for part, result in zip(parts, job.partitions):
            source = session.read.arrow(part.path) if part.format == "ipc" else session.read.parquet(part.path)
            source.createOrReplaceTempView("input")
            assert read(result).equals(session.sql(sql).toArrow())
    monkeypatch.setattr(jobs, "_execute", lambda *args: pytest.fail("Committed partitions must be reused"))
    assert run_partitions(sql, parts, folder).partitions == job.partitions
    with pytest.raises(JobError, match="differs"):
        run_partitions(sql + " LIMIT 1", parts, folder)
    assert isinstance(input1.path, Path)
    with input1.path.open("ab") as stream:
        stream.write(b"new input bytes")
    with pytest.raises(JobError) as error:
        run_partitions(sql, parts, folder)
    assert error.value.code == "checkpoint_mismatch"
    with input1.path.open("r+b") as stream:
        stream.truncate(input1.path.stat().st_size - len(b"new input bytes"))
    with job.partitions[0].path.open("ab") as stream:
        stream.write(b"corrupt result")
    with pytest.raises(JobError) as error:
        run_partitions(sql, parts, folder)
    assert error.value.code == "checkpoint_corrupt"


def test_two_coordinators_publish_one_winner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    p = write_partition(tmp_path, "daily", pa.table({"k": [11, 12]}))
    barrier = threading.Barrier(2)
    original = jobs.publish
    attempts = set()

    def compete(directory: Path, stage: Path, meta: dict[str, Any]) -> bool:
        attempts.add(meta["attempt"])
        barrier.wait(timeout=10)
        return original(directory, stage, meta)

    monkeypatch.setattr(jobs, "publish", compete)
    root = tmp_path / "race"
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(run_partitions, "SELECT SUM(k) AS s FROM input", [p], root) for _ in range(2)]
        results = [f.result(timeout=15) for f in futures]
    assert len(attempts) == 2
    assert results[0] == results[1]
    assert read(results[0].partitions[0]).to_pylist() == [{"s": 23}]
    assert list((root / "part-00000000").glob(".attempt-*")) == []


def test_killed_worker_retries_and_query_errors_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    part = write_partition(tmp_path, "daily", pa.table({"v": [4, 5]}))
    command = jobs._transport._host_command()
    wrapper = tmp_path / "worker.py"
    wrapper.write_text(f"""import os, pathlib, signal
p = pathlib.Path({str(tmp_path / "attempts")!r})
with p.open('a') as f:
    f.write(str(os.getpid()) + '\\n')
if len(p.read_text().splitlines()) == 1:
    os.kill(os.getpid(), signal.SIGKILL)
os.execv({command[0]!r}, {command!r})
""")
    monkeypatch.setattr(jobs._transport, "_host_command", lambda: [sys.executable, str(wrapper)])
    result = run_partitions("SELECT * FROM input", [part], tmp_path / "retry", max_attempts=2)
    assert read(result.partitions[0]).column("v").to_pylist() == [4, 5]
    attempts = tmp_path / "attempts"
    assert len(attempts.read_text().splitlines()) == 2
    with pytest.raises(JobError) as failure:
        run_partitions("SELECT missing FROM input", [part], tmp_path / "invalid", max_attempts=3)
    assert failure.value.code == "invalid_query" and failure.value.partition == "daily"
    assert len(attempts.read_text().splitlines()) == 3


def test_killed_coordinator_reuses_already_published_partition(tmp_path: Path) -> None:
    parts = [write_partition(tmp_path, str(i), pa.table({"v": [i, 2]})) for i in range(2)]
    root = tmp_path / "resume"
    sql = "SELECT SUM(v) AS s FROM input"
    run_killed_coordinator(
        """
import os, signal, sys
from repark_dotnet import jobs
orig = jobs.publish
def stop_after_commit(*args):
    won = orig(*args)
    os.kill(os.getpid(), signal.SIGKILL)
jobs.publish = stop_after_commit
jobs.run_partitions(sys.argv[1], [jobs.Partition(str(i), p, 'ipc') for i,p in enumerate(sys.argv[3:])],
                    sys.argv[2], max_workers=1)
""",
        sql,
        root,
        *(p.path for p in parts),
    )
    previous = json.loads((root / "part-00000000/winner/commit.json").read_bytes())["attempt"]
    assert not (root / "complete.json").exists()
    result = run_partitions(sql, parts, root, max_workers=1)
    assert result.partitions[0].attempt == previous
    assert [read(p).to_pylist() for p in result.partitions] == [[{"s": 2}], [{"s": 3}]]


def test_cooperative_cancellation_reaps_worker_and_private_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = write_partition(tmp_path, "p", pa.table({"k": [1]}))
    pid = tmp_path / "pid"
    script = tmp_path / "blocked.py"
    script.write_text(
        f"import os,pathlib,time\npathlib.Path({str(pid)!r}).write_text(str(os.getpid()))\ntime.sleep(60)"
    )
    monkeypatch.setattr(jobs._transport, "_host_command", lambda: [sys.executable, str(script)])
    root = tmp_path / "cancel"
    stop = threading.Event()
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        running = pool.submit(run_partitions, "SELECT * FROM input", [p], root, cancel=stop)
        try:
            limit = time.monotonic() + 10
            while not pid.exists():
                assert time.monotonic() < limit and not running.done()
                time.sleep(0.02)
        finally:
            stop.set()
        with pytest.raises(JobError) as failure:
            running.result(timeout=8)
    assert failure.value.code == "cancelled"
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid.read_text()), 0)
    assert not list((root / "part-00000000").iterdir()) and not (root / "complete.json").exists()


def test_global_reduce_and_recovery_from_interrupted_exchange_and_reducer(tmp_path: Path) -> None:
    def source(groups: list[str | None], values: list[int | None]) -> pa.Table:
        return pa.table({"g": pa.array(groups, pa.string()), "v": pa.array(values, pa.int64())})

    tables = [
        source([*(["A"] * 80), None, "B", "C"], [*([1] * 80), 3, 54, None]),
        source(["A", "B", None, "C", "B"], [2, 54, None, None, 0]),
        source([None, "C", "A", "B", "D"], [50, None, None, 1, 90]),
    ]
    partitions = [write_partition(tmp_path, str(i), t) for i, t in enumerate(tables)]
    root = tmp_path / "global"
    m = "SELECT g, SUM(v) AS sub, COUNT(v) AS known FROM input GROUP BY g"
    r = "SELECT g, SUM(sub) AS total, SUM(known) AS known FROM input GROUP BY g ORDER BY total DESC, g ASC LIMIT 3"
    invoke = """
parts = [jobs.Partition(str(i), p, 'ipc') for i,p in enumerate(sys.argv[4:])]
jobs.run_query_job(sys.argv[1], parts, sys.argv[3], reduce_sql=sys.argv[2], max_workers=2, batch_size=2)
"""
    run_killed_coordinator(
        """
import os,signal,sys
from repark_dotnet import jobs
real = jobs.pa.ipc.new_stream
class Interrupt:
    def __init__(self,*args,**kw): self.writer=real(*args,**kw)
    def __enter__(self): return self
    def __exit__(self,*_): self.writer.close()
    def write_batch(self,batch):
        self.writer.write_batch(batch)
        os.kill(os.getpid(), signal.SIGKILL)
jobs.pa.ipc.new_stream = Interrupt
"""
        + invoke,
        m,
        r,
        root,
        *(p.path for p in partitions),
    )
    assert (root / "map/complete.json").is_file() and not (root / "exchange/winner").exists()
    original = (root / "map/complete.json").read_bytes()
    assert list((root / "exchange").glob(".attempt-*"))
    run_killed_coordinator(
        """
import os,signal,sys
from repark_dotnet import jobs
real = jobs.publish
def interrupt_reduce(directory,stage,meta):
    if meta["partition"] == "reduce": os.kill(os.getpid(), signal.SIGKILL)
    return real(directory,stage,meta)
jobs.publish=interrupt_reduce
"""
        + invoke,
        m,
        r,
        root,
        *(p.path for p in partitions),
    )
    exchange = (root / "exchange/winner/commit.json").read_bytes()
    assert not (root / "reduce/complete.json").exists()
    got = run_query_job(m, partitions, root, reduce_sql=r, max_workers=2, batch_size=2)
    with Session() as session:
        session.createDataFrame(pa.concat_tables(tables)).createOrReplaceTempView("all_rows")
        expected = session.sql(
            "SELECT g, SUM(v) AS total, COUNT(v) AS known FROM all_rows GROUP BY g ORDER BY total DESC, g ASC LIMIT 3"
        ).collect()
    assert read(got.result).to_pylist() == expected
    assert read(got.exchange).to_pylist() == [x for p in got.mapped.partitions for x in read(p).to_pylist()]
    assert (root / "exchange/winner/commit.json").read_bytes() == exchange
    assert (root / "map/complete.json").read_bytes() == original
    assert not list(root.rglob(".attempt-*")) and (root / "complete.json").exists()
    with pytest.raises(JobError) as error:
        run_query_job(m, partitions, root, reduce_sql=r + " ", batch_size=2)
    assert error.value.code == "checkpoint_mismatch"


def test_shared_filesystem_worker_stops_on_coordinator_sigkill(tmp_path: Path) -> None:
    p = write_partition(tmp_path, "p", pa.table({"v": [1]}))
    pidfile = tmp_path / "worker.pid"
    helper = tmp_path / "block"
    helper.write_text(
        f"#!{sys.executable}\nimport os,pathlib,time\n"
        f"pathlib.Path({str(pidfile)!r}).write_text(str(os.getpid()))\ntime.sleep(60)\n"
    )
    helper.chmod(0o700)
    env = dict(os.environ, REPARK_CLI=str(helper), PYTHONPATH=str(Path(jobs.__file__).resolve().parents[1]))
    root = tmp_path / "job"
    code = (
        "from repark_dotnet.jobs import Partition,run_partitions; import sys; "
        "run_partitions('SELECT * FROM input',[Partition('p',sys.argv[1],'ipc')],sys.argv[2])"
    )
    with subprocess.Popen([sys.executable, "-c", code, str(p.path), str(root)], env=env) as host:
        try:
            deadline = time.monotonic() + 10
            while not pidfile.exists():
                assert host.poll() is None and time.monotonic() < deadline
                time.sleep(0.02)
        finally:
            host.kill()
            host.wait(timeout=5)
    deadline = time.monotonic() + 5
    pid = int(pidfile.read_text())
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            break
        assert time.monotonic() < deadline
        time.sleep(0.02)
    assert not (root / "complete.json").exists()


def test_native_output_quota_bounds_partial_bytes_and_disables_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = write_partition(tmp_path, "large", pa.table({"text": ["x" * 256] * 70}))
    attempts = []
    original = jobs._execute

    def measured(*args: Any) -> None:
        try:
            return original(*args)
        finally:
            attempts.append((args[2] / "result.arrows").stat().st_size)

    monkeypatch.setattr(jobs, "_execute", measured)
    root = tmp_path / "limit"
    with pytest.raises(JobError, match="max_output_bytes") as exc:
        run_partitions("SELECT * FROM input", [p], root, max_output_bytes=1000, max_attempts=2)
    assert exc.value.code == "resource_limit"
    assert len(attempts) == 1 and attempts[0] <= 1000
    assert not list((root / "part-00000000").iterdir())


def test_exchange_quota_preserves_usable_map_winners(tmp_path: Path) -> None:
    parts = [write_partition(tmp_path, str(i), pa.table({"v": [i] * 60})) for i in range(4)]
    root = tmp_path / "limited-exchange"
    with pytest.raises(JobError, match="max_output_bytes") as exc:
        run_query_job(
            "SELECT * FROM input", parts, root, reduce_sql="SELECT COUNT(*) AS n FROM input", max_output_bytes=1400
        )
    assert exc.value.code == "resource_limit"
    assert (root / "map/complete.json").exists() and not (root / "complete.json").exists()
    assert len(list((root / "map").glob("part-*/winner/result.arrows"))) == 4
    assert not list((root / "exchange").iterdir())


def test_standard_checkpoint_records_actual_runtime(tmp_path: Path) -> None:
    p = write_partition(tmp_path, "p", pa.table({"v": [1]}))
    checkpoint = tmp_path / "runtime"
    run_partitions("SELECT * FROM input", [p], checkpoint)
    actual = subprocess.run([*jobs._transport._host_command(), "--identity"], capture_output=True, check=True)
    identity = json.loads(actual.stdout)
    spec = json.loads((checkpoint / "job.json").read_bytes())
    assert identity["runtimeBuild"] and spec["engine"]["identity"] == identity


def test_invalid_worker_output_is_permanent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    p = write_partition(tmp_path, "p", pa.table({"v": [1]}))
    count = tmp_path / "starts"
    script = tmp_path / "invalid.py"
    script.write_text(f"with open({str(count)!r},'a') as f: f.write('x')\nprint('damaged result')")
    monkeypatch.setattr(jobs._transport, "_host_command", lambda: [sys.executable, str(script)])
    with pytest.raises(JobError) as error:
        run_partitions("SELECT * FROM input", [p], tmp_path / "fail", max_attempts=3)
    assert error.value.code == "invalid_output" and count.read_text() == "x"


def test_reduce_output_quota_preserves_exchange(tmp_path: Path) -> None:
    p = write_partition(tmp_path, "one", pa.table({"v": [1, 2, 3]}))
    root = tmp_path / "limited-reduce"
    with pytest.raises(JobError, match="max_output_bytes") as exc:
        run_query_job(
            "SELECT * FROM input",
            [p],
            root,
            reduce_sql=f"SELECT '{'x' * 2000}' AS payload FROM input",
            max_output_bytes=1000,
        )
    assert exc.value.code == "resource_limit" and exc.value.partition == "reduce"
    assert (root / "exchange/winner/result.arrows").is_file() and not (root / "complete.json").exists()
    assert not list((root / "reduce/part-00000000").iterdir())
