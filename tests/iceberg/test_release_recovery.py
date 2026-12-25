"""Cross-stage recovery tests for local snapshots, append pipelines and partition jobs."""

from __future__ import annotations

import errno
import json
import os
import stat
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import (
    PipelineMismatch,
    QueryError,
    Session,
    SnapshotConflict,
    SnapshotPipeline,
    jobs,
    load_snapshot,
    pipeline,
    snapshot_version,
    snapshots,
)

if TYPE_CHECKING:
    from repark_dotnet import DrainResult
    from repark_dotnet.jobs import QueryJobResult


pytestmark = pytest.mark.skipif(not hasattr(os, "O_DIRECTORY"), reason="Durable local commits require POSIX fsync")


def write_part(path: Path, values: list[int]) -> jobs.Partition:
    table = pa.table({"n": pa.array(values, pa.int64())})
    with pa.ipc.new_stream(str(path), table.schema) as writer:
        writer.write_table(table)
    return jobs.Partition(path.stem, path, "ipc")


def test_incompatible_drains_race_for_first_epoch_and_keep_winners_transform(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    source, sink = tmp_path / "source", tmp_path / "sink"
    with Session() as session:
        session.createDataFrame({"n": [1, 2]}).write.snapshot(source)
        session.createDataFrame({"n": [3]}).write.snapshot(source, "append")

    first_epoch = Barrier(2, timeout=15)
    publish = snapshots._publish_manifest

    def compete(versions: Path, base: int, document: snapshots._Manifest) -> None:
        if base == 0:
            first_epoch.wait()
        return publish(versions, base, document)

    monkeypatch.setattr(snapshots, "_publish_manifest", compete)
    queries = ["SELECT n + 100 AS x FROM input", "SELECT n * 10 AS x FROM input"]

    def drain(sql: str) -> DrainResult | PipelineMismatch:
        with Session() as session:
            try:
                return SnapshotPipeline(source, sink, sql).drain(session)
            except PipelineMismatch as error:
                return error

    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(drain, queries))
    assert sum(isinstance(x, PipelineMismatch) for x in outcomes) == 1
    winner = next(i for i, x in enumerate(outcomes) if not isinstance(x, PipelineMismatch))
    successful = outcomes[winner]
    assert not isinstance(successful, PipelineMismatch)
    assert successful.commits_written == 2
    with Session() as session:
        values = session.read.snapshot(sink).toArrow().column("x").to_pylist()
        assert values == ([101, 102, 103] if winner == 0 else [10, 20, 30])
    assert snapshot_version(sink) == 2
    assert set((sink / "_repark/fragments").iterdir()) == set(load_snapshot(sink).fragments)
    transactions = [load_snapshot(sink, v).transaction for v in (1, 2)]
    assert all(t is not None for t in transactions)
    assert len({t["transformSha256"] for t in transactions if t is not None}) == 1


@pytest.mark.parametrize("after_link", [False, True], ids=["enospc-before-link", "eio-after-link"])
def test_epoch_publish_error_reclaims_only_uncommitted_fragments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, after_link: bool
) -> None:
    source, sink = tmp_path / "source", tmp_path / "sink"
    task = SnapshotPipeline(source, sink, "SELECT n FROM input")
    with Session() as session:
        session.createDataFrame({"n": [1]}).write.snapshot(source)
        task.drain(session)
        original = load_snapshot(sink)
        session.createDataFrame({"n": [2, 3]}).write.snapshot(source, "append")

        versions = original.manifest.parent
        target = versions / "00000000000000000002.json"
        link = os.link
        sync_directory = snapshots._sync_directory

        def fail_link(src: Path, dest: Path, *args: Any, **kwargs: Any) -> None:
            if dest == target:
                raise OSError(errno.ENOSPC, "injected pre-link failure")
            return link(src, dest, *args, **kwargs)

        def fail_sync(path: Path) -> None:
            if path == versions and target.exists():
                raise OSError(errno.EIO, "injected post-link failure")
            return sync_directory(path)

        with monkeypatch.context() as inject:
            if after_link:
                inject.setattr(snapshots, "_sync_directory", fail_sync)
            else:
                inject.setattr(os, "link", fail_link)
            with pytest.raises(OSError) as failure:
                task.drain(session, max_rows_per_fragment=1)
        assert failure.value.errno == (errno.EIO if after_link else errno.ENOSPC)
        assert snapshot_version(sink) == (2 if after_link else 1)
        visible = load_snapshot(sink)
        assert set((sink / "_repark/fragments").iterdir()) == set(visible.fragments)
        assert set(original.fragments).issubset(visible.fragments)
        resumed = task.drain(session, max_rows_per_fragment=1)
        assert resumed.commits_written == (0 if after_link else 1)
        assert resumed.checkpoint_version == 2
        assert session.read.snapshot(sink).collect() == [{"n": 1}, {"n": 2}, {"n": 3}]


def test_source_directory_replacement_at_epoch_handoff_cannot_publish_wrong_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, sink, replacement = (tmp_path / name for name in ("source", "sink", "restored"))
    with Session() as session:
        session.createDataFrame({"n": [12]}).write.snapshot(source)
        session.createDataFrame({"n": [999]}).write.snapshot(replacement)
        pinned = session.read.snapshot(source)
        write_snapshot = pipeline.write_snapshot

        def replace_before_read(*args: Any, **kwargs: Any) -> int:
            source.rename(tmp_path / "backup")
            replacement.rename(source)
            return write_snapshot(*args, **kwargs)

        monkeypatch.setattr(pipeline, "write_snapshot", replace_before_read)
        with pytest.raises((PipelineMismatch, QueryError), match="(?i)(digest|changed|fingerprint|manifest)"):
            SnapshotPipeline(source, sink, "SELECT * FROM input").drain(session)
        assert snapshot_version(sink) == 0
        with pytest.raises(QueryError, match="(?i)(digest|changed|fingerprint|manifest)"):
            pinned.collect()


def test_partial_map_refuses_same_length_replacement_and_can_resume_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    part_a = write_part(tmp_path / "a.arrows", [1, 2])
    part_b = write_part(tmp_path / "b.arrows", [3, 4])
    assert isinstance(part_a.path, Path)
    original_data = part_a.path.read_bytes()
    original_stat = part_a.path.stat()
    root = tmp_path / "checkpoints"

    def run() -> QueryJobResult:
        return jobs.run_query_job(
            "SELECT * FROM input", [part_a, part_b], root, reduce_sql="SELECT SUM(n) AS total FROM input", max_workers=1
        )

    execute = jobs._execute

    def fail_partition(command: Sequence[str], request: dict[str, Any], *args: Any) -> None:
        if request["sources"]["input"]["path"] == str(part_b.path):
            raise jobs.JobError("filesystem_error", "injected failure for second partition")
        return execute(command, request, *args)

    with monkeypatch.context() as inject:
        inject.setattr(jobs, "_execute", fail_partition)
        with pytest.raises(jobs.JobError, match="injected failure"):
            run()
    first = root / "map/part-00000000/winner/commit.json"
    original_commit = first.read_bytes()
    assert not (root / "map/complete.json").exists()
    write_part(part_a.path, [8, 9])
    os.utime(part_a.path, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
    assert part_a.path.stat().st_size == original_stat.st_size
    with pytest.raises(jobs.JobError) as changed:
        run()
    assert changed.value.code == "checkpoint_mismatch"
    assert not (root / "map/part-00000001/winner").exists()
    assert not any((root / name).exists() for name in ("complete.json", "exchange", "reduce"))
    part_a.path.write_bytes(original_data)
    completed = run()
    assert first.read_bytes() == original_commit
    with pa.ipc.open_stream(completed.result.path) as reader:
        assert reader.read_all().to_pylist() == [{"total": 10}]


def test_reducer_spill_limit_keeps_map_and_exchange_but_withholds_global_completion(tmp_path: Path) -> None:
    part = write_part(tmp_path / "source.arrows", list(range(96, 0, -1)))
    root = tmp_path / "sort"
    with pytest.raises(jobs.JobError) as failure:
        jobs.run_query_job(
            "SELECT * FROM input",
            [part],
            root,
            reduce_sql="SELECT * FROM input ORDER BY n",
            batch_size=4,
            max_state_rows=8,
            spill=True,
            max_spill_bytes=64,
        )
    assert failure.value.code == "resource_limit" and failure.value.partition == "reduce"
    assert (root / "map/complete.json").is_file() and (root / "exchange/winner/result.arrows").is_file()
    assert not (root / "reduce/part-00000000/winner").exists()
    assert not (root / "complete.json").exists() and not list(root.rglob(".attempt-*"))


def test_resuming_post_rename_io_error_syncs_winner_and_new_checkpoint_ancestors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = write_part(tmp_path / "events.arrows", [1])
    root = tmp_path / "new" / "tenant" / "daily"
    folder = root / "part-00000000"
    original_fsync = os.fsync
    synced = set()
    synced_after_interruption = set()
    injected = False

    def fsync(fd: int) -> None:
        nonlocal injected
        st = os.fstat(fd)
        if stat.S_ISDIR(st.st_mode):
            key = (st.st_dev, st.st_ino)
            if folder.exists() and (folder / "winner").exists():
                dest = folder.stat()
                if not injected and key == (dest.st_dev, dest.st_ino):
                    injected = True
                    raise OSError(errno.EIO, "injected error after winner rename")
            synced.add(key)
            if injected:
                synced_after_interruption.add(key)
        return original_fsync(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    with pytest.raises(OSError, match="after winner rename"):
        jobs.run_partitions("SELECT * FROM input", [source], root)
    meta = json.loads((folder / "winner/commit.json").read_bytes())
    assert not (root / "complete.json").exists()
    reused = jobs.run_partitions("SELECT * FROM input", [source], root)
    assert reused.partitions[0].attempt == meta["attempt"]
    assert (folder.stat().st_dev, folder.stat().st_ino) in synced_after_interruption
    for directory in [tmp_path, root.parent.parent, root.parent]:
        st = directory.stat()
        assert (st.st_dev, st.st_ino) in synced, f"Directory entry changes were not synced at {directory}"


def test_reducer_emits_batches_then_fails_without_publishing_a_partial_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = write_part(tmp_path / "overflow.arrows", [1, 2, 2**63 - 1])
    root = tmp_path / "fail-late"
    execute = jobs._execute
    observed_prefix = []

    def inspect_failed_reducer(command: Sequence[str], request: dict[str, Any], stage: Path, *args: Any) -> None:
        try:
            return execute(command, request, stage, *args)
        except jobs.JobError:
            if request["sql"] == "SELECT n + 1 AS m FROM input":
                with pa.ipc.open_stream(stage / "result.arrows") as reader:
                    observed_prefix.extend(reader.read_next_batch().column(0).to_pylist())
            raise

    monkeypatch.setattr(jobs, "_execute", inspect_failed_reducer)
    with pytest.raises(jobs.JobError) as failure:
        jobs.run_query_job(
            "SELECT * FROM input",
            [source],
            root,
            reduce_sql="SELECT n + 1 AS m FROM input",
            max_workers=1,
            batch_size=1,
        )
    assert failure.value.partition == "reduce" and failure.value.code == "numeric_overflow"
    assert observed_prefix == [2]
    assert (root / "exchange/winner/result.arrows").exists()
    assert not (root / "reduce/part-00000000/winner").exists()
    assert not (root / "complete.json").exists() and not list(root.rglob(".attempt-*"))


def test_direct_write_retries_its_original_version_after_lost_ack_and_later_append(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "orders"
    append_id = uuid4()
    with Session() as session:
        session.createDataFrame({"n": [1]}).write.snapshot(path)
        addition = session.createDataFrame({"n": [2]})
        versions = path / "_repark/versions"
        target = versions / "00000000000000000002.json"
        sync_directory = snapshots._sync_directory

        def lost_ack(directory: Path) -> None:
            if directory == versions and target.exists():
                raise OSError(errno.EIO, "injected failure after linking direct append")
            sync_directory(directory)

        with monkeypatch.context() as inject:
            inject.setattr(snapshots, "_sync_directory", lost_ack)
            with pytest.raises(OSError, match="after linking direct append"):
                addition.write.snapshot(path, "append", expected_version=1, commit_id=append_id)

        assert load_snapshot(path, 2).commit_id == str(append_id)
        assert session.createDataFrame({"n": [3]}).write.snapshot(path, "append", expected_version=2) == 3
        before = set(load_snapshot(path, 3).fragments)
        synced = []

        def record_sync(directory: Path) -> None:
            sync_directory(directory)
            synced.append(directory)

        monkeypatch.setattr(snapshots, "_sync_directory", record_sync)
        assert addition.write.snapshot(path, "append", expected_version=1, commit_id=str(append_id)) == 2
        assert versions in synced
        with pytest.raises(SnapshotConflict):
            addition.write.snapshot(path, "overwrite", expected_version=1, commit_id=append_id)
        with pytest.raises(SnapshotConflict):
            addition.write.snapshot(path, "append", expected_version=1, commit_id=uuid4())
        assert set((path / "_repark/fragments").iterdir()) == before
        assert snapshot_version(path) == 3 and session.read.snapshot(path).collect() == [{"n": 1}, {"n": 2}, {"n": 3}]


@pytest.mark.parametrize("same_id", [True, False], ids=["matching-uuid", "competing-uuid"])
def test_simultaneous_direct_creates_keep_one_commit_and_clean_losing_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, same_id: bool
) -> None:
    path = tmp_path / "orders"
    first = uuid4()
    ids = [first, first if same_id else uuid4()]
    ready = Barrier(2, timeout=15)
    publish = snapshots._publish_manifest

    def rendezvous(*args: Any) -> None:
        ready.wait()
        return publish(*args)

    monkeypatch.setattr(snapshots, "_publish_manifest", rendezvous)

    def create(i: int) -> int | SnapshotConflict:
        with Session() as session:
            value = 1 if same_id else i + 1
            try:
                return session.createDataFrame({"n": [value]}).write.snapshot(
                    path, expected_version=0, commit_id=ids[i]
                )
            except SnapshotConflict as exc:
                return exc

    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(create, range(2)))
    assert outcomes.count(1) == (2 if same_id else 1)
    if not same_id:
        loser = next(x for x in outcomes if isinstance(x, SnapshotConflict))
        assert (loser.expected_version, loser.current_version) == (0, 1)
    winner = outcomes.index(1)
    assert load_snapshot(path).commit_id == str(ids[winner])
    with Session() as session:
        assert session.read.snapshot(path).collect() == [{"n": 1 if same_id else winner + 1}]
    assert snapshot_version(path) == 1
    assert set((path / "_repark/fragments").iterdir()) == set(load_snapshot(path).fragments)


def test_direct_commit_requires_uuid_and_explicit_base_before_staging(tmp_path: Path) -> None:
    path = tmp_path / "table"
    with Session() as session:
        write = session.createDataFrame({"n": [1]}).write
        with pytest.raises(ValueError, match="explicit expected_version"):
            write.snapshot(path, commit_id=uuid4())
        with pytest.raises(ValueError, match="must be a UUID"):
            write.snapshot(path, expected_version=0, commit_id="invalid")
    assert not path.exists()
