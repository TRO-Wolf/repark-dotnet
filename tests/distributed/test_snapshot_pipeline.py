from __future__ import annotations

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from repark_dotnet import (
    PipelineMismatch,
    QueryError,
    Session,
    SnapshotPipeline,
    load_snapshot,
    snapshot_version,
    snapshots,
)

if TYPE_CHECKING:
    from repark_dotnet import DrainResult


pytestmark = pytest.mark.skipif(not hasattr(os, "O_DIRECTORY"), reason="Snapshot commits require POSIX fsync")
SQL = "SELECT id, value * 2 AS doubled FROM input WHERE value > 0"


def commit(session: Session, path: Path, ids: list[int], values: list[int | None], mode: str) -> int:
    return session.createDataFrame(
        pa.table({"id": pa.array(ids, pa.int64()), "value": pa.array(values, pa.int64())})
    ).write.snapshot(path, mode, max_rows_per_fragment=1)


def test_bounded_drain_preserves_epochs_and_does_not_reopen_prior_data(tmp_path: Path) -> None:
    source, sink = tmp_path / "events", tmp_path / "selected"
    pipeline = SnapshotPipeline(source, sink, SQL)
    with Session() as session:
        commit(session, source, [1, 2], [2, 3], "create")
        commit(session, source, [], [], "append")  # No input fragments.
        commit(session, source, [3], [-1], "append")  # Nonempty input, no output.
        commit(session, source, [4], [7], "append")
        first = pipeline.drain(session, max_versions=1)
        assert (first.source_version, first.checkpoint_version, first.commits_written) == (4, 1, 1)
        original = load_snapshot(source, 1).fragments[0]
        hidden = original.with_suffix(".hold")
        original.rename(hidden)
        try:
            # The scan of each remaining epoch is restricted to newly appended fragments.
            rest = pipeline.drain(session)
        finally:
            hidden.rename(original)
        assert (rest.checkpoint_version, rest.commits_written) == (4, 3)
        assert pipeline.drain(session).commits_written == 0
        assert load_snapshot(sink, 1).fragments == load_snapshot(sink, 3).fragments
        assert session.read.snapshot(sink).collect() == [
            {"id": 1, "doubled": 4},
            {"id": 2, "doubled": 6},
            {"id": 4, "doubled": 14},
        ]
        commits: set[str] = set()
        for v in range(1, 5):
            transaction = load_snapshot(sink, v).transaction
            assert transaction is not None
            commit_id = transaction["commitId"]
            assert isinstance(commit_id, str)
            commits.add(commit_id)
            assert transaction["inputManifestSha256"] == load_snapshot(source, v).digest
        assert len(commits) == 4


@pytest.mark.parametrize("after_sink_link", [False, True])
def test_worker_process_loss_during_epoch_is_replayable(tmp_path: Path, after_sink_link: bool) -> None:
    source, sink = tmp_path / "events", tmp_path / "output"
    with Session() as session:
        commit(session, source, [1], [2], "create")
        commit(session, source, [2], [3], "append")
        SnapshotPipeline(source, sink, SQL).drain(session, max_versions=1)
    script = """
import os, sys
from pathlib import Path
from repark_dotnet import Session, SnapshotPipeline
source, sink, sql, after = sys.argv[1:]
link = os.link
def crash(source_file, target_file, *args, **kwargs):
    if Path(target_file).parent.name != 'versions':
        return link(source_file, target_file, *args, **kwargs)
    if after == '1':
        link(source_file, target_file, *args, **kwargs)
    os._exit(93)
os.link = crash
with Session() as s:
    SnapshotPipeline(source, sink, sql).drain(s)
"""
    child = subprocess.run(
        [sys.executable, "-c", script, str(source), str(sink), SQL, str(int(after_sink_link))], timeout=30
    )
    assert child.returncode == 93
    assert snapshot_version(sink) == (2 if after_sink_link else 1)
    with Session() as session:
        result = SnapshotPipeline(source, sink, SQL).drain(session)
        assert (result.checkpoint_version, result.commits_written) == (2, 0 if after_sink_link else 1)
        assert session.read.snapshot(sink).collect() == [{"id": 1, "doubled": 4}, {"id": 2, "doubled": 6}]


def test_concurrent_compatible_drains_publish_one_checkpoint(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    source, sink = tmp_path / "source", tmp_path / "sink"
    pipeline = SnapshotPipeline(source, sink, SQL)
    with Session() as setup:
        commit(setup, source, [1], [3], "create")
    both = Barrier(2, timeout=15)
    publish = snapshots._publish_manifest

    def rendezvous(*args: Any) -> None:
        both.wait()
        return publish(*args)

    monkeypatch.setattr(snapshots, "_publish_manifest", rendezvous)

    def run() -> DrainResult:
        with Session() as session:
            return pipeline.drain(session)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [future.result(timeout=30) for future in (pool.submit(run), pool.submit(run))]
    assert sorted(result.commits_written for result in results) == [0, 1]
    assert all(result.checkpoint_version == 1 for result in results)
    with Session() as reader:
        assert reader.read.snapshot(sink).collect() == [{"id": 1, "doubled": 6}]


def test_transform_changes_external_output_and_input_overwrites_rejected(tmp_path: Path) -> None:
    source, sink = tmp_path / "src", tmp_path / "sink"
    pipeline = SnapshotPipeline(source, sink, SQL)
    with Session() as session:
        commit(session, source, [1], [5], "create")
        pipeline.drain(session)
        with pytest.raises(PipelineMismatch, match="transform differs"):
            SnapshotPipeline(source, sink, "SELECT * FROM input").drain(session)
        with pytest.raises(PipelineMismatch, match="transform differs"):
            SnapshotPipeline(source, sink, SQL, transform_revision="engine-2027").drain(session)
        commit(session, source, [2], [11], "overwrite")
        with pytest.raises(PipelineMismatch, match="replaces"):
            pipeline.drain(session)
        assert snapshot_version(sink) == 1
        session.read.snapshot(sink).write.snapshot(sink, "append")
        with pytest.raises(PipelineMismatch, match="exclusively"):
            pipeline.drain(session)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT DISTINCT id FROM input",
        "SELECT COUNT(*) FROM input",
        "SELECT id FROM input LIMIT 1",
        "SELECT id FROM input ORDER BY id",
        "SELECT * FROM unrelated",
        "SELECT ROW_NUMBER() OVER (ORDER BY id) AS n FROM input",
    ],
)
def test_reject_non_row_local_sql_without_committing(tmp_path: Path, query: str) -> None:
    source, sink = tmp_path / "src", tmp_path / "out"
    with Session() as session:
        commit(session, source, [1], [4], "create")
        with pytest.raises(QueryError) as exc:
            SnapshotPipeline(source, sink, query).drain(session)
        assert exc.value.code == "invalid_query"
        assert snapshot_version(sink) == 0


def test_checkpoint_detects_changed_historical_manifest(tmp_path: Path) -> None:
    source, sink = tmp_path / "source", tmp_path / "sink"
    with Session() as session:
        commit(session, source, [1], [2], "create")
        query = SnapshotPipeline(source, sink, SQL)
        query.drain(session)
        manifest = load_snapshot(source, 1).manifest
        # Model an unsupported out-of-band rewrite of a previously consumed version.
        manifest.write_bytes(manifest.read_bytes() + b"\n")
        with pytest.raises(PipelineMismatch, match="manifest digest"):
            query.drain(session)
