from __future__ import annotations

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session, SnapshotConflict, load_snapshot, snapshot_version, snapshots
from repark_dotnet import functions as F

if TYPE_CHECKING:
    from repark_dotnet import DataFrame


pytestmark = pytest.mark.skipif(not hasattr(os, "O_DIRECTORY"), reason="Snapshot commits require POSIX fsync")


def test_snapshot_scan_sql_history_empty_and_pushdown(tmp_path: Path) -> None:
    table = tmp_path / "orders"
    with Session(batch_size=4) as session:
        original = pa.table({"k": range(12), "v": list("abcdefghijkl"), "unused": [3.0] * 12})
        frame = session.createDataFrame(original)
        assert snapshot_version(table) == 0
        assert frame.write.snapshot(table, expected_version=0, max_rows_per_fragment=4) == 1
        pinned = session.read.snapshot(table)
        pinned.createOrReplaceTempView("old_orders")
        old = load_snapshot(table)
        assert old.version == 1
        assert len(old.fragments) == 3 and old.schema == original.schema
        assert [pq.read_metadata(p).num_rows for p in old.fragments] == [4, 4, 4]

        selected = session.sql("SELECT v FROM old_orders WHERE k >= 8")
        assert selected.collect() == [{"v": x} for x in "ijkl"]
        stats = selected.profile()
        assert stats["parquetRowGroupsRead"] == 1 and stats["parquetRowGroupsSkipped"] == 2
        assert stats["parquetColumnChunksRead"] == 2

        assert frame.limit(1).write.snapshot(table, "append", expected_version=1) == 2
        assert load_snapshot(table, 2).fragments[:3] == old.fragments
        assert session.sql("SELECT COUNT(*) AS n FROM old_orders").collect() == [{"n": 12}]
        assert session.read.snapshot(table).count() == 13
        assert pinned.count() == 12
        schema = pa.schema([pa.field("other", pa.int32(), nullable=False, metadata={b"unit": b"cm"})])
        empty = session.createDataFrame(pa.Table.from_batches([], schema=schema))
        assert empty.write.mode("overwrite").snapshot(table, expected_version=2) == 3
        current = session.read.snapshot(table).toArrow()
        assert current.num_rows == 0 and current.schema.equals(schema, check_metadata=True)
        assert load_snapshot(table).fragments == ()
        assert session.read.snapshot(table, version=2).count() == 13
        with pytest.raises(FileNotFoundError):
            session.read.snapshot(table, 4)


def test_concurrent_writers_compete_for_one_version_slot(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    table = tmp_path / "race"
    with Session() as session:
        session.createDataFrame({"v": [0]}).write.snapshot(table)
        a = session.createDataFrame({"v": [1]})
        b = session.createDataFrame({"v": [2]})
        rendezvous = Barrier(2, timeout=15)
        publish = snapshots._publish_manifest

        def simultaneous(*args: Any) -> None:
            rendezvous.wait()
            return publish(*args)

        monkeypatch.setattr(snapshots, "_publish_manifest", simultaneous)

        def commit(frame: DataFrame) -> int | SnapshotConflict:
            try:
                return frame.write.snapshot(table, "append")
            except SnapshotConflict as conflict:
                return conflict

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(commit, (a, b)))
        assert outcomes.count(2) == 1
        failed = next(v for v in outcomes if isinstance(v, SnapshotConflict))
        assert (failed.expected_version, failed.current_version) == (1, 2)
        assert session.read.snapshot(table).collect() in ([{"v": 0}, {"v": 1}], [{"v": 0}, {"v": 2}])
        assert set((table / "_repark/fragments").iterdir()) == set(load_snapshot(table).fragments)


def test_in_progress_snapshot_stays_invisible_to_readers(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    table = tmp_path / "vis"
    with Session() as session:
        session.createDataFrame({"v": [0]}).write.snapshot(table)
        frame = session.createDataFrame({"v": list(range(1, 11))})
        ready, finish = Event(), Event()
        publish = snapshots._publish_manifest

        def paused(*args: Any) -> None:
            ready.set()
            assert finish.wait(15)
            return publish(*args)

        monkeypatch.setattr(snapshots, "_publish_manifest", paused)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(frame.write.snapshot, table, "overwrite", expected_version=1, max_rows_per_fragment=2)
            try:
                assert ready.wait(15)
                view = session.read.snapshot(table)
                assert snapshot_version(table) == 1
                assert view.collect() == [{"v": 0}]
            finally:
                finish.set()
            assert future.result(timeout=15) == 2
        assert view.collect() == [{"v": 0}]
        assert [r["v"] for r in session.read.snapshot(table).collect()] == list(range(1, 11))


@pytest.mark.parametrize("after_link", [False, True])
def test_process_exit_at_atomic_publish_boundary_keeps_a_complete_snapshot(tmp_path: Path, after_link: bool) -> None:
    table = tmp_path / "crash"
    with Session() as session:
        session.createDataFrame({"v": [0]}).write.snapshot(table)
    script = """
from pathlib import Path
import os, sys
from repark_dotnet import Session
table, after_link = sys.argv[1], int(sys.argv[2])
link = os.link
def stop_at_commit(src, dest, *args, **kwargs):
    if Path(dest).parent.name != "versions":
        return link(src, dest, *args, **kwargs)
    if after_link:
        link(src, dest, *args, **kwargs)
    os._exit(88)
os.link = stop_at_commit
with Session() as s:
    s.createDataFrame({"v": [1,2]}).write.snapshot(table, "append", expected_version=1, max_rows_per_fragment=1)
"""
    result = subprocess.run([sys.executable, "-c", script, str(table), str(int(after_link))], timeout=30)
    assert result.returncode == 88
    with Session() as session:
        version = 2 if after_link else 1
        assert snapshot_version(table) == version
        assert session.read.snapshot(table).collect() == ([{"v": 0}, {"v": 1}, {"v": 2}] if after_link else [{"v": 0}])
        assert session.read.snapshot(table, 1).collect() == [{"v": 0}]
        # A crashed process cannot leave a lock or reserve the next slot.
        assert (
            session.createDataFrame({"v": [3]}).write.snapshot(table, "append", expected_version=version) == version + 1
        )


def test_schema_conflict_and_execution_failure_preserve_previous_commit(tmp_path: Path) -> None:
    table = tmp_path / "data"
    with Session(batch_size=1) as session:
        session.createDataFrame({"n": [11]}).write.snapshot(table)
        source = session.createDataFrame({"n": [1, 2**63 - 1]})
        with pytest.raises(ValueError, match="schema"):
            source.select(F.col("n").alias("other")).write.snapshot(table, "append")
        with pytest.raises(SnapshotConflict):
            source.write.snapshot(table, "append", expected_version=0)
        with pytest.raises(QueryError, match="overflow"):
            source.select((F.col("n") + 1).alias("n")).write.snapshot(table, "append", max_rows_per_fragment=1)
        assert snapshot_version(table) == 1
        assert set((table / "_repark/fragments").iterdir()) == set(load_snapshot(table).fragments)
        assert session.read.snapshot(table).collect() == [{"n": 11}]


def test_manifest_schema_checked_even_for_projected_fragment(tmp_path: Path) -> None:
    table = tmp_path / "bad"
    with Session() as session:
        session.createDataFrame({"n": [1], "v": ["x"]}).write.snapshot(table)
        pinned = session.read.snapshot(table)
        # Model an out-of-band replacement violating the table's immutable-fragment requirement.
        pq.write_table(pa.table({"n": [1], "v": [1]}), load_snapshot(table).fragments[0])
        with pytest.raises(QueryError, match="schema disagrees"):
            pinned.select("n").collect()
