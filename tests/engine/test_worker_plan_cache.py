"""A worker may reuse syntax but must bind every action to the current sources."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session, _transport


def test_worker_rebinds_cached_sql_and_view_snapshots(tmp_path: Path) -> None:
    path = tmp_path / "active.parquet"
    with Session(reuse_worker=True) as session:
        pq.write_table(pa.table({"v": [1]}), path)
        session.read.parquet(path).createOrReplaceTempView("t")
        sql = "SELECT v FROM t WHERE v > 0"
        old = session.sql(sql)
        assert not old.profile()["workerPlanReused"]
        assert old.profile()["workerPlanReused"]
        pq.write_table(pa.table({"v": [3, 5]}), path)
        assert old.collect() == [{"v": 3}, {"v": 5}]
        session.createDataFrame({"v": [7]}).createOrReplaceTempView("t")
        new = session.sql(sql)
        assert not new.profile()["workerPlanReused"]
        assert new.collect() == [{"v": 7}]
        assert old.collect() == [{"v": 3}, {"v": 5}]
        pq.write_table(pa.table({"other": [9]}), path)
        with pytest.raises(QueryError, match="v"):
            old.collect()
        assert new.collect() == [{"v": 7}]


def test_worker_key_includes_input_format_and_rejects_invalid_envelopes(tmp_path: Path) -> None:
    ipc = tmp_path / "data.arrow"
    parquet = tmp_path / "data.parquet"
    table = pa.table({"k": [1, 2, 3]})
    with pa.ipc.new_stream(ipc, table.schema) as writer:
        writer.write_table(table)
    pq.write_table(table, parquet)
    with Session(reuse_worker=True) as session:

        def profile(path: Path, fmt: str, **extra: object) -> bool:
            request = {
                "version": 3,
                "options": {},
                "action": "profile",
                "queryId": str(uuid4()),
                "sources": {"t": {"path": str(path), "format": fmt}},
                "sql": "SELECT k FROM t",
                **extra,
            }
            result = _transport.profile(request, worker=session._worker)
            assert result["outputRows"] == 3
            return bool(result["workerPlanReused"])

        assert not profile(ipc, "ipc")
        assert profile(ipc, "ipc")
        assert not profile(parquet, "parquet")
        assert profile(parquet, "parquet")
        with pytest.raises(QueryError, match="exactly one"):
            profile(parquet, "parquet", plan=None)
        assert not profile(ipc, "ipc")


def test_worker_large_requests_bypass_single_entry_cache() -> None:
    with Session(reuse_worker=True) as session:
        session.createDataFrame({"v": [42]}).createOrReplaceTempView("t")
        frame = session.sql("SELECT v FROM t")
        large = session.sql("SELECT" + (" " * 33000) + "v FROM t")
        assert not frame.profile()["workerPlanReused"]
        assert not large.profile()["workerPlanReused"]
        assert not large.profile()["workerPlanReused"]
        assert frame.profile()["workerPlanReused"]
