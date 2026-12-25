"""Cross-spelling tests against the local worker, with no external Repark dependency."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, ReparkSession, Session, sql, stop
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F


def test_both_spellings_share_a_lazy_plan_and_one_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    assert ReparkSession is SparkSession
    requests = []
    original = Session._request

    def record(owner: Session, action: str, plan: dict[str, Any]) -> dict[str, Any]:
        requests.append(action)
        return original(owner, action, plan)

    monkeypatch.setattr(Session, "_request", record)
    with ReparkSession.builder.app_name("reuse").create() as spark:
        assert ReparkSession.builder.get_or_create() is SparkSession.builder.getOrCreate() is spark
        source = spark.create_dataframe([("a", 2), ("b", 1), ("a", 5)], "k STRING, v LONG")
        source.create_or_replace_temp_view("orders")
        staged = spark.staging_metrics
        text = "SELECT k, SUM(v) AS total FROM orders GROUP BY k ORDER BY k"
        frame = sql(text)
        direct = spark.sql(text)
        assert frame.sparkSession is direct.sparkSession is spark
        assert frame._frame._plan == direct._frame._plan
        assert requests == []
        expected = [{"k": "a", "total": 7}, {"k": "b", "total": 1}]
        assert frame.to_arrow().to_pylist() == expected
        assert requests == ["execute"]
        first = direct.profile()
        second = sql(text).profile()
        assert first["workerPlanReused"] and second["workerPlanReused"]
        assert first["workerPid"] == second["workerPid"]
        assert requests == ["execute", "profile", "profile"]
        assert spark.staging_metrics == staged

        grouped = source.group_by("k").agg(F.sum("v").alias("total")).order_by("k")
        camel = source.groupBy("k").agg(F.sum("v").alias("total")).orderBy("k")
        assert grouped._frame._plan == camel._frame._plan
        assert grouped.to_arrow().equals(camel.toArrow())
        assert [row.asDict() for row in grouped.to_local_iterator()] == expected
        stop()
        assert spark.table("orders").count() == 3


def test_implicit_session_stop_and_view_replacement() -> None:
    assert SparkSession.getActiveSession() is SparkSession.getDefaultSession() is None
    with pytest.raises(ValueError):
        sql("   ")
    assert SparkSession.getDefaultSession() is None
    try:
        scalar = sql("SELECT 5 / 2 AS q")
        spark = scalar.sparkSession
        assert ReparkSession.get_active_session() is ReparkSession.get_default_session() is spark
        assert scalar.to_arrow()["q"].type == pa.float64()
        assert scalar.collect()[0].q == 2.5
        assert spark.staging_metrics["peak_files"] == 0
        scalar.create_or_replace_temp_view("v")
        captured = sql("SELECT * FROM v")
        sql("SELECT 9 AS q").create_or_replace_temp_view("v")
        assert captured.collect()[0].q == 2.5
        assert sql("SELECT * FROM v").collect()[0].q == 9
    finally:
        stop()
        stop()
    assert ReparkSession.get_active_session() is ReparkSession.get_default_session() is None
    with pytest.raises(RuntimeError, match="closed"):
        captured.collect()
    with pytest.raises(RuntimeError, match="closed"):
        sql("SELECT 1", session=spark)
    assert SparkSession.getDefaultSession() is None


def test_session_selection_is_explicit_then_thread_active_then_default() -> None:
    with ReparkSession.builder.create() as default, ReparkSession.builder.create() as active:
        default.create_dataframe([(1,)], "n LONG").create_temp_view("v")
        active.create_dataframe([(2,)], "n LONG").create_temp_view("v")
        text = "SELECT n FROM v"
        with default.new_session() as isolated:
            assert not isolated.catalog.tableExists("v")
            isolated.create_dataframe([(3,)], "n LONG").create_temp_view("v")
            assert sql(text, session=isolated).collect()[0].n == 3
            assert sql(text).collect()[0].n == 2
            assert sql(text, session=default).collect()[0].n == 1
        with ThreadPoolExecutor(max_workers=1) as pool:
            assert pool.submit(lambda: sql(text).collect()[0].n).result() == 1
        assert ReparkSession.get_active_session() is active
        stop()
        assert sql(text).sparkSession is active


def test_concurrent_first_lookup_creates_one_default_and_respects_explicit_ownership() -> None:
    ready = Barrier(4)

    def lookup() -> ReparkSession:
        ready.wait(timeout=15)
        return sql("SELECT 1 AS n").sparkSession

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            pending = [pool.submit(lookup) for _ in range(4)]
            sessions = [future.result() for future in pending]
        implicit = sessions[0]
        assert all(owner is implicit for owner in sessions)
        assert ReparkSession.get_default_session() is implicit
        assert ReparkSession.get_active_session() is None
        assert ReparkSession.builder.get_or_create() is implicit
        with ReparkSession.builder.create() as explicit:
            stop()
            with pytest.raises(RuntimeError, match="closed"):
                implicit.sql("SELECT 1")
            assert sql("SELECT 1 AS n").sparkSession is explicit
            assert ReparkSession.get_default_session() is None
    finally:
        stop()


def test_aliases_preserve_parquet_and_catalog_scope(tmp_path: Path) -> None:
    path = tmp_path / "input.parquet"
    pq.write_table(pa.table({"n": [3, 5]}), path)
    catalog = NativeCatalog.local(tmp_path / "warehouse-root", name="lab", write_namespaces=["demo"])
    catalog.create_namespace("demo")
    with ReparkSession.builder.create() as session:
        session.register_catalog("lab", catalog)
        frame = session.read_parquet(path).with_column("twice", F.col("n") * 2)
        frame.create_or_replace_temp_view("local_orders")
        frame.writeTo("lab.demo.orders").create()
        expected = [{"twice": 6}, {"twice": 10}]
        assert sql("SELECT twice FROM local_orders ORDER BY twice").to_arrow().to_pylist() == expected
        assert sql("SELECT twice FROM lab.demo.orders ORDER BY twice").to_arrow().to_pylist() == expected
        assert sql("SELECT 1 AS n").collect()[0].n == 1
        with session.new_session() as separate:
            assert not separate.catalog.tableExists("lab.demo.orders")
            assert not separate.catalog.tableExists("local_orders")


def test_source_free_native_sql_uses_existing_scalar_and_aggregate_rules() -> None:
    with Session() as session:
        assert session.sql("SELECT 1 AS n WHERE false").collect() == []
        assert session.sql("SELECT COUNT(*) AS n").collect() == [{"n": 1}]
        assert session.sql("SELECT COUNT(*) AS n WHERE false").collect() == [{"n": 0}]
        assert session.sql("SELECT 2 AS n UNION ALL SELECT 3 AS n").collect() == [{"n": 2}, {"n": 3}]
        assert session.sql("SELECT NULL AS missing, 5 / 2 AS q").collect() == [{"missing": None, "q": 2.5}]
        assert session.sql("SELECT 1 AS n LIMIT 0").toArrow().schema.field("n").type == pa.int32()
        for text in ("SELECT *", "SELECT *, 1 AS n", "SELECT missing", "SELECT 1 / 0 AS q", "SELECT 1; SELECT 2"):
            with pytest.raises(QueryError):
                session.sql(text).collect()
        assert session.sql("SELECT 1 AS n").profile()["outputRows"] == 1
