"""Tests for Jupyter / interactive notebook ergonomics, automatic exit cleanup, and unified top-level APIs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import repark_dotnet as qe
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import AnalysisException, ParseException, Row, SparkSession
from repark_dotnet.spark.sql import types as T


@pytest.fixture(autouse=True)
def _cleanup_implicit_session() -> Iterator[None]:
    yield
    qe.stop()


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def test_import_repark_dotnet_stays_lazy_and_exposes_notebook_helpers() -> None:
    code = """
import json, sys
import repark_dotnet as qe
print(json.dumps({
    "spark_loaded": "repark_dotnet.spark.sql" in sys.modules,
    "iceberg_loaded": "repark_dotnet.iceberg" in sys.modules,
    "exports": sorted(set(dir(qe)) & {
        "SparkSession", "ReparkSession", "Row", "sql", "stop", "read",
        "table", "range", "createDataFrame", "create_dataframe", "register_catalog"
    }),
}))
"""
    result = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
    payload = json.loads(result.stdout)
    assert payload["spark_loaded"] is False
    assert payload["iceberg_loaded"] is False
    assert payload["exports"] == [
        "ReparkSession",
        "Row",
        "SparkSession",
        "createDataFrame",
        "create_dataframe",
        "range",
        "read",
        "register_catalog",
        "sql",
        "stop",
        "table",
    ]


@pytest.mark.parametrize("mode", ["implicit_sql", "explicit_spark", "native_session"])
def test_atexit_reaps_worker_and_temp_dir_without_calling_stop(mode: str) -> None:
    code = f"""
import json
import repark_dotnet as qe

mode = {mode!r}
if mode == "implicit_sql":
    df = qe.sql("SELECT 5 / 2 AS q")
    assert df.collect()[0].q == 2.5
    native = df.sparkSession._session
elif mode == "explicit_spark":
    spark = qe.SparkSession.builder.appName("notebook").getOrCreate()
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id LONG, name STRING")
    assert df.count() == 2
    native = spark._session
else:
    native = qe.Session()
    assert native.createDataFrame({{"v": [10, 20]}}).count() == 2

pid = native._worker._process.pid
temp_dir = native._temp.name
print(json.dumps({{"worker_pid": pid, "temp_dir": temp_dir}}))
"""
    result = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
    payload = json.loads(result.stdout)
    assert not _pid_alive(payload["worker_pid"])
    assert not Path(payload["temp_dir"]).exists()


def test_unified_default_session_across_polars_pyspark_and_catalogs(tmp_path: Path) -> None:
    assert SparkSession.getActiveSession() is SparkSession.getDefaultSession() is None

    sales = qe.from_dicts(
        [{"team": "east", "amount": 20}, {"team": "west", "amount": 8}, {"team": "east", "amount": 30}]
    )
    sales.createOrReplaceTempView("sales")
    sql_df = qe.sql("SELECT team, SUM(amount) AS revenue FROM sales GROUP BY team ORDER BY revenue DESC")
    assert sql_df.collect() == [Row(team="east", revenue=50), Row(team="west", revenue=8)]
    assert sales.profile()["workerPid"] == sql_df.profile()["workerPid"]

    created = qe.create_dataframe([(1, "alpha"), (2, "beta")], "id LONG, label STRING")
    created.createOrReplaceTempView("items")
    assert qe.table("items").orderBy("id").collect() == [Row(id=1, label="alpha"), Row(id=2, label="beta")]
    assert qe.range(3).collect() == [Row(id=0), Row(id=1), Row(id=2)]

    pq_path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"k": [10, 20]}), pq_path)
    read_handle = qe.read
    assert read_handle.parquet(pq_path).orderBy("k").collect() == [Row(k=10), Row(k=20)]
    assert qe.scan_parquet(pq_path).orderBy("k").collect() == [{"k": 10}, {"k": 20}]

    catalog = NativeCatalog.local(tmp_path / "warehouse", name="nb", write_namespaces=["demo"])
    catalog.create_namespace("demo")
    qe.register_catalog("nb", catalog)
    qe.range(1, 4).writeTo("nb.demo.nums").create()
    assert qe.sql("SELECT COUNT(*) AS n FROM nb.demo.nums").collect()[0].n == 3
    assert qe.read_iceberg("nb.demo.nums").num_rows == 3

    # qe.read proxy survives qe.stop() and binds cleanly to a fresh implicit session.
    qe.stop()
    assert SparkSession.getActiveSession() is SparkSession.getDefaultSession() is None
    assert read_handle.parquet(pq_path).count() == 2


def test_explicit_spark_session_shared_with_top_level_helpers_and_protected_from_stop() -> None:
    with qe.SparkSession.builder.appName("nb-explicit").create() as spark:
        df = qe.from_dicts([{"x": 42}])
        df.createOrReplaceTempView("shared_view")
        assert spark.sql("SELECT x FROM shared_view").collect() == [Row(x=42)]
        assert qe.from_dicts([{"y": 7}], session=spark).collect() == [{"y": 7}]
        qe.stop()
        assert spark.sql("SELECT x FROM shared_view").collect() == [Row(x=42)]
    assert SparkSession.getActiveSession() is SparkSession.getDefaultSession() is None


def test_jupyter_html_display_repr_show_and_print_schema(capsys: pytest.CaptureFixture[str]) -> None:
    df = qe.createDataFrame(
        [
            (1, "alice", None),
            (2, "<script>alert('x')</script>", "long-value-0123456789-extra"),
            (3, "charlie", "ok"),
        ],
        "id LONG, name STRING, note STRING",
    )
    spark = df.sparkSession

    # Default mode is "auto": repr() stays lazy (schema-only), _repr_html_() renders a bounded HTML table.
    assert spark.conf.get("spark.sql.repl.eagerEval.enabled") == "auto"
    assert repr(df) == "DataFrame[id: bigint, name: string, note: string]"

    spark.conf.set("spark.sql.repl.eagerEval.maxNumRows", 2)
    spark.conf.set("spark.sql.repl.eagerEval.truncate", 16)
    worker_before = df.profile()["workerPid"]
    html_out = df._repr_html_()
    assert html_out is not None
    assert "<table" in html_out
    assert "&lt;script&gt;" in html_out
    assert "<script>" not in html_out
    assert "NULL" in html_out
    assert "only showing top 2 rows" in html_out
    assert df.profile()["workerPid"] == worker_before

    # Disabling eagerEval makes _repr_html_() return None (lazy schema display in Jupyter).
    spark.conf.set("spark.sql.repl.eagerEval.enabled", False)
    assert df._repr_html_() is None

    # Enabling eagerEval="true" renders text table in repr() and respects truncate=0.
    spark.conf.set("spark.sql.repl.eagerEval.enabled", True)
    spark.conf.set("spark.sql.repl.eagerEval.truncate", 0)
    text_repr = repr(df)
    assert "id | name | note" in text_repr
    assert "long-value-0123456789-extra" in text_repr
    assert "only showing top 2 rows" in text_repr

    # Invalid eagerEval settings raise ValueError.
    with pytest.raises(ValueError):
        spark.conf.set("spark.sql.repl.eagerEval.enabled", "maybe")
    with pytest.raises(ValueError):
        spark.conf.set("spark.sql.repl.eagerEval.maxNumRows", 0)
    with pytest.raises(ValueError):
        spark.conf.set("spark.sql.repl.eagerEval.maxNumRows", True)
    with pytest.raises(ValueError):
        spark.conf.set("spark.sql.repl.eagerEval.truncate", -1)

    # show() and printSchema() on Spark DataFrame
    df.show(n=2, truncate=10)
    shown = capsys.readouterr().out
    assert "id | name | note" in shown
    assert "only showing top 2 rows" in shown

    nested = spark.createDataFrame(
        [(1, {"a": 10}, [1, 2], {"k": "v"})],
        T.StructType(
            [
                T.StructField("id", T.LongType(), False),
                T.StructField("info", T.StructType([T.StructField("a", T.LongType(), True)]), True),
                T.StructField("tags", T.ArrayType(T.IntegerType(), True), True),
                T.StructField("attrs", T.MapType(T.StringType(), T.StringType(), True), True),
            ]
        ),
    )
    nested.printSchema()
    schema_out = capsys.readouterr().out
    assert "root\n" in schema_out
    assert "|-- id: bigint" in schema_out
    assert "|-- info: struct" in schema_out
    assert "|    |-- a: bigint" in schema_out
    assert "|-- tags: array" in schema_out
    assert "|-- attrs: map" in schema_out

    # Native repark_dotnet.DataFrame (Polars-style) supports __repr__, _repr_html_, show, and print_schema
    native_df = qe.from_dicts([{"id": 1, "tag": "<b>hi</b>"}, {"id": 2, "tag": None}])
    assert repr(native_df) == "DataFrame[id: int64, tag: string]"
    native_html = native_df._repr_html_()
    assert "<table" in native_html
    assert "&lt;b&gt;hi&lt;/b&gt;" in native_html
    assert "2 rows" in native_html

    native_df.show(1)
    native_shown = capsys.readouterr().out
    assert "id | tag" in native_shown
    assert "only showing top 1 row" in native_shown

    nested_arrow = pa.table(
        {
            "id": pa.array([1], pa.int64()),
            "info": pa.array([{"a": 10}], pa.struct([pa.field("a", pa.int64())])),
            "tags": pa.array([[1, 2]], pa.list_(pa.int32())),
            "attrs": pa.array([[("k", "v")]], pa.map_(pa.string(), pa.string())),
        }
    )
    qe.from_arrow(nested_arrow).print_schema()
    native_schema = capsys.readouterr().out
    assert "root\n" in native_schema
    assert "|-- id: int64" in native_schema
    assert "|-- info: struct" in native_schema
    assert "|-- tags: array" in native_schema
    assert "|-- attrs: map" in native_schema


def test_display_is_safe_on_errors_and_closed_sessions() -> None:
    bad_syntax = qe.sql("SELECT FROM WHERE")
    assert "DataFrame[" in repr(bad_syntax)
    bad_html = bad_syntax._repr_html_()
    assert bad_html is not None and "error" in bad_html.lower()
    with pytest.raises(ParseException):
        bad_syntax.show()

    qe.sql("SELECT 1 AS a").createOrReplaceTempView("ok_view")
    bad_col = qe.sql("SELECT missing_col FROM ok_view")
    with pytest.raises(AnalysisException):
        bad_col.show()
    # Session recovers cleanly after error and retains existing temp views.
    assert qe.sql("SELECT a FROM ok_view").collect() == [Row(a=1)]

    spark_frame = qe.sql("SELECT 1 AS a")
    native_frame = qe.from_dicts([{"a": 1}])
    qe.stop()
    assert repr(spark_frame) == "DataFrame[<closed session>]"
    assert "closed session" in (spark_frame._repr_html_() or "")
    assert repr(native_frame) == "DataFrame[<closed session>]"
    assert "closed session" in native_frame._repr_html_()
