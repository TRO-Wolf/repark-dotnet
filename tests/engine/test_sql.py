from __future__ import annotations

import json
import subprocess
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet._transport import _host_command


@pytest.fixture
def sales() -> Iterator[Session]:
    with Session(batch_size=2) as session:
        items = session.createDataFrame({"team": ["red", None, "blue", "red", "blue"], "units": [3, 7, None, 1, 4]})
        items.createOrReplaceTempView("sales")
        yield session


def test_sql_and_dataframe_share_execution(sales: Session) -> None:
    sql = sales.sql("""
        SELECT team, SUM(units) AS total, COUNT(*) AS n FROM sales
        WHERE units >= 2 AND team IS NOT NULL GROUP BY team ORDER BY total DESC LIMIT 2
    """)
    api = (
        sales.sql("SELECT * FROM sales")
        .filter((F.col("units") >= 2) & F.col("team").isNotNull())
        .groupBy("team")
        .agg(F.sum("units").alias("total"), F.count("*").alias("n"))
        .orderBy(F.col("total").desc())
        .limit(2)
    )
    assert sql.toArrow().equals(api.toArrow())
    assert sql.collect() == [{"team": "blue", "total": 4, "n": 1}, {"team": "red", "total": 3, "n": 1}]


def test_nested_view_snapshot_and_sql_precedence(sales: Session) -> None:
    selected = sales.sql("SELECT units + 1 * 2 AS n FROM sales WHERE NOT units <= 3")
    selected.createOrReplaceTempView("large")
    captured = sales.sql("SELECT n FROM large ORDER BY n")
    sales.createDataFrame({"n": [-1]}).createOrReplaceTempView("large")
    assert captured.collect() == [{"n": 6}, {"n": 9}]
    assert sales.sql("SELECT n FROM large").collect() == [{"n": -1}]


def test_schema_on_empty_result_and_escaped_names(sales: Session) -> None:
    sales.createDataFrame(pa.table({"odd name": pa.array([], type=pa.int32())})).createOrReplaceTempView("empty")
    result = sales.sql("SELECT `odd name` AS k FROM empty LIMIT 0").toArrow()
    assert result.num_rows == 0
    assert result.schema.field("k").type == pa.int32()
    assert sales.sql("SELECT COUNT(*) AS n, AVG(`odd name`) AS mean FROM empty").collect() == [{"n": 0, "mean": None}]


def test_explain_combines_limits_and_binds_columns(sales: Session) -> None:
    plan = sales.sql("SELECT * FROM sales LIMIT 4").limit(2).explain()
    assert plan.count("limit") == 1 and "limit 2" in plan and "scan" in plan
    with pytest.raises(QueryError, match="(?i)(column|field)"):
        sales.sql("SELECT unknown FROM sales LIMIT 0").explain()


@pytest.mark.parametrize(
    "sql,match",
    [
        ("SELECT * FROM sales WHERE units + 1 @ 3", "offset"),
        ("SELECT * FROM sales; SELECT * FROM sales", "token"),
        ("SELECT team, SUM(units) AS s FROM sales", "grouping"),
        ("SELECT * FROM sales LIMIT -1", "LIMIT"),
    ],
)
def test_sql_errors_are_actionable(sales: Session, sql: str, match: str) -> None:
    with pytest.raises(QueryError, match=match):
        sales.sql(sql).collect()


def test_cli_rejects_unknown_version_before_reading_sources() -> None:
    proc = subprocess.run(_host_command(), input=b'{"version":99}', capture_output=True)
    assert proc.returncode and not proc.stdout
    assert json.loads(proc.stderr)["code"] == "invalid_query"


def test_cli_sql_arrow_protocol_and_floating_literals(tmp_path: Path) -> None:
    src = tmp_path / "t.arrow"
    table = pa.table({"i": [1, 2]})
    with pa.ipc.new_stream(str(src), table.schema) as stream:
        stream.write_table(table)
    req = {
        "version": 1,
        "action": "execute",
        "sources": {"t": str(src)},
        "sql": "SELECT 1.0D + i AS v, 1.0 + i AS exact, NOT(i = 1) AS ok FROM t ORDER BY v DESC",
    }
    result = subprocess.run(_host_command(), input=json.dumps(req).encode(), capture_output=True, check=True)
    batch = pa.ipc.open_stream(result.stdout).read_all()
    assert batch.schema.types == [pa.float64(), pa.decimal128(22, 1), pa.bool_()]
    assert batch.to_pylist() == [
        {"v": 3.0, "exact": Decimal("3.0"), "ok": True},
        {"v": 2.0, "exact": Decimal("2.0"), "ok": False},
    ]


def test_cli_detects_cyclic_view_binding() -> None:
    ref = {"op": "ref", "id": "x"}
    req = {"version": 1, "action": "execute", "plan": ref, "bindings": {"x": ref}, "sources": {}}
    result = subprocess.run(_host_command(), input=json.dumps(req).encode(), capture_output=True)
    assert result.returncode and not result.stdout
    assert json.loads(result.stderr)["code"] == "invalid_query"


def test_explain_identifies_bounded_top_k(sales: Session) -> None:
    assert "top-k 2" in sales.sql("SELECT team FROM sales ORDER BY team LIMIT 2").explain()


def test_derived_tables_scope_sort_limit_union_and_join(sales: Session) -> None:
    result = sales.sql("""
        SELECT * FROM (
            SELECT team, SUM(units) AS total FROM sales GROUP BY team ORDER BY total DESC, team LIMIT 2
        ) AS ranked
        LEFT SEMI JOIN (SELECT team FROM sales WHERE units > 1 UNION ALL SELECT team FROM sales) AS eligible
        USING (team) ORDER BY total DESC
    """)
    assert result.collect() == [{"team": "blue", "total": 4}]
    assert sales.sql("""
        SELECT units FROM sales LEFT ANTI JOIN (SELECT team FROM sales WHERE units = 4)
        USING (team) ORDER BY units
    """).collect() == [{"units": 1}, {"units": 3}, {"units": 7}]


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM (SELECT * FROM sales; SELECT * FROM sales)",
        "SELECT * FROM (SELECT * FROM sales;) AS x",
        "SELECT * FROM (SELECT * FROM sales",
        "SELECT * FROM (SELECT * FROM sales) AS",
        "SELECT * FROM (" * 30 + "SELECT * FROM sales" + ")" * 30,
    ],
)
def test_derived_tables_reject_nested_statements_and_excess_depth(sales: Session, query: str) -> None:
    with pytest.raises(QueryError, match="(?i)(expected|nested)"):
        sales.sql(query).collect()
