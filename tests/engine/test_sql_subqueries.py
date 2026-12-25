"""Correlated WHERE clauses lower to bounded joins with SQL null semantics."""

from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.fixture
def correlated() -> Iterator[Session]:
    with Session(batch_size=2) as s:
        s.createDataFrame(
            {
                "row_id": list(range(1, 9)),
                "key": [1, 2, 3, 4, None, 1, 3, 1],
                "value": [10, 20, None, 40, None, None, 30, 10],
                "threshold": [8, 5, 0, 0, 0, 9, 0, 12],
            }
        ).createOrReplaceTempView("orders")
        s.createDataFrame(
            {
                "owner": [1, 1, 1, 2, 2, 3, None],
                "value": [10, 10, None, 99, None, 30, None],
                "amount": [4, 6, None, 1, 2, None, 99],
                "flag": [1, 1, 1, 1, 1, 1, 1],
            }
        ).createOrReplaceTempView("lines")
        yield s


@pytest.mark.parametrize(
    "predicate,ids",
    [
        ("EXISTS (SELECT 1 FROM lines l WHERE l.owner=o.key AND l.flag=1)", [1, 2, 3, 6, 7, 8]),
        ("NOT EXISTS (SELECT * FROM lines l WHERE l.owner=o.key)", [4, 5]),
        ("o.value IN (SELECT l.value FROM lines l WHERE l.owner=o.key)", [1, 7, 8]),
        ("o.value NOT IN (SELECT l.value FROM lines l WHERE l.owner=o.key)", [4, 5]),
        ("o.threshold < (SELECT SUM(l.amount) FROM lines l WHERE l.owner=o.key)", [1, 6]),
        ("(SELECT COUNT(*) FROM lines l WHERE l.owner=o.key)=0", [4, 5]),
        ("(SELECT COUNT(l.amount) FROM lines l WHERE l.owner=o.key)=0", [3, 4, 5, 7]),
        ("(SELECT COUNT(*)+1 FROM lines l WHERE l.owner=o.key)=1", [4, 5]),
        ("o.threshold < (SELECT 2*AVG(l.amount) FROM lines l WHERE l.owner=o.key)", [1, 6]),
    ],
)
def test_correlated_forms_and_nulls(correlated: Session, predicate: str, ids: list[int]) -> None:
    query = correlated.sql(f"SELECT o.row_id FROM orders AS o WHERE {predicate} ORDER BY o.row_id")
    assert query.collect() == [{"row_id": i} for i in ids]
    assert query.profile()["currentMemoryBytes"] == 0


def test_conjuncts_inner_filters_and_aliases(correlated: Session) -> None:
    assert correlated.sql("""
        SELECT o.row_id FROM orders o
        WHERE o.row_id > 1
          AND EXISTS (SELECT l.value FROM lines AS l WHERE o.key=l.owner AND (l.amount=6 OR l.amount=99))
          AND NOT EXISTS (SELECT 1 FROM lines x WHERE x.owner=o.key AND x.amount>20)
        ORDER BY row_id
    """).collect() == [{"row_id": 6}, {"row_id": 8}]
    assert correlated.sql("SELECT orders.row_id FROM orders WHERE orders.row_id=1").collect() == [{"row_id": 1}]


@pytest.mark.parametrize("spill", [False, True])
def test_composite_correlation_preserves_star_schema_and_duplicates(tmp_path: Path, spill: bool) -> None:
    with Session(batch_size=2, spill_directory=tmp_path if spill else None, max_state_rows=2 if spill else 100) as s:
        s.createDataFrame(
            {"payload": ["a", "a", "b", "c"], "a": [1, 1, 1, None], "b": [2, 2, 3, 2]}
        ).createOrReplaceTempView("t")
        s.createDataFrame({"x": [1, 1, 1], "y": [2, 2, None], "n": [2, 4, 8]}).createOrReplaceTempView("u")
        result = s.sql("SELECT * FROM t o WHERE EXISTS (SELECT 1 FROM u i WHERE i.x=o.a AND i.y=o.b)").toArrow()
        assert result.column_names == ["payload", "a", "b"]
        assert result.to_pylist() == [{"payload": "a", "a": 1, "b": 2}] * 2
        scalar = s.sql("SELECT payload FROM t o WHERE (SELECT SUM(i.n) FROM u i WHERE i.x=o.a AND i.y=o.b)=6")
        assert scalar.collect() == [{"payload": "a"}] * 2
        assert scalar.profile()["currentMemoryBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_empty_inner_and_reserved_names(correlated: Session) -> None:
    correlated.createDataFrame(
        pa.table({"owner": pa.array([], type=pa.int64()), "value": pa.array([], type=pa.int64())})
    ).createOrReplaceTempView("empty")
    assert (
        len(
            correlated.sql(
                "SELECT * FROM orders o WHERE o.value NOT IN (SELECT i.value FROM empty i WHERE i.owner=o.key)"
            ).collect()
        )
        == 8
    )
    assert (
        len(
            correlated.sql(
                "SELECT * FROM orders o WHERE (SELECT COUNT(*) FROM empty i WHERE i.owner=o.key)=0"
            ).collect()
        )
        == 8
    )
    correlated.createDataFrame({"__subquery_0": [7], "odd key": [1]}).createOrReplaceTempView("odd")
    assert correlated.sql("""
        SELECT `outer alias`.__subquery_0 FROM odd AS `outer alias`
        WHERE (SELECT COUNT(*) FROM lines AS `inner alias` WHERE `inner alias`.owner=`outer alias`.`odd key`)=3
    """).collect() == [{"__subquery_0": 7}]


@pytest.mark.parametrize(
    "where,match",
    [
        ("EXISTS (SELECT 1 FROM lines l WHERE l.owner>o.key)", "equality"),
        ("EXISTS (SELECT 1 FROM lines l WHERE l.owner=o.key OR l.flag=1)", "equality"),
        ("EXISTS (SELECT 1 FROM lines l WHERE l.owner=o.key) OR o.row_id=1", "conjunct"),
        ("EXISTS (SELECT COUNT(*) FROM lines l WHERE l.owner=o.key)", "aggregate"),
        ("EXISTS (SELECT 1 FROM lines l WHERE l.owner=o.key LIMIT 1)", "limits"),
        ("o.value IN (SELECT l.value, l.amount FROM lines l WHERE l.owner=o.key)", "one expression"),
        ("o.value=(SELECT l.value FROM lines l WHERE l.owner=o.key)", "aggregate"),
        ("EXISTS (SELECT 1 FROM lines l WHERE l.owner=missing.key)", "alias"),
        ("EXISTS (SELECT 1 FROM lines o WHERE o.owner=o.key)", "Shadowed"),
        ("EXISTS (SELECT 1 FROM lines l WHERE l.owner=o.missing)", "outer column"),
    ],
)
def test_unsupported_forms_are_rejected(correlated: Session, where: str, match: str) -> None:
    with pytest.raises(QueryError, match=match):
        correlated.sql(f"SELECT row_id FROM orders o WHERE {where}").collect()
