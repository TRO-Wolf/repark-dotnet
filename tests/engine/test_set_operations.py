"""Set-operation plans must compare rows by position and preserve SQL multiplicities."""

from collections import Counter
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize(
    ("op", "method"),
    [
        ("INTERSECT", "intersect"),
        ("INTERSECT ALL", "intersectAll"),
        ("EXCEPT", "subtract"),
        ("EXCEPT ALL", "exceptAll"),
    ],
)
def test_multicolumn_sets_match_multisets(spill: bool, op: str, method: str, tmp_path: Path) -> None:
    rows = [(1, "a"), (1, "a"), (1, "b"), (None, "猫"), (None, "猫"), (None, None), (2, None)]
    other = [(1, "a"), (None, "猫"), (None, None), (8, ""), (None, None)]
    first, second = Counter(rows * 9), Counter(other * 8)
    wanted = first & second if op.startswith("INTERSECT") else first - second
    if "ALL" not in op:
        wanted = Counter(set(first) & set(second) if op == "INTERSECT" else set(first) - set(second))

    with Session(batch_size=3, max_state_rows=11 if spill else 1000, spill_directory=tmp_path if spill else None) as s:
        a = s.createDataFrame({"k": [k for k, _ in rows] * 9, "v": [v for _, v in rows] * 9})
        b = s.createDataFrame({"id": [k for k, _ in other] * 8, "text": [v for _, v in other] * 8})
        a.createOrReplaceTempView("a")
        b.createOrReplaceTempView("b")
        query = s.sql(f"SELECT * FROM a {op} SELECT * FROM b")
        for frame in (query, getattr(a, method)(b)):
            assert Counter((r["k"], r["v"]) for r in frame.collect()) == wanted
        if spill:
            profile = query.profile()
            assert profile["peakSpillBytes"] > 0
            assert profile["currentSpillBytes"] == profile["currentMemoryBytes"] == 0


def test_intersection_precedence_parentheses_and_outer_limit() -> None:
    with Session() as s:
        for name, keys in (("a", [4, 1, 1]), ("b", [1, 2, 3]), ("c", [1, 2])):
            s.createDataFrame({"k": keys}).createOrReplaceTempView(name)
        assert s.sql(
            "SELECT k FROM a UNION ALL SELECT k FROM b INTERSECT SELECT k FROM c ORDER BY k DESC LIMIT 2"
        ).collect() == [{"k": 4}, {"k": 2}]
        assert s.sql(
            "(SELECT k FROM a UNION ALL SELECT k FROM b) INTERSECT DISTINCT SELECT k FROM c ORDER BY k"
        ).collect() == [{"k": 1}, {"k": 2}]
        assert s.sql("SELECT k FROM a MINUS ALL SELECT k FROM b ORDER BY k").collect() == [{"k": 1}, {"k": 4}]
        assert s.sql("SELECT k FROM a EXCEPT SELECT k FROM b UNION SELECT k FROM c ORDER BY k").collect() == [
            {"k": 1},
            {"k": 2},
            {"k": 4},
        ]


def test_set_schema_errors_and_empty_inputs() -> None:
    with Session() as s, Session() as second:
        a = s.createDataFrame({"x": [1, 1]})
        empty = s.createDataFrame(pa.table({"n": pa.array([], pa.int64())}))
        assert a.intersect(empty).collect() == []
        assert a.exceptAll(empty).collect() == [{"x": 1}, {"x": 1}]
        assert empty.exceptAll(a).collect() == []
        for other in (s.createDataFrame({"n": ["1"]}), s.createDataFrame({"x": [1], "y": [2]})):
            with pytest.raises(QueryError):
                a.intersectAll(other).collect()
        with pytest.raises(ValueError, match="same session"):
            a.subtract(second.createDataFrame({"x": [1]}))
