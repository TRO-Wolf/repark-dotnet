"""Cross-check grouped SQL, hidden HAVING aggregates and both typed APIs."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import functions as SF


@pytest.mark.parametrize("spill", [False, True])
def test_count_distinct_having_analytical_query(tmp_path: Path, spill: bool) -> None:
    source = tmp_path / "events.parquet"
    pq.write_table(
        pa.table(
            {
                "desk": ["b", "a", None, "b", "a", None, "a", "b", "c", "c"] * 8,
                "symbol": ["x", "z", "🐈", "y", "z", "🐈", None, "x", None, None] * 8,
                "units": [4, 2, 1, 3, 9, 2, 0, 1, 1, 1] * 8,
                "unread": [["nested"]] * 80,
            }
        ),
        source,
        row_group_size=3,
    )
    with Session(batch_size=2, max_state_rows=8 if spill else 1000, spill_directory=tmp_path if spill else None) as s:
        events = s.read.parquet(source)
        events.createOrReplaceTempView("events")
        result = s.sql("""
            SELECT desk, COUNT(DISTINCT symbol) AS n, COUNT(*) AS rows_seen, SUM(units) AS qty
            FROM events GROUP BY desk HAVING n >= 0 ORDER BY desk
        """)
        expected = [
            {"desk": None, "n": 1, "rows_seen": 16, "qty": 24},
            {"desk": "a", "n": 1, "rows_seen": 24, "qty": 88},
            {"desk": "b", "n": 2, "rows_seen": 24, "qty": 64},
            {"desk": "c", "n": 0, "rows_seen": 16, "qty": 16},
        ]
        assert result.collect() == expected
        if spill:
            assert result.profile()["peakSpillBytes"] > 0
        assert s.sql("""
            SELECT desk AS market FROM events GROUP BY desk
            HAVING COUNT(DISTINCT symbol) >= 1 AND SUM(units) > 50 ORDER BY market
        """).collect() == [{"market": "a"}, {"market": "b"}]
        for metric in (F.count_distinct("symbol"), SF.countDistinct(SF.col("symbol"))):
            api = events.groupBy("desk").agg(
                metric.alias("n"), F.count().alias("rows_seen"), F.sum("units").alias("qty")
            )
            assert api.orderBy("desk").collect() == expected


def test_global_count_distinct_empty_and_duplicate_values() -> None:
    with Session(batch_size=1) as s:
        table = s.createDataFrame({"x": [None, 2, 2, 3, None]})
        table.createOrReplaceTempView("t")
        assert table.agg(F.countDistinct("x")).collect() == [{"count(DISTINCT x)": 2}]
        assert s.sql("SELECT COUNT(DISTINCT x) AS n FROM t WHERE x > 3 HAVING COUNT(*) = 0").collect() == [{"n": 0}]
        assert s.sql("SELECT COUNT(DISTINCT x) AS n FROM t HAVING n > 2").collect() == []
        assert s.sql("SELECT COUNT(DISTINCT x) AS n FROM t WHERE x IS NULL").collect() == [{"n": 0}]
        for value in ("*", "x, x"):
            with pytest.raises(QueryError):
                s.sql(f"SELECT COUNT(DISTINCT {value}) AS n FROM t").collect()
        with pytest.raises(ValueError):
            F.count_distinct("*")
