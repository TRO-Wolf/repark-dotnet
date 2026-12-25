"""SQL and typed DataFrame transformations across Arrow boundaries."""

from datetime import date, datetime

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


def test_calendar_offsets_leap_years_and_pre_epoch_day_floor() -> None:
    with Session(batch_size=1) as session:
        df = session.createDataFrame(
            {
                "d": [date(2024, 1, 31), date(2000, 2, 29), date(1900, 2, 16), None],
                "n": [1, -12, None, 5],
                "ts": [datetime(1969, 12, 31, 23, 59, 59, 999999), datetime(2000, 3, 1), None, datetime(2020, 1, 1)],
            }
        )
        df.createOrReplaceTempView("events")
        sql = session.sql("""
            SELECT add_months(d, n) AS m, last_day(d) AS e, date_add(d, n) AS a,
                   date_sub(ts, 1) AS b, datediff(ts, d) AS diff FROM events
        """)
        api = df.select(
            F.add_months("d", F.col("n")).alias("m"),
            F.last_day("d").alias("e"),
            F.date_add("d", "n").alias("a"),
            F.date_sub("ts", 1).alias("b"),
            F.datediff("ts", "d").alias("diff"),
        )
        result = sql.toArrow()
        assert result.equals(api.toArrow())
        assert result.schema.types == [pa.date32()] * 4 + [pa.int32()]
        assert result.to_pydict() == {
            "m": [date(2024, 2, 29), date(1999, 2, 28), None, None],
            "e": [date(2024, 1, 31), date(2000, 2, 29), date(1900, 2, 28), None],
            "a": [date(2024, 2, 1), date(2000, 2, 17), None, None],
            "b": [date(1969, 12, 30), date(2000, 2, 29), None, date(2019, 12, 31)],
            "diff": [(date(1969, 12, 31) - date(2024, 1, 31)).days, 1, None, None],
        }


def test_calendar_date32_limits_and_extreme_offsets() -> None:
    with Session() as session:
        values = [-(2**31), -2_000_000, 0, 2_000_000, 2**31 - 1]
        data = session.createDataFrame(pa.table({"d": pa.array(values, pa.int32()).cast(pa.date32())}))
        assert data.select(F.add_months("d", 0)).toArrow().column(0).cast(pa.int32()).to_pylist() == values
        for expr in (F.date_add("d", 1), F.date_sub("d", 1), F.add_months("d", 2**63 - 1)):
            with pytest.raises(QueryError):
                data.select(expr).collect()
        with pytest.raises(TypeError):
            F.date_add("d", True)


def test_text_transforms_use_unicode_scalars_and_skip_nulls() -> None:
    with Session(batch_size=1) as session:
        df = session.createDataFrame(
            {"v": ["a🍎bc", "中", "", None], "s": [2, -1, 0, 3], "other": [None, "", "b", None]}
        )
        df.createOrReplaceTempView("t")
        sql = session.sql("""
            SELECT substring(v, s, 2) AS piece, substr(v, -2) AS tail,
                   lpad(v, 3, '🐈x') AS l, rpad(v, 3, '🐈x') AS r, concat_ws('~', v, other) AS joined FROM t
        """)
        api = df.select(
            F.substring("v", "s", 2).alias("piece"),
            F.substr("v", -2).alias("tail"),
            F.lpad("v", 3, "🐈x").alias("l"),
            F.rpad("v", 3, "🐈x").alias("r"),
            F.concat_ws("~", "v", "other").alias("joined"),
        )
        assert sql.toArrow().equals(api.toArrow())
        assert api.toArrow().to_pydict() == {
            "piece": ["🍎b", "中", "", None],
            "tail": ["bc", "中", "", None],
            "l": ["a🍎b", "🐈x中", "🐈x🐈", None],
            "r": ["a🍎b", "中🐈x", "🐈x🐈", None],
            "joined": ["a🍎bc", "中~", "~b", ""],
        }


def test_type_mismatches_fail_during_analysis() -> None:
    with Session() as session:
        session.createDataFrame({"t": ["invalid"], "d": [date(2001, 1, 1)]}).createOrReplaceTempView("v")
        for expression in (
            "datediff(d, t)",
            "date_add(d, 1.5)",
            "last_day(t)",
            "add_months(d)",
            "substring(t)",
            "lpad(t, d)",
        ):
            with pytest.raises(QueryError):
                session.sql(f"SELECT {expression} AS bad FROM v LIMIT 0").collect()
