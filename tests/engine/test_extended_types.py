from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


def test_decimal128_full_width_gather_and_parquet(tmp_path: Path) -> None:
    price = pa.decimal128(38, 6)
    money = [
        Decimal("12345678901234567890123456789012.123456"),
        Decimal("-10.500000"),
        Decimal("-99999999999999999999999999999999.999999"),
        None,
        Decimal("0.000001"),
    ]
    data = pa.table({"keep": [True, False, True, False, True], "x": pa.array(money, price)})
    path = tmp_path / "money.parquet"
    pq.write_table(data, path)
    with Session() as session:
        for frame in (session.createDataFrame(data), session.read.parquet(path)):
            filtered = frame.filter(frame["keep"]).select("x").orderBy("x").toArrow()
            assert filtered.schema.field("x").type == price
            assert filtered.column("x").to_pylist() == [money[2], money[4], money[0]]
            assert frame.agg(F.min("x").alias("lo"), F.max("x").alias("hi")).collect() == [
                {"lo": money[2], "hi": money[0]}
            ]


def test_decimal_exact_arithmetic_sum_average_and_overflow() -> None:
    with Session(batch_size=2) as session:
        money = pa.array([Decimal("99999999999999.001"), Decimal("-99999999999998.999"), None], pa.decimal128(18, 3))
        frame = session.createDataFrame(pa.table({"a": money}))
        agg = frame.agg(F.sum("a").alias("s"), F.avg("a").alias("m")).toArrow()
        assert agg.schema.types == [pa.decimal128(28, 3), pa.decimal128(22, 7)]
        assert agg.to_pylist() == [{"s": Decimal("0.002"), "m": Decimal("0.0010000")}]
        assert frame.filter(frame["a"] < Decimal("-10.00")).count() == 1
        frame.createOrReplaceTempView("t")
        calc = session.sql("SELECT a + 1 AS a1, a * -2.10BD AS a2 FROM t LIMIT 1").toArrow()
        assert calc.schema.types == [pa.decimal128(19, 3), pa.decimal128(22, 5)]
        assert calc.to_pylist() == [{"a1": Decimal("100000000000000.001"), "a2": Decimal("-209999999999997.90210")}]
        huge = Decimal("9" * 38)
        big = session.createDataFrame(pa.table({"n": pa.array([huge, huge], pa.decimal128(38, 0))}))
        for action in [big.select((big["n"] + 1).alias("v")), big.agg(F.sum("n"))]:
            with pytest.raises(QueryError) as failure:
                action.collect()
            assert failure.value.code == "numeric_overflow"
        with pytest.raises(QueryError, match="Decimal operation"):
            frame.select(frame["a"] + 0.5).collect()


@pytest.mark.parametrize("spill", [False, True])
def test_decimal_average_checks_final_sum_before_division(tmp_path: Path, spill: bool) -> None:
    maximum = Decimal("0." + "9" * 38)
    negative = maximum.copy_negate()
    with Session(
        batch_size=1, max_state_rows=1 if spill else 100, spill_directory=tmp_path if spill else None
    ) as session:
        table = pa.table({"k": ["one"] * 4, "v": pa.array([maximum, None, maximum, negative], pa.decimal128(38, 38))})
        df = session.createDataFrame(table)
        for query in (df.agg(F.avg("v")), df.groupBy("k").agg(F.avg("v"))):
            assert query.toArrow().column(-1).to_pylist() == [Decimal("0." + "3" * 38)]
        for query in (
            df.filter(df["v"] > Decimal(0)).agg(F.avg("v")),
            df.filter(df["v"] > Decimal(0)).groupBy("k").agg(F.avg("v")),
        ):
            with pytest.raises(QueryError) as error:
                query.collect()
            assert error.value.code == "numeric_overflow"
        assert list(tmp_path.iterdir()) == []


def test_unary_minus_preserves_decimal_precision_and_integer_overflow() -> None:
    maximum = Decimal("0." + "9" * 38)
    unit = Decimal("1e-38")
    with Session() as session:
        df = session.createDataFrame(
            pa.table(
                {
                    "v": pa.array([maximum, unit, None], pa.decimal128(38, 38)),
                    "i": pa.array([-(2**31), 0, None], pa.int32()),
                }
            )
        )
        df.createOrReplaceTempView("prices")
        for query in (session.sql("SELECT -v AS n FROM prices"), df.select((-df["v"]).alias("n"))):
            out = query.toArrow()
            assert out.schema.types == [pa.decimal128(38, 38)]
            assert out["n"].to_pylist() == [maximum.copy_negate(), unit.copy_negate(), None]
        nulls = session.sql("SELECT -NULL AS n FROM prices").toArrow()
        assert nulls.schema.types == [pa.float64()]
        assert nulls["n"].null_count == 3
        with pytest.raises(QueryError) as error:
            session.sql("SELECT -i AS n FROM prices").collect()
        assert error.value.code == "numeric_overflow"


def test_temporal_literals_precision_timezone_and_timestamp_units() -> None:
    with Session() as session:
        data = pa.table(
            {
                "ns": pa.array([-1001, -1000, -999, None, 1577836800000000001], pa.timestamp("ns", "America/New_York")),
                "day": pa.array([None, date(1960, 2, 29), date(2000, 2, 29), None, date(2020, 1, 1)]),
            }
        )
        frame = session.createDataFrame(data)
        instant = datetime(1970, 1, 1, 0, 59, 59, 999999, tzinfo=timezone(timedelta(hours=1)))
        assert frame.filter(frame["ns"] == instant).toArrow()["ns"].cast(pa.int64()).to_pylist() == [-1000]
        result = frame.filter(frame["day"] >= date(2000, 2, 29)).orderBy("ns").toArrow()
        assert result.schema.types == data.schema.types
        assert result["ns"].cast(pa.int64()).to_pylist() == [-999, 1577836800000000001]
        literal = frame.limit(1).select(F.lit(instant).alias("ts"), F.lit(date(1969, 12, 31)).alias("d")).toArrow()
        assert literal.schema.types == [pa.timestamp("us", "UTC"), pa.date32()]
        assert literal["ts"].cast(pa.int64()).to_pylist() == [-1]
        with pytest.raises(QueryError, match="aware or two naive"):
            frame.filter(frame["ns"] >= datetime(1970, 1, 1)).collect()
        naive = session.createDataFrame(pa.table({"x": pa.array([-(2**60), 2**60], pa.timestamp("s"))}))
        assert naive.filter(naive["x"] > datetime(2020, 1, 1)).toArrow()["x"].cast(pa.int64()).to_pylist() == [2**60]


@pytest.mark.parametrize("spill", [False, True])
def test_group_sort_join_on_logical_fields_with_nulls_and_spill(tmp_path: Path, spill: bool) -> None:
    schema = pa.schema([("k", pa.decimal128(12, 3)), ("date", pa.date32()), ("ts", pa.timestamp("ms", "UTC"))])
    table = pa.table(
        {
            "k": [Decimal("1.125"), Decimal("1.125"), None, Decimal("-8.000")],
            "date": [date(2026, 2, 2), None, date(1900, 2, 20), None],
            "ts": [1000, None, None, -2],
        },
        schema=schema,
    )
    with Session(batch_size=2, max_state_rows=2 if spill else 100, spill_directory=tmp_path if spill else None) as s:
        df = s.createDataFrame(table)
        grouped = (
            df.groupBy("k")
            .agg(F.count("*").alias("n"), F.sum("k").alias("total"), F.min("ts").alias("first"))
            .orderBy("k")
            .toArrow()
        )
        assert grouped["n"].to_pylist() == [1, 1, 2]
        assert grouped["total"].to_pylist() == [None, Decimal("-8"), Decimal("2.250")]
        assert grouped["first"].cast(pa.int64()).to_pylist() == [None, -2, 1000]
        partners = s.createDataFrame(
            pa.table({"k": pa.array([Decimal("1.125"), None], schema.field("k").type), "right": ["hit", "null"]})
        )
        joined = df.join(partners, "k", "left").orderBy("ts", "k").toArrow()
        assert joined.schema.types == [*schema.types, pa.string()]
        assert sorted(v for v in joined["right"].to_pylist() if v is not None) == ["hit", "hit"]
        assert df.unionAll(df).count() == 8


@pytest.mark.parametrize(
    "left_type,right_type",
    [
        (pa.decimal128(6, 2), pa.decimal128(6, 3)),
        (pa.decimal128(6, 2), pa.decimal128(7, 2)),
        (pa.timestamp("ns", "UTC"), pa.timestamp("ms", "UTC")),
        (pa.timestamp("ns", "UTC"), pa.timestamp("ns", "America/Chicago")),
    ],
)
def test_incompatible_binary_schema_cannot_reinterpret_physical_values(
    left_type: pa.DataType, right_type: pa.DataType
) -> None:
    with Session() as s:
        left = s.createDataFrame(pa.table({"k": pa.array([None], left_type)}))
        right = s.createDataFrame(pa.table({"k": pa.array([None], right_type)}))
        for query in (left.join(right, "k"), left.unionAll(right)):
            with pytest.raises(QueryError, match="types"):
                query.explain()


def test_sql_typed_literals_and_invalid_input() -> None:
    with Session() as s:
        s.createDataFrame({"x": [1]}).createOrReplaceTempView("t")
        result = s.sql("""SELECT -.125BD AS d, 12.30e2BD AS i,
            DATE '2000-02-29' AS leap, TIMESTAMP '1969-12-31 18:59:59.999999-05:00' AS ts FROM t""").toArrow()
        assert result.schema.types == [pa.decimal128(3, 3), pa.decimal128(4, 0), pa.date32(), pa.timestamp("us", "UTC")]
        assert result["ts"].cast(pa.int64()).to_pylist() == [-1]
        for invalid in ["1e2147483647BD", "DATE '1900-02-29'", "TIMESTAMP '2026-04-01T12:00:00.123456789'"]:
            with pytest.raises(QueryError):
                s.sql(f"SELECT {invalid} AS v FROM t").collect()
