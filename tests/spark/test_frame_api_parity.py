"""End-to-end equivalence tests for outer/cross joins, scalar functions, aggregates, Polars DSL, reshape, and CSV/JSON I/O."""

from __future__ import annotations

import json
import math
import statistics
from collections.abc import Iterator
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
import repark_dotnet as qe
from repark_dotnet import QueryError, Session, Window
from repark_dotnet.spark.sql import Row, SparkSession
from repark_dotnet.spark.sql import functions as SF


@pytest.fixture(autouse=True)
def _cleanup_implicit() -> Iterator[None]:
    yield
    qe.stop()


@pytest.mark.parametrize("spill", [False, True])
def test_right_full_and_cross_joins_in_memory_and_spill(tmp_path: Path, spill: bool) -> None:
    kwargs: dict[str, object] = (
        {"spill_directory": tmp_path, "max_memory_bytes": 128 << 10, "batch_size": 2} if spill else {}
    )
    with Session(**kwargs) as session:  # type: ignore[arg-type]
        left = session.createDataFrame(
            pa.table(
                {
                    "k": pa.array([1, 2, 2, None, 4], pa.int64()),
                    "lv": pa.array(["a", "b1", "b2", "lnull", "d"], pa.string()),
                }
            )
        )
        right = session.createDataFrame(
            pa.table(
                {
                    "k": pa.array([2, 3, None, 3], pa.int64()),
                    "rv": pa.array([20, 30, 99, 31], pa.int64()),
                }
            )
        )
        left.createOrReplaceTempView("l")
        right.createOrReplaceTempView("r")

        right_df = left.join(right, on="k", how="right").collect()
        right_sql = session.sql("SELECT * FROM l RIGHT OUTER JOIN r USING (k)").collect()
        expected_right = [
            {"k": 2, "lv": "b1", "rv": 20},
            {"k": 2, "lv": "b2", "rv": 20},
            {"k": 3, "lv": None, "rv": 30},
            {"k": 3, "lv": None, "rv": 31},
            {"k": None, "lv": None, "rv": 99},
        ]
        sort_key = lambda r: (r["k"] is None, r["k"] or 0, r["lv"] or "", r["rv"] or 0)
        assert sorted(right_df, key=sort_key) == sorted(expected_right, key=sort_key)
        assert sorted(right_sql, key=sort_key) == sorted(expected_right, key=sort_key)

        full_df = left.join(right, on="k", how="full").collect()
        full_sql = session.sql("SELECT * FROM l FULL OUTER JOIN r USING (k)").collect()
        expected_full = [
            {"k": 1, "lv": "a", "rv": None},
            {"k": 2, "lv": "b1", "rv": 20},
            {"k": 2, "lv": "b2", "rv": 20},
            {"k": 3, "lv": None, "rv": 30},
            {"k": 3, "lv": None, "rv": 31},
            {"k": 4, "lv": "d", "rv": None},
            {"k": None, "lv": "lnull", "rv": None},
            {"k": None, "lv": None, "rv": 99},
        ]
        assert sorted(full_df, key=sort_key) == sorted(expected_full, key=sort_key)
        assert sorted(full_sql, key=sort_key) == sorted(expected_full, key=sort_key)

        a = session.createDataFrame({"x": [1, 2]})
        b = session.createDataFrame({"y": ["p", "q", "r"]})
        a.createOrReplaceTempView("a")
        b.createOrReplaceTempView("b")
        expected_cross = [{"x": x, "y": y} for x in (1, 2) for y in ("p", "q", "r")]
        assert a.cross_join(b).collect() == expected_cross
        assert session.sql("SELECT * FROM a CROSS JOIN b").collect() == expected_cross
        empty_b = session.createDataFrame(pa.table({"y": pa.array([], pa.string())}))
        assert a.cross_join(empty_b).collect() == []


def test_polars_left_on_right_on_and_pyspark_expression_joins() -> None:
    with Session() as session:
        users = session.createDataFrame({"user_id": [1, 2, 3], "name": ["alice", "bob", "cara"]})
        orders = session.createDataFrame({"id": [2, 3, 4], "name": ["o2", "o3", "o4"], "amt": [10, 20, 30]})
        joined = users.join(orders, left_on="user_id", right_on="id", how="full", suffix="_ord")
        rows = sorted(joined.collect(), key=lambda r: r["user_id"])
        assert rows == [
            {"user_id": 1, "name": "alice", "name_ord": None, "amt": None},
            {"user_id": 2, "name": "bob", "name_ord": "o2", "amt": 10},
            {"user_id": 3, "name": "cara", "name_ord": "o3", "amt": 20},
            {"user_id": 4, "name": None, "name_ord": "o4", "amt": 30},
        ]

    with SparkSession.builder.create() as spark:
        a = spark.createDataFrame([(1, "x"), (2, "y"), (3, "z")], "uid LONG, label STRING")
        b = spark.createDataFrame([(2, 200), (3, 300), (4, 400)], "oid LONG, score LONG")
        # Both operand orders and outer modes preserve both key columns.
        expr_left = a.join(b, a.uid == b.oid, "left").orderBy("uid").collect()
        assert expr_left == [
            Row(uid=1, label="x", oid=None, score=None),
            Row(uid=2, label="y", oid=2, score=200),
            Row(uid=3, label="z", oid=3, score=300),
        ]
        expr_rev = a.join(b, b.oid == a.uid, "inner").orderBy("uid").collect()
        assert expr_rev == [Row(uid=2, label="y", oid=2, score=200), Row(uid=3, label="z", oid=3, score=300)]

        # Multi-key conjunctive expression join.
        m1 = spark.createDataFrame([(1, "a", 10), (1, "b", 20)], "k1 LONG, k2 STRING, v1 LONG")
        m2 = spark.createDataFrame([(1, "b", 99)], "r1 LONG, r2 STRING, v2 LONG")
        assert m1.join(m2, (m1.k1 == m2.r1) & (m1.k2 == m2.r2)).collect() == [
            Row(k1=1, k2="b", v1=20, r1=1, r2="b", v2=99)
        ]

        # crossJoin on Spark DataFrame.
        assert a.limit(2).crossJoin(b.limit(2)).count() == 4


def test_math_modulo_string_regex_and_calendar_functions() -> None:
    with SparkSession.builder.create() as spark:
        df = spark.createDataFrame(
            pa.table(
                {
                    "i": pa.array([-7, 10, None], pa.int64()),
                    "d": pa.array([-2.35, 3.65, None], pa.float64()),
                    "dec": pa.array([Decimal("-12.345"), Decimal("5.555"), None], pa.decimal128(10, 3)),
                    "s": pa.array(["  hello world  ", "a,b,c", None], pa.string()),
                    "dt": pa.array([date(2026, 3, 15), date(2026, 12, 31), None], pa.date32()),
                    "ts": pa.array(
                        [
                            datetime(2026, 3, 15, 14, 25, 39, tzinfo=timezone.utc),
                            datetime(2026, 12, 31, 23, 59, 58, tzinfo=timezone.utc),
                            None,
                        ],
                        pa.timestamp("us", tz="UTC"),
                    ),
                }
            )
        )
        df.createOrReplaceTempView("t")

        math_df = df.select(
            SF.abs("i").alias("abs_i"),
            (SF.col("i") % 4).alias("mod_i"),
            SF.ceil("d").alias("ceil_d"),
            SF.floor("d").alias("floor_d"),
            SF.round("d", 1).alias("round_d"),
            SF.round("dec", 2).alias("round_dec"),
            SF.sqrt(SF.abs("d")).alias("sqrt_d"),
            SF.pow(SF.abs("i"), 2).alias("pow_i"),
            SF.greatest(SF.col("i"), SF.lit(0), SF.lit(5)).alias("grt"),
            SF.least(SF.col("i"), SF.lit(0)).alias("lst"),
        ).collect()
        assert math_df[0].abs_i == 7 and math_df[0].mod_i == -3
        assert math_df[0].ceil_d == -2.0 and math_df[0].floor_d == -3.0 and math_df[0].round_d == -2.4
        assert math_df[0].round_dec == Decimal("-12.35")
        assert math_df[1].round_dec == Decimal("5.56")
        assert math.isclose(math_df[0].sqrt_d, math.sqrt(2.35))
        assert math_df[0].pow_i == 49.0
        assert math_df[0].grt == 5 and math_df[1].grt == 10 and math_df[2].grt == 5
        assert math_df[0].lst == -7 and math_df[1].lst == 0 and math_df[2].lst == 0

        # SQL math parity + exp/ln/log10 + divide-by-zero on modulo.
        sql_math = spark.sql(
            "SELECT ABS(i) AS a, i % 4 AS m, MOD(10, 3) AS m2, ROUND(d, 1) AS rd, "
            "EXP(0) AS e0, LN(1) AS l1, LOG10(100) AS l10, GREATEST(NULL, 3, 1) AS g FROM t"
        ).collect()
        assert sql_math[0].a == 7 and sql_math[0].m == -3 and sql_math[0].m2 == 1
        assert sql_math[0].rd == -2.4 and sql_math[0].e0 == 1.0 and sql_math[0].l1 == 0.0 and sql_math[0].l10 == 2.0
        assert sql_math[0].g == 3
        with pytest.raises(QueryError):
            spark.sql("SELECT 5 % 0 AS bad").collect()

        # String & regex functions (including split + size + element_at + explode!).
        str_rows = df.select(
            SF.ltrim("s").alias("lt"),
            SF.rtrim("s").alias("rt"),
            SF.reverse(SF.trim("s")).alias("rev"),
            SF.initcap(SF.trim("s")).alias("ic"),
            SF.replace(SF.trim("s"), "world", "repark").alias("rep"),
            SF.repeat(SF.lit("ab"), 3).alias("rpt"),
            SF.rlike("s", r"hello\s+world").alias("rl"),
            SF.regexp_replace("s", r"\s+", "_").alias("rrep"),
            SF.regexp_extract("s", r"(\w+)\s+(\w+)", 2).alias("rext"),
            SF.split("s", ",").alias("parts"),
            SF.size(SF.split("s", ",")).alias("nparts"),
            SF.element_at(SF.split("s", ","), 1).alias("p1"),
            SF.try_element_at(SF.split("s", ","), SF.lit(2)).alias("p2"),
        ).collect()
        assert str_rows[0].lt == "hello world  " and str_rows[0].rt == "  hello world"
        assert str_rows[0].rev == "dlrow olleh" and str_rows[0].ic == "Hello World"
        assert str_rows[0].rep == "hello repark" and str_rows[0].rpt == "ababab"
        assert str_rows[0].rl is True and str_rows[1].rl is False and str_rows[2].rl is None
        assert str_rows[0].rrep == "_hello_world_" and str_rows[0].rext == "world" and str_rows[1].rext == ""
        assert str_rows[0].p1 == "  hello world  " and str_rows[0].p2 is None
        assert (
            str_rows[1].parts == ["a", "b", "c"]
            and str_rows[1].nparts == 3
            and str_rows[1].p1 == "a"
            and str_rows[1].p2 == "b"
        )
        assert str_rows[2].parts is None

        exploded = df.select(SF.explode(SF.split("s", ",")).alias("tok")).filter(SF.col("tok") == "b").collect()
        assert exploded == [Row(tok="b")]

        # Calendar & temporal functions.
        cal = df.select(
            SF.dayofweek("dt").alias("dow"),
            SF.dayofyear("dt").alias("doy"),
            SF.quarter("dt").alias("q"),
            SF.weekofyear("dt").alias("woy"),
            SF.hour("ts").alias("h"),
            SF.minute("ts").alias("mi"),
            SF.second("ts").alias("sec"),
            SF.date_format("dt", "yyyy/MM/dd").alias("fmt"),
            SF.date_trunc("hour", "ts").alias("tr_h"),
            SF.to_date(SF.lit("2026-07-04")).alias("td"),
            SF.current_date().alias("cd"),
        ).collect()
        # 2026-03-15 is a Sunday -> Spark dayofweek == 1.
        assert cal[0].dow == 1 and cal[0].doy == 74 and cal[0].q == 1 and cal[0].woy == 11
        assert (cal[0].h, cal[0].mi, cal[0].sec) == (14, 25, 39)
        assert cal[0].fmt == "2026/03/15"
        assert cal[0].tr_h == datetime(2026, 3, 15, 14, 0, 0)
        assert cal[0].td == date(2026, 7, 4)
        assert isinstance(cal[0].cd, date)
        assert cal[2].dow is None and cal[2].h is None


def test_stddev_variance_first_last_and_partition_only_windows() -> None:
    with SparkSession.builder.create() as spark:
        df = spark.createDataFrame(
            [
                ("east", 10.0, Decimal("10.00")),
                ("east", 20.0, Decimal("20.00")),
                ("east", 30.0, Decimal("30.00")),
                ("west", 5.0, Decimal("5.00")),
            ],
            "team STRING, v DOUBLE, dec DECIMAL(10, 2)",
        )
        df.createOrReplaceTempView("metrics")
        stats = (
            df.groupBy("team")
            .agg(
                SF.stddev("v").alias("sd"),
                SF.stddev_pop("v").alias("sdp"),
                SF.variance("v").alias("vr"),
                SF.var_pop("v").alias("vrp"),
                SF.stddev("dec").alias("sd_dec"),
                SF.first("v").alias("f"),
                SF.last("v").alias("l"),
            )
            .orderBy("team")
            .collect()
        )
        assert math.isclose(stats[0].sd, statistics.stdev([10.0, 20.0, 30.0]))
        assert math.isclose(stats[0].sdp, statistics.pstdev([10.0, 20.0, 30.0]))
        assert math.isclose(stats[0].vr, statistics.variance([10.0, 20.0, 30.0]))
        assert math.isclose(stats[0].vrp, statistics.pvariance([10.0, 20.0, 30.0]))
        assert math.isclose(stats[0].sd_dec, statistics.stdev([10.0, 20.0, 30.0]))
        assert stats[0].f == 10.0 and stats[0].l == 30.0
        # Singleton group: sample variance/stddev are NULL, population are 0.0.
        assert stats[1].sd is None and stats[1].vr is None
        assert stats[1].sdp == 0.0 and stats[1].vrp == 0.0

        # Partition-only aggregate window (no ORDER BY) in both DataFrame API and SQL.
        win_df = (
            df.withColumn("team_total", SF.sum("v").over(Window.partitionBy("team")))
            .withColumn("grand_total", SF.sum("v").over(Window.partitionBy()))
            .orderBy("team", "v")
            .collect()
        )
        win_sql = spark.sql(
            "SELECT team, v, SUM(v) OVER (PARTITION BY team) AS team_total, SUM(v) OVER () AS grand_total "
            "FROM metrics ORDER BY team, v"
        ).collect()
        assert [(r.team, r.team_total, r.grand_total) for r in win_df] == [
            ("east", 60.0, 65.0),
            ("east", 60.0, 65.0),
            ("east", 60.0, 65.0),
            ("west", 5.0, 65.0),
        ]
        assert [(r.team, r.team_total, r.grand_total) for r in win_sql] == [
            ("east", 60.0, 65.0),
            ("east", 60.0, 65.0),
            ("east", 60.0, 65.0),
            ("west", 5.0, 65.0),
        ]


def test_polars_expression_dsl_selectors_and_frame_helpers() -> None:
    df = qe.from_arrow(
        pa.table(
            {
                "team": ["east", "east", "west"],
                "day": [1, 2, 1],
                "name": ["  Alice ", "  Bob  ", "  Cara "],
                "amount": pa.array([10.0, None, 25.0], pa.float64()),
                "ts": pa.array(
                    [
                        datetime(2026, 3, 16, 9, 30, 0, tzinfo=timezone.utc),  # Monday
                        datetime(2026, 3, 22, 15, 45, 0, tzinfo=timezone.utc),  # Sunday
                        datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
                    ],
                    pa.timestamp("us", tz="UTC"),
                ),
                "tags": pa.array([["x", "y"], ["z"], ["p", "q"]], pa.list_(pa.string())),
                "meta": pa.array(
                    [{"score": 5}, {"score": 8}, {"score": 2}], pa.struct([pa.field("score", pa.int64())])
                ),
            }
        )
    )

    # Polars .str, .dt, .list, .struct, .fill_null, .over(), and selectors.
    projected = df.select(
        qe.col("name").str.strip_chars().str.to_lowercase().alias("clean"),
        qe.col("name").str.strip_chars().str.slice(0, 3).alias("pfx"),
        qe.col("name").str.contains("Bob", literal=True).alias("is_bob"),
        qe.col("amount").fill_null(0.0).alias("amt"),
        qe.col("ts").dt.weekday().alias("iso_wd"),
        qe.col("ts").dt.strftime("%Y-%m-%d").alias("ymd"),
        qe.col("ts").dt.truncate("1h").alias("hr"),
        qe.col("tags").list.len().alias("n_tags"),
        qe.col("tags").list.first().alias("t0"),
        qe.col("tags").list.last().alias("tlast"),
        qe.col("meta").struct.field("score").alias("score"),
        qe.col("day").sum().over("team").alias("team_days"),
        qe.col("day").shift(1, fill_value=0).over("team", order_by="day").alias("prev_day"),
    ).sort("clean")
    rows = projected.to_dicts()
    assert rows[0]["clean"] == "alice" and rows[0]["pfx"] == "Ali" and rows[0]["is_bob"] is False
    assert rows[0]["iso_wd"] == 1 and rows[1]["iso_wd"] == 7  # Monday=1, Sunday=7
    assert (
        rows[0]["ymd"] == "2026-03-16" and rows[0]["n_tags"] == 2 and rows[0]["t0"] == "x" and rows[0]["tlast"] == "y"
    )
    assert rows[0]["score"] == 5 and rows[0]["team_days"] == 3 and rows[0]["prev_day"] == 0
    assert rows[1]["clean"] == "bob" and rows[1]["amt"] == 0.0 and rows[1]["prev_day"] == 1

    # Column-method group_by aggregations.
    grouped = (
        df.group_by("team")
        .agg(
            qe.col("day").sum().alias("s"),
            qe.col("day").mean().alias("m"),
            qe.col("day").n_unique().alias("u"),
        )
        .sort("team")
        .to_dicts()
    )
    assert grouped == [{"team": "east", "s": 3, "m": 1.5, "u": 2}, {"team": "west", "s": 1, "m": 1.0, "u": 1}]

    # Selectors, explode, drop_duplicates, select_expr, null_count, tail, slice, iter_rows, shape.
    assert df.select(qe.all()).columns == df.columns
    assert "tags" not in df.select(qe.exclude("tags", "meta")).columns
    assert df.select("team", "tags").explode("tags").count() == 5
    assert df.select("team", "day").drop_duplicates(subset=["team"]).count() == 2
    assert df.select_expr("team", "day * 10 AS d10").sort("team", "d10").to_dicts() == [
        {"team": "east", "d10": 10},
        {"team": "east", "d10": 20},
        {"team": "west", "d10": 10},
    ]
    assert df.null_count().to_dicts() == [{"team": 0, "day": 0, "name": 0, "amount": 1, "ts": 0, "tags": 0, "meta": 0}]
    assert df.select("team", "day").tail(2).to_dicts() == [{"team": "east", "day": 2}, {"team": "west", "day": 1}]
    assert df.select("team", "day").slice(1, 2).to_dicts() == [{"team": "east", "day": 2}, {"team": "west", "day": 1}]
    assert list(df.select("team", "day").iter_rows()) == [("east", 1), ("east", 2), ("west", 1)]
    assert df.shape == (3, 7) and df.height == 3 and df.width == 7

    # union_by_name with missing columns.
    u1 = qe.from_dicts([{"a": 1, "b": "x"}])
    u2 = qe.from_dicts([{"b": "y", "c": 2.5}])
    assert u1.union_by_name(u2, allow_missing_columns=True).to_dicts() == [
        {"a": 1, "b": "x", "c": None},
        {"a": None, "b": "y", "c": 2.5},
    ]


def test_pivot_unpivot_describe_summary_replace_and_tail() -> None:
    with SparkSession.builder.create() as spark:
        sales = spark.createDataFrame(
            [
                ("east", "Q1", 10),
                ("east", "Q2", 20),
                ("east", "Q1", 5),
                ("west", "Q2", 30),
            ],
            "team STRING, quarter STRING, amount LONG",
        )
        pivoted = sales.groupBy("team").pivot("quarter").sum("amount").orderBy("team").collect()
        assert pivoted == [Row(team="east", Q1=15, Q2=20), Row(team="west", Q1=None, Q2=30)]

        pivoted_explicit = sales.groupBy("team").pivot("quarter", ["Q2", "Q3"]).count().orderBy("team").collect()
        assert pivoted_explicit == [Row(team="east", Q2=1, Q3=0), Row(team="west", Q2=1, Q3=0)]

        # Unpivot / melt round-trip back to long form.
        wide = spark.createDataFrame([("east", 15, 20), ("west", 0, 30)], "team STRING, Q1 LONG, Q2 LONG")
        melted = wide.unpivot(["team"], ["Q1", "Q2"], "quarter", "amount").orderBy("team", "quarter").collect()
        assert melted == [
            Row(team="east", quarter="Q1", amount=15),
            Row(team="east", quarter="Q2", amount=20),
            Row(team="west", quarter="Q1", amount=0),
            Row(team="west", quarter="Q2", amount=30),
        ]

        # describe / summary / na.replace / tail.
        desc = sales.describe("amount").collect()
        assert [r.summary for r in desc] == ["count", "mean", "stddev", "min", "max"]
        assert desc[0].amount == "4" and desc[3].amount == "5" and desc[4].amount == "30"
        assert [r.summary for r in sales.summary("count", "max").collect()] == ["count", "max"]

        replaced = sales.replace({"east": "EAST", "west": "WEST"}).orderBy("team", "amount").collect()
        assert [r.team for r in replaced] == ["EAST", "EAST", "EAST", "WEST"]
        assert sales.selectExpr("team", "amount * 2 AS doubled").tail(2) == [
            Row(team="east", doubled=10),
            Row(team="west", doubled=60),
        ]


def test_csv_and_json_streaming_io_for_polars_and_pyspark(tmp_path: Path) -> None:
    csv_path = tmp_path / "orders.csv"
    tsv_path = tmp_path / "orders.tsv"
    ndjson_path = tmp_path / "orders.ndjson"
    array_json_path = tmp_path / "orders.json"

    df = qe.from_dicts([{"id": 1, "team": "east", "amount": 12.5}, {"id": 2, "team": "west", "amount": 7.0}])
    df.write_csv(csv_path)
    with pytest.raises(FileExistsError):
        df.write_csv(csv_path)
    df.write_csv(csv_path, overwrite=True)
    assert qe.read_csv(csv_path).to_pylist() == df.to_dicts()
    assert qe.scan_csv(csv_path).filter(qe.col("id") == 2).to_dicts() == [{"id": 2, "team": "west", "amount": 7.0}]

    df.write_csv(tsv_path, separator="\t", header=False)
    assert qe.read_csv(tsv_path, has_header=False, separator="\t").num_rows == 2

    df.write_ndjson(ndjson_path)
    assert qe.read_ndjson(ndjson_path).to_pylist() == df.to_dicts()

    array_json_path.write_text(json.dumps(df.to_dicts()), encoding="utf-8")
    assert qe.read_json(array_json_path).to_pylist() == df.to_dicts()

    # PySpark reader & writer parity (including qe.read.csv / qe.read.json).
    assert qe.read.csv(csv_path, header=True).orderBy("id").collect() == [
        Row(id=1, team="east", amount=12.5),
        Row(id=2, team="west", amount=7.0),
    ]
    assert qe.read.format("csv").option("header", True).load(csv_path).count() == 2
    no_header = qe.read.csv(tsv_path, header=False, sep="\t")
    assert no_header.columns == ["_c0", "_c1", "_c2"]
    all_str = qe.read.csv(csv_path, header=True, inferSchema=False)
    assert all(dtype == "string" for _, dtype in all_str.dtypes)

    assert qe.read.json(ndjson_path).orderBy("id").collect() == [
        Row(id=1, team="east", amount=12.5),
        Row(id=2, team="west", amount=7.0),
    ]
    spark_out_csv = tmp_path / "spark_out.csv"
    spark_out_json = tmp_path / "spark_out.json"
    qe.read.csv(csv_path, header=True).write.mode("overwrite").csv(spark_out_csv, header=True)
    qe.read.csv(spark_out_csv, header=True).write.format("json").mode("overwrite").save(spark_out_json)
    assert qe.read.json(spark_out_json).count() == 2
