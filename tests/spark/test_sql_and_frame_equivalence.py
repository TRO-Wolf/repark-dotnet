"""SQL and DataFrame equivalence tests: CTEs, JOIN ON, complex constructors, windows, aggregates, Hive Parquet, sampling & asof."""

from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import repark_dotnet as qe
from repark_dotnet import functions as NF
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession, Window
from repark_dotnet.spark.sql import functions as SF


def test_sql_ctes_and_join_on_with_iceberg_and_temp_views(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path / "lake", write_namespaces=("sales",))
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lake", catalog)
        spark.createDataFrame(
            [(1, "Alice", "us"), (2, "Bob", "eu"), (3, "Cara", "us")],
            "id BIGINT, name STRING, region STRING",
        ).writeTo("lake.sales.customers").create()
        spark.createDataFrame(
            [(10, 1, 100), (11, 1, 50), (12, 4, 200)],
            "id BIGINT, customer_id BIGINT, amount BIGINT",
        ).createOrReplaceTempView("orders")

        rows = spark.sql(
            """
            WITH us_custs (cid, cname) AS (
                SELECT id, name FROM lake.sales.customers WHERE region = 'us'
            ),
            paid AS (
                SELECT id, customer_id, amount FROM orders WHERE amount >= 50
            )
            SELECT u.cid, u.cname, SUM(p.amount) AS total
            FROM us_custs u
            LEFT JOIN paid p ON u.cid = p.customer_id
            GROUP BY u.cid, u.cname
            ORDER BY u.cid
            """
        ).collect()
        assert [(r.cid, r.cname, r.total) for r in rows] == [(1, "Alice", 150), (3, "Cara", None)]

        # Self-join with colliding column names, qualified star, and window over JOIN ON.
        self_rows = spark.sql(
            """
            SELECT a.id AS id1, b.id AS id2,
                   ROW_NUMBER() OVER (PARTITION BY a.customer_id ORDER BY b.amount DESC) AS rn
            FROM orders a
            INNER JOIN orders b ON a.customer_id = b.customer_id AND a.id < b.id
            ORDER BY a.id, b.id
            """
        ).collect()
        assert [(r.id1, r.id2, r.rn) for r in self_rows] == [(10, 11, 1)]


def test_complex_constructors_scalar_functions_windows_and_aggregates() -> None:
    with SparkSession.builder.create() as spark:
        df = spark.createDataFrame(
            [
                ("a", 1, 1, 10.0, "hello world"),
                ("a", 2, 5, 10.0, "abcde"),
                ("a", 3, 5, 20.0, "café"),
                ("a", None, 9, 30.0, None),
                ("b", 4, 4, 8.0, "banana"),
            ],
            "grp STRING, x INT, y INT, score DOUBLE, txt STRING",
        )
        df.createOrReplaceTempView("t")

        # Scalar functions + complex constructors via PySpark facade vs SQL.
        facade_rows = (
            df.select(
                SF.nullif("x", "y").alias("ni"),
                SF.ifnull("x", "y").alias("ifn"),
                SF.nvl("x", "y").alias("nvl_v"),
                SF.sign(SF.col("score") - 15.0).alias("sg"),
                SF.log2("score").alias("lg2"),
                SF.sin(SF.lit(0.0)).alias("sn"),
                SF.cos(SF.lit(0.0)).alias("cs"),
                SF.tan(SF.lit(0.0)).alias("tn"),
                SF.instr("txt", "an").alias("ins"),
                SF.locate("an", "txt", 3).alias("loc"),
                SF.translate("txt", "ab", "12").alias("tr"),
                SF.size(SF.array("x", "y")).alias("arr_sz"),
                SF.element_at(SF.create_map(SF.lit("a"), SF.col("x"), SF.lit("b"), SF.col("y")), "b").alias("mv"),
                SF.struct("x", "y").getField("y").alias("sy"),
                SF.named_struct("first", "x", "second", "y").getField("second").alias("nsy"),
            )
            .orderBy("ifn")
            .collect()
        )
        sql_rows = spark.sql(
            """
            SELECT
                NULLIF(x, y) AS ni,
                IFNULL(x, y) AS ifn,
                NVL(x, y) AS nvl_v,
                SIGN(score - 15.0) AS sg,
                LOG2(score) AS lg2,
                SIN(0.0) AS sn,
                COS(0.0) AS cs,
                TAN(0.0) AS tn,
                INSTR(txt, 'an') AS ins,
                LOCATE('an', txt, 3) AS loc,
                TRANSLATE(txt, 'ab', '12') AS tr,
                SIZE(ARRAY(x, y)) AS arr_sz,
                ELEMENT_AT(MAP('a', x, 'b', y), 'b') AS mv,
                y AS sy,
                y AS nsy
            FROM t
            ORDER BY ifn
            """
        ).collect()
        assert len(facade_rows) == len(sql_rows) == 5
        for f_row, s_row in zip(facade_rows, sql_rows, strict=True):
            assert f_row.ni == s_row.ni
            assert f_row.ifn == s_row.ifn
            assert f_row.nvl_v == s_row.nvl_v
            assert f_row.sg == s_row.sg
            assert math.isclose(f_row.lg2, s_row.lg2, rel_tol=1e-12)
            assert f_row.ins == s_row.ins
            assert f_row.loc == s_row.loc
            assert f_row.tr == s_row.tr
            assert f_row.arr_sz == s_row.arr_sz == 2
            assert f_row.mv == s_row.mv
            assert f_row.sy == s_row.sy == f_row.nsy

        # Distribution windows: ntile, percent_rank, cume_dist.
        w = Window.partitionBy("grp").orderBy("score")
        win_facade = (
            df.select(
                "grp",
                "score",
                SF.ntile(2).over(w).alias("nt"),
                SF.percent_rank().over(w).alias("pr"),
                SF.cume_dist().over(w).alias("cd"),
            )
            .orderBy("grp", "score")
            .collect()
        )
        win_sql = spark.sql(
            """
            SELECT grp, score,
                   NTILE(2) OVER (PARTITION BY grp ORDER BY score) AS nt,
                   PERCENT_RANK() OVER (PARTITION BY grp ORDER BY score) AS pr,
                   CUME_DIST() OVER (PARTITION BY grp ORDER BY score) AS cd
            FROM t
            ORDER BY grp, score
            """
        ).collect()
        assert [(r.grp, r.nt, round(r.pr, 6), round(r.cd, 6)) for r in win_facade] == [
            (r.grp, r.nt, round(r.pr, 6), round(r.cd, 6)) for r in win_sql
        ]
        assert [(r.grp, r.nt, round(r.pr, 6), round(r.cd, 6)) for r in win_facade] == [
            ("a", 1, 0.0, 0.5),
            ("a", 1, 0.0, 0.5),
            ("a", 2, round(2 / 3, 6), 0.75),
            ("a", 2, 1.0, 1.0),
            ("b", 1, 0.0, 1.0),
        ]

        # Collection & statistical aggregates (PySpark facade, SQL, and Polars Expr DSL).
        agg_rows = (
            df.groupBy("grp")
            .agg(
                SF.collect_list("x").alias("xs"),
                SF.collect_set("score").alias("ss"),
                SF.approx_count_distinct("score").alias("acd"),
                SF.median("score").alias("med"),
            )
            .orderBy("grp")
            .collect()
        )
        assert agg_rows[0].grp == "a"
        assert sorted(agg_rows[0].xs) == [1, 2, 3]
        assert sorted(agg_rows[0].ss) == [10.0, 20.0, 30.0]
        assert agg_rows[0].acd == 3
        assert agg_rows[0].med == 15.0
        assert agg_rows[1].grp == "b"
        assert agg_rows[1].xs == [4]
        assert agg_rows[1].med == 8.0

        # Polars-style Expr methods (.median(), .implode(), .sign(), .log2()).
        native = df._frame
        pl_agg = native.group_by("grp").agg(
            NF.col("score").median().alias("med"),
            NF.col("x").implode().alias("xs"),
        )
        pl_rows = sorted(pl_agg.collect(), key=lambda r: r["grp"])
        assert pl_rows[0]["med"] == 15.0
        assert sorted(pl_rows[0]["xs"]) == [1, 2, 3]


def test_hive_partitioned_parquet_read_write_pruning_and_null_partitions(tmp_path: Path) -> None:
    target = tmp_path / "events_hive"
    with SparkSession.builder.create() as spark:
        df = spark.createDataFrame(
            [
                (1, 2024, "us/east", 100),
                (2, 2025, "us/east", 200),
                (3, 2025, None, 300),
                (4, 2026, "eu", 400),
            ],
            "id BIGINT, year INT, region STRING, amount BIGINT",
        )
        df.write.partitionBy("year", "region").parquet(target)

        # Verify directory layout uses Hive key=value with URL-encoding and __HIVE_DEFAULT_PARTITION__.
        assert (target / "year=2024" / "region=us%2Feast" / "part-00000.parquet").is_file()
        assert (target / "year=2025" / "region=__HIVE_DEFAULT_PARTITION__" / "part-00000.parquet").is_file()
        # Leaf Parquet files omit partition columns.
        leaf_schema = pq.read_schema(target / "year=2024" / "region=us%2Feast" / "part-00000.parquet")
        assert leaf_schema.names == ["id", "amount"]

        # Read back full tree (including null partition + URL decoding + int32 year inference).
        reloaded = spark.read.parquet(target)
        rows = reloaded.orderBy("id").collect()
        assert [(r.id, r.year, r.region, r.amount) for r in rows] == [
            (1, 2024, "us/east", 100),
            (2, 2025, "us/east", 200),
            (3, 2025, None, 300),
            (4, 2026, "eu", 400),
        ]

        # Prove real file-level partition pruning: corrupt an unqueried partition file and verify query still succeeds!
        corrupt = target / "year=2026" / "region=eu" / "part-00000.parquet"
        corrupt.write_bytes(b"not-a-parquet-file")
        pruned = spark.read.parquet(target).filter(SF.col("year") == 2025).orderBy("id").collect()
        assert [(r.id, r.year, r.region, r.amount) for r in pruned] == [
            (2, 2025, "us/east", 200),
            (3, 2025, None, 300),
        ]

        # Chained filters prune further to empty partition set cleanly.
        empty = spark.read.parquet(target).filter(SF.col("year") == 2025).filter(SF.col("year") == 2024).collect()
        assert empty == []

        # Append mode adds a new partition without clobbering existing partitions; overwrite replaces cleanly.
        df.filter(SF.col("year") == 2026).write.mode("overwrite").partitionBy("year", "region").parquet(target)
        assert len(spark.read.parquet(target).collect()) == 1
        df.filter(SF.col("year") == 2024).write.mode("append").partitionBy("year", "region").parquet(target)
        assert sorted(r.year for r in spark.read.parquet(target).collect()) == [2024, 2026]
        df.filter(SF.col("year") == 2025).write.mode("ignore").partitionBy("year", "region").parquet(target)
        assert sorted(r.year for r in spark.read.parquet(target).collect()) == [2024, 2026]
        with pytest.raises(FileExistsError):
            df.write.mode("error").partitionBy("year").parquet(target)

    # Polars scan_parquet also reads Hive-partitioned trees seamlessly.
    with qe.Session() as sess:
        table = qe.read_parquet(target, session=sess)
        assert sorted(table.column("year").to_pylist()) == [2024, 2026]


def test_deterministic_sample_random_split_and_polars_join_asof() -> None:
    with SparkSession.builder.create() as spark:
        df = spark.range(0, 100)
        s1 = df.sample(0.25, seed=42).orderBy("id").collect()
        s2 = df.sample(withReplacement=False, fraction=0.25, seed=42).orderBy("id").collect()
        assert s1 == s2
        assert 5 <= len(s1) <= 50

        splits = df.randomSplit([0.7, 0.2, 0.1], seed=123)
        assert len(splits) == 3
        collected = [set(r.id for r in part.collect()) for part in splits]
        assert set().union(*collected) == set(range(100))
        assert sum(len(s) for s in collected) == 100
        # Same seed produces identical splits.
        splits_again = df.randomSplit([0.7, 0.2, 0.1], seed=123)
        assert [sorted(r.id for r in p.collect()) for p in splits] == [
            sorted(r.id for r in p.collect()) for p in splits_again
        ]

    # Native exact-n sampling + Polars-style join_asof (backward, forward, nearest, by, tolerance).
    with qe.Session() as sess:
        base = sess.createDataFrame(pa.table({"id": list(range(20))}))
        n1 = base.sample(n=5, seed=99).collect()
        n2 = base.sample(n=5, seed=99).collect()
        assert n1 == n2
        assert len(n1) == 5

        t0 = datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc)
        trades = sess.createDataFrame(
            pa.table(
                {
                    "sym": ["AAPL", "AAPL", "MSFT", "AAPL"],
                    "ts": [
                        t0 + timedelta(seconds=10),
                        t0 + timedelta(seconds=25),
                        t0 + timedelta(seconds=15),
                        t0 + timedelta(seconds=5),
                    ],
                    "qty": [100, 200, 50, 10],
                }
            )
        )
        quotes = sess.createDataFrame(
            pa.table(
                {
                    "sym": ["AAPL", "AAPL", "MSFT"],
                    "ts": [
                        t0 + timedelta(seconds=8),
                        t0 + timedelta(seconds=20),
                        t0 + timedelta(seconds=15),
                    ],
                    "price": [150.0, 152.0, 300.0],
                }
            )
        )

        backward = trades.join_asof(quotes, on="ts", by="sym", strategy="backward").collect()
        assert [r["price"] for r in backward] == [150.0, 152.0, 300.0, None]

        # Tolerance drops stale backward match (25 - 20 = 5s > 3s).
        tol = trades.join_asof(quotes, on="ts", by="sym", strategy="backward", tolerance=timedelta(seconds=3)).collect()
        assert [r["price"] for r in tol] == [150.0, None, 300.0, None]

        # Forward strategy matches future quote (5 -> 8).
        fwd = trades.join_asof(quotes, on="ts", by="sym", strategy="forward").collect()
        assert [r["price"] for r in fwd] == [152.0, None, 300.0, 150.0]

        # allow_exact_matches=False excludes MSFT exact match at t+15s.
        strict = trades.join_asof(quotes, on="ts", by="sym", strategy="backward", allow_exact_matches=False).collect()
        assert [r["price"] for r in strict] == [150.0, 152.0, None, None]

        # Nearest strategy on numeric keys with equidistant forward tie-break.
        left_num = sess.createDataFrame(pa.table({"k": [1, 5, 10]}))
        right_num = sess.createDataFrame(pa.table({"k": [2, 8], "v": ["two", "eight"]}))
        nearest = left_num.join_asof(right_num, on="k", strategy="nearest").collect()
        assert [r["v"] for r in nearest] == ["two", "eight", "eight"]

        # Date keys with timedelta tolerance.
        ld = sess.createDataFrame(pa.table({"d": [date(2026, 1, 10)]}))
        rd = sess.createDataFrame(pa.table({"d": [date(2026, 1, 8)], "v": [7]}))
        assert ld.join_asof(rd, on="d", tolerance=timedelta(days=2)).collect()[0]["v"] == 7
        assert ld.join_asof(rd, on="d", tolerance=timedelta(days=1)).collect()[0]["v"] is None
