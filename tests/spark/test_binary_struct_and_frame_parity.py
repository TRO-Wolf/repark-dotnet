"""Tests for BinaryType/StructType SQL & DataFrame ops and expanded Polars/PySpark Frame parity."""

from __future__ import annotations

import math

import pyarrow as pa
import pytest
import repark_dotnet as qe
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import Row, SparkSession
from repark_dotnet.spark.sql import functions as SF
from repark_dotnet.spark.sql.errors import AnalysisException


def test_binary_sql_and_dataframe_operations_end_to_end() -> None:
    with SparkSession.builder.appName("binary-parity").getOrCreate() as spark:
        left_tbl = pa.table(
            {
                "id": pa.array([1, 2, 3, 4, 5, 6], type=pa.int32()),
                "k": pa.array([None, b"", b"\x00\x01", b"\x00\xff", b"\x01\x00", b"\x00\xff"], type=pa.binary()),
                "v": pa.array([10, 20, 30, 40, 50, 60], type=pa.int32()),
            }
        )
        right_tbl = pa.table(
            {
                "k": pa.array([None, b"", b"\x00\xff", b"\xfe"], type=pa.binary()),
                "tag": pa.array(["rn", "rempty", "r00ff", "rfe"], type=pa.string()),
            }
        )
        left = spark._session.createDataFrame(left_tbl)
        right = spark._session.createDataFrame(right_tbl)
        left.createOrReplaceTempView("lb")
        right.createOrReplaceTempView("rb")

        # SQL GROUP BY + ORDER BY + aggregates + hex literals
        grouped = spark.sql(
            "SELECT k, COUNT(*) AS cnt, SUM(v) AS sv FROM lb GROUP BY k ORDER BY k ASC NULLS FIRST"
        ).collect()
        assert [(r.k, r.cnt, r.sv) for r in grouped] == [
            (None, 1, 10),
            (b"", 1, 20),
            (b"\x00\x01", 1, 30),
            (b"\x00\xff", 2, 100),
            (b"\x01\x00", 1, 50),
        ]

        aggs = spark.sql(
            "SELECT MIN(k) AS mn, MAX(k) AS mx, COUNT(DISTINCT k) AS cd, SIZE(COLLECT_SET(k)) AS cs FROM lb"
        ).collect()[0]
        assert (aggs.mn, aggs.mx, aggs.cd, aggs.cs) == (b"", b"\x01\x00", 4, 4)

        # DataFrame lit(bytes) filter + cast
        filtered = left.filter(F.col("k") < F.lit(b"\x01\x00")).orderBy("k").select("id", "k").collect()
        assert [(r["id"], r["k"]) for r in filtered] == [
            (2, b""),
            (3, b"\x00\x01"),
            (4, b"\x00\xff"),
            (6, b"\x00\xff"),
        ]

        # Joins (NULL does not match NULL)
        joined = spark.sql("SELECT lb.id, rb.tag FROM lb INNER JOIN rb ON lb.k = rb.k ORDER BY lb.id").collect()
        assert [(r.id, r.tag) for r in joined] == [(2, "rempty"), (4, "r00ff"), (6, "r00ff")]

        # Set operations + window
        inter = spark.sql("SELECT k FROM lb INTERSECT SELECT k FROM rb ORDER BY k ASC NULLS FIRST").collect()
        assert [r.k for r in inter] == [None, b"", b"\x00\xff"]

        win = spark.sql("SELECT id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) AS rn FROM lb ORDER BY id").collect()
        assert [(r.id, r.rn) for r in win] == [(1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (6, 2)]

        # Binary CAST + hex literals
        cast_row = spark.sql(
            "SELECT CAST('hello' AS BINARY) AS b, CAST(X'68656C6C6F' AS STRING) AS s, X'00FF' < X'0100' AS lt"
        ).collect()[0]
        assert (cast_row.b, cast_row.s, cast_row.lt) == (b"hello", "hello", True)


def test_struct_sql_and_dataframe_operations_end_to_end() -> None:
    with SparkSession.builder.appName("struct-parity").getOrCreate() as spark:
        s_type = pa.struct([pa.field("a", pa.int32(), True), pa.field("b", pa.string(), True)])
        left_tbl = pa.table(
            {
                "id": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
                "s": pa.array(
                    [None, {"a": 1, "b": None}, {"a": 1, "b": "a"}, {"a": 1, "b": None}, {"a": 2, "b": "z"}],
                    type=s_type,
                ),
                "v": pa.array([10, 20, 30, 40, 50], type=pa.int32()),
            }
        )
        right_tbl = pa.table(
            {
                "s": pa.array([None, {"a": 1, "b": None}, {"a": 2, "b": "z"}], type=s_type),
                "tag": pa.array(["rn", "r1null", "r2z"], type=pa.string()),
            }
        )
        spark._session.createDataFrame(left_tbl).createOrReplaceTempView("ls")
        spark._session.createDataFrame(right_tbl).createOrReplaceTempView("rs")

        ordered = spark.sql("SELECT id, s FROM ls ORDER BY s ASC NULLS FIRST, id ASC").collect()
        assert [(r.id, r.s) for r in ordered] == [
            (1, None),
            (2, Row(a=1, b=None)),
            (4, Row(a=1, b=None)),
            (3, Row(a=1, b="a")),
            (5, Row(a=2, b="z")),
        ]

        ordered_desc = spark.sql("SELECT id, s FROM ls ORDER BY s DESC NULLS LAST, id ASC").collect()
        assert [r.id for r in ordered_desc] == [5, 3, 2, 4, 1]

        grouped = spark.sql(
            "SELECT s, COUNT(*) AS cnt, SUM(v) AS sv FROM ls GROUP BY s ORDER BY s ASC NULLS FIRST"
        ).collect()
        assert [(r.s, r.cnt, r.sv) for r in grouped] == [
            (None, 1, 10),
            (Row(a=1, b=None), 2, 60),
            (Row(a=1, b="a"), 1, 30),
            (Row(a=2, b="z"), 1, 50),
        ]

        # Non-null struct with null field joins on equality; top-level NULL does not.
        joined = spark.sql("SELECT ls.id, rs.tag FROM ls INNER JOIN rs ON ls.s = rs.s ORDER BY ls.id").collect()
        assert [(r.id, r.tag) for r in joined] == [(2, "r1null"), (4, "r1null"), (5, "r2z")]

        # Scalar struct comparisons, IN, BETWEEN, COALESCE
        cmp_rows = spark.sql(
            "SELECT id, s = named_struct('x', 1, 'y', 'a') AS eq_a, "
            "s IN (struct(1, 'a'), struct(2, 'z')) AS in_set, "
            "COALESCE(s, named_struct('a', 0, 'b', 'fallback')) AS filled "
            "FROM ls ORDER BY id"
        ).collect()
        assert cmp_rows[0].eq_a is None and cmp_rows[0].filled == Row(a=0, b="fallback")
        assert cmp_rows[1].eq_a is False and cmp_rows[1].in_set is False
        assert cmp_rows[2].eq_a is True and cmp_rows[2].in_set is True
        assert cmp_rows[4].in_set is True

        # List/Map keys remain rejected cleanly
        bad_tbl = pa.table({"id": [1], "arr": [[1, 2]]})
        spark._session.createDataFrame(bad_tbl).createOrReplaceTempView("bad_arr")
        with pytest.raises(AnalysisException):
            spark.sql("SELECT arr, COUNT(*) FROM bad_arr GROUP BY arr").collect()


def test_polars_frame_parity_methods() -> None:
    with qe.Session() as session:
        # unnest + with_row_index + is_empty + item
        s_type = pa.struct([pa.field("x", pa.int32(), True), pa.field("y", pa.string(), True)])
        tbl = pa.table(
            {
                "id": pa.array([10, 20, 30], type=pa.int32()),
                "meta": pa.array([{"x": 1, "y": "a"}, {"x": 2, "y": "b"}, None], type=s_type),
            }
        )
        df = session.createDataFrame(tbl)
        unnested = df.unnest("meta")
        assert unnested.columns == ["id", "x", "y"]
        assert unnested.collect() == [
            {"id": 10, "x": 1, "y": "a"},
            {"id": 20, "x": 2, "y": "b"},
            {"id": 30, "x": None, "y": None},
        ]

        indexed = unnested.with_row_index("row_nr", offset=100)
        assert indexed.columns == ["row_nr", "id", "x", "y"]
        assert [r["row_nr"] for r in indexed.collect()] == [100, 101, 102]
        assert not indexed.is_empty()
        assert indexed.filter(F.col("id") < 0).is_empty()
        assert indexed.item(1, "y") == "b"
        assert indexed.item(2, 0) == 102
        assert indexed.select("id").limit(1).item() == 10
        with pytest.raises(ValueError):
            indexed.item()

        # sort(descending=, nulls_last=), top_k, bottom_k
        scores = session.createDataFrame({"k": [1, 2, 3, 4, 5], "v": [30, None, 10, 50, 20]})
        sorted_nl = scores.sort("v", descending=False, nulls_last=True).collect()
        assert [r["v"] for r in sorted_nl] == [10, 20, 30, 50, None]
        sorted_nf = scores.sort("v", descending=True, nulls_last=False).collect()
        assert [r["v"] for r in sorted_nf] == [None, 50, 30, 20, 10]

        assert [r["v"] for r in scores.top_k(2, by="v").collect()] == [50, 30]
        assert [r["v"] for r in scores.filter(F.col("v").isNotNull()).bottom_k(2, by="v").collect()] == [10, 20]

        # drop_nans & fill_nan preserve NULLs while dropping/filling IEEE NaN
        nan_df = session.createDataFrame(
            pa.table(
                {
                    "id": pa.array([1, 2, 3, 4], type=pa.int32()),
                    "x": pa.array([1.5, float("nan"), None, 4.0], type=pa.float64()),
                }
            )
        )
        dropped = nan_df.drop_nans().orderBy("id").collect()
        assert [(r["id"], r["x"]) for r in dropped] == [(1, 1.5), (3, None), (4, 4.0)]

        filled = nan_df.fill_nan(0.0).orderBy("id").collect()
        assert [(r["id"], r["x"]) for r in filled] == [(1, 1.5), (2, 0.0), (3, None), (4, 4.0)]
        assert not any(isinstance(r["x"], float) and math.isnan(r["x"]) for r in filled)

        # concat modes: vertical, vertical_relaxed, diagonal, diagonal_relaxed
        f1 = session.createDataFrame(pa.table({"a": pa.array([1, 2], type=pa.int32()), "b": ["x", "y"]}))
        f2 = session.createDataFrame(pa.table({"a": pa.array([3], type=pa.int64()), "b": ["z"]}))
        vr = qe.concat([f1, f2], how="vertical_relaxed").orderBy("a").collect()
        assert vr == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}, {"a": 3, "b": "z"}]

        d1 = session.createDataFrame(pa.table({"a": pa.array([1], type=pa.int32()), "b": ["x"]}))
        d2 = session.createDataFrame(pa.table({"a": pa.array([2], type=pa.int32()), "c": [9.5]}))
        diag = qe.concat([d1, d2], how="diagonal").orderBy("a").collect()
        assert diag == [{"a": 1, "b": "x", "c": None}, {"a": 2, "b": None, "c": 9.5}]

        d3 = session.createDataFrame(pa.table({"a": pa.array([3.5], type=pa.float64()), "c": [1.0]}))
        diag_rel = qe.concat([d1, d3], how="diagonal_relaxed").orderBy("a").collect()
        assert diag_rel == [{"a": 1.0, "b": "x", "c": None}, {"a": 3.5, "b": None, "c": 1.0}]


def test_pyspark_frame_parity_methods(capsys: pytest.CaptureFixture[str]) -> None:
    with SparkSession.builder.appName("spark-parity").getOrCreate() as spark:
        df = spark.createDataFrame([(1, "alpha"), (2, "beta"), (3, None)], ["id", "label"])
        assert not df.isEmpty()
        assert df.filter(SF.col("id") > 99).isEmpty()

        shifted = df.orderBy("id").offset(1).collect()
        assert [(r.id, r.label) for r in shifted] == [(2, "beta"), (3, None)]
        assert df.orderBy("id").offset(5).isEmpty()

        df.orderBy("id").show(2, vertical=True)
        out = capsys.readouterr().out
        assert "-RECORD 0-----" in out
        assert "-RECORD 1-----" in out
        assert "alpha" in out
        assert "only showing top 2 rows" in out

        df.filter(SF.col("id") < 0).show(vertical=True)
        assert "(0 rows)" in capsys.readouterr().out

        # Spark DataFrame unnest
        nested = df.select(
            SF.col("id"), SF.struct(SF.col("label").alias("lbl"), (SF.col("id") * 10).alias("ten")).alias("s")
        )
        flat = nested.unnest("s").orderBy("id").collect()
        assert [(r.id, r.lbl, r.ten) for r in flat] == [(1, "alpha", 10), (2, "beta", 20), (3, None, 30)]
