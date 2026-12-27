"""Tests for BinaryType/StructType SQL & DataFrame ops and expanded Polars/PySpark Frame parity."""

from __future__ import annotations

import math
from pathlib import Path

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

        # Binary CAST, length/octet_length, and hex literals
        cast_row = spark.sql(
            "SELECT CAST('hello' AS BINARY) AS b, CAST(X'68656C6C6F' AS STRING) AS s, X'00FF' < X'0100' AS lt, "
            "LENGTH(X'00FF10') AS blen, OCTET_LENGTH(X'00FF10') AS boct, LENGTH('café') AS slen, OCTET_LENGTH('café') AS soct"
        ).collect()[0]
        assert (cast_row.b, cast_row.s, cast_row.lt, cast_row.blen, cast_row.boct, cast_row.slen, cast_row.soct) == (
            b"hello",
            "hello",
            True,
            3,
            3,
            4,
            5,
        )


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

        # Struct CAST to STRING (Spark {a, b} formatting with null fields and NULL top-level structs)
        str_rows = spark.sql("SELECT id, CAST(s AS STRING) AS cs FROM ls ORDER BY id").collect()
        assert [(r.id, r.cs) for r in str_rows] == [
            (1, None),
            (2, "{1, null}"),
            (3, "{1, a}"),
            (4, "{1, null}"),
            (5, "{2, z}"),
        ]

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


def test_wave3_lazy_slice_row_index_concat_topk_wide_and_wap_fixes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from decimal import Decimal

    from repark_dotnet.iceberg import Catalog

    with qe.Session() as session:
        # 1. Lazy C# slice & with_row_index appear in explain() without staging + item() message
        base = session.createDataFrame({"id": [10, 20, 30, 40], "val": ["a", "b", "c", "d"]})
        sliced = base.slice(1, 2)
        assert "slice" in sliced.explain()
        assert sliced.collect() == [{"id": 20, "val": "b"}, {"id": 30, "val": "c"}]
        assert base.slice(0, None) is base

        indexed = base.with_row_index("nr", offset=5)
        assert "withRowIndex" in indexed.explain()
        assert [r["nr"] for r in indexed.collect()] == [5, 6, 7, 8]
        with pytest.raises(ValueError, match="signed 64-bit"):
            base.with_row_index("nr", offset=2**63)
        with pytest.raises(ValueError, match="more than 1 row"):
            base.select("id").item()

        # 2. Native vertical show + show(0, vertical=True) on non-empty DataFrame
        base.show(1, vertical=True)
        out = capsys.readouterr().out
        assert "-RECORD 0-----" in out and "only showing top 1 row" in out
        base.show(0, vertical=True)
        out0 = capsys.readouterr().out
        assert "only showing top 0 rows" in out0 and "(0 rows)" not in out0

        # 3. bottom_k & top_k place NULLs last; reject conflicting reverse + descending; accept _SortKey
        scores = session.createDataFrame({"k": [1, 2, 3, 4, 5], "v": [30, None, 10, 50, 20]})
        assert [r["v"] for r in scores.bottom_k(2, by="v").collect()] == [10, 20]
        assert [r["v"] for r in scores.top_k(2, by="v", reverse=True).collect()] == [10, 20]
        assert [r["v"] for r in scores.top_k(2, by=F.col("v").asc()).collect()] == [10, 20]
        with pytest.raises(ValueError, match="not both"):
            scores.top_k(2, by="v", descending=True, reverse=False)
        with pytest.raises(ValueError, match="one ascending flag"):
            scores.sort("k", "v", ascending=[True], nulls_last=True)

        # 4. drop_nans / fill_nan support float32 natively while rejecting float16 cleanly
        f32_df = session.createDataFrame(pa.table({"x": pa.array([1.0, float("nan"), None], type=pa.float32())}))
        dropped_f32 = f32_df.drop_nans().to_arrow()
        assert pa.types.is_float32(dropped_f32.schema.field("x").type)
        assert dropped_f32["x"].to_pylist() == [1.0, None]
        filled_f32 = f32_df.fill_nan(0.0).to_arrow()
        assert pa.types.is_float32(filled_f32.schema.field("x").type)
        assert filled_f32["x"].to_pylist() == [1.0, 0.0, None]

        # 5. Wide DataFrames (80 cols > JSON MaxDepth 64) work for drop_nulls/fill_null/drop_nans/fill_nan
        wide_tbl = pa.table({f"c{i}": pa.array([float(i), None, float("nan")], type=pa.float64()) for i in range(80)})
        wide = session.createDataFrame(wide_tbl)
        assert wide.drop_nulls().count() == 2
        assert wide.fill_null(0.0).count() == 3
        assert wide.drop_nans().count() == 2
        assert wide.fill_nan(0.0).count() == 3

        # 6. concat vertical order validation, null columns, exact Decimal widening, incompatible type rejection
        a = session.createDataFrame(pa.table({"x": [1], "y": [2]}))
        b_reordered = session.createDataFrame(pa.table({"y": [3], "x": [4]}))
        with pytest.raises(ValueError, match="identical column names and order"):
            qe.concat([a, b_reordered], how="vertical")

        dec1 = session.createDataFrame(
            pa.table(
                {"amt": pa.array([Decimal("1.25")], type=pa.decimal128(10, 2)), "n": pa.array([None], type=pa.null())}
            )
        )
        dec2 = session.createDataFrame(
            pa.table({"amt": pa.array([5], type=pa.int32()), "n": pa.array([7], type=pa.int64())})
        )
        dec_cat = qe.concat([dec1, dec2], how="vertical_relaxed")
        assert pa.types.is_decimal(dec_cat.schema.field("amt").type)
        assert sorted(r["amt"] for r in dec_cat.collect()) == [Decimal("1.25"), Decimal("5.00")]

        bin_df = session.createDataFrame(pa.table({"v": pa.array([b"\x01"], type=pa.binary())}))
        str_df = session.createDataFrame(pa.table({"v": pa.array(["hi"], type=pa.string())}))
        with pytest.raises(TypeError, match="incompatible"):
            qe.concat([bin_df, str_df], how="vertical_relaxed")

        struct_df = session.createDataFrame(
            pa.table({"a": [1], "s": pa.array([{"k": 1}], type=pa.struct([("k", pa.int64())]))})
        )
        plain_df = session.createDataFrame(pa.table({"a": [2]}))
        with pytest.raises(TypeError, match="Unsupported type"):
            qe.concat([struct_df, plain_df], how="diagonal")

        # union_by_name handles missing decimal & binary columns cleanly
        ub1 = session.createDataFrame(
            pa.table({"id": [1], "amt": pa.array([Decimal("2.50")], type=pa.decimal128(8, 2))})
        )
        ub2 = session.createDataFrame(pa.table({"id": [2], "raw": pa.array([b"\xab"], type=pa.binary())}))
        ub = ub1.union_by_name(ub2, allow_missing_columns=True).orderBy("id").collect()
        assert ub == [{"id": 1, "amt": Decimal("2.50"), "raw": None}, {"id": 2, "amt": None, "raw": b"\xab"}]

    # 7. Spark concat, list-of-Column join predicates, and WAP branch write_iceberg
    root = tmp_path / "wap_wh"
    cat = Catalog.local(root, write_namespaces=("app",))
    cat.create_namespace("app", if_not_exists=True)
    with SparkSession.builder.appName("wave3-spark").getOrCreate() as spark:
        spark.register_catalog("ice", cat)
        s1 = spark.createDataFrame([(1, "a")], ["id", "v"])
        s2 = spark.createDataFrame([(2, "b")], ["id", "v"])
        sc = qe.concat([s1, s2], how="vertical")
        assert [(r.id, r.v) for r in sc.orderBy("id").collect()] == [(1, "a"), (2, "b")]

        jl = spark.createDataFrame([(1, 10, "L1"), (2, 20, "L2")], ["k1", "k2", "lv"])
        jr = spark.createDataFrame([(1, 10, "R1"), (2, 99, "R2")], ["r1", "r2", "rv"])
        joined = jl.join(jr, [jl["k1"] == jr["r1"], jl["k2"] == jr["r2"]]).collect()
        assert [(r.lv, r.rv) for r in joined] == [("L1", "R1")]

        # WAP branch write_iceberg (both explicit branch= and spark.wap.branch)
        spark.createDataFrame([(1, "main0")], ["id", "v"]).writeTo("ice.app.wap_t").create()
        base_snap = cat.inspect(("app", "wap_t"))["snapshot_id"]
        assert base_snap is not None
        cat.create_branch(("app", "wap_t"), "staging", base_snap)

        spark.createDataFrame([(2, "br1")], ["id", "v"]).write_iceberg("ice.app.wap_t", mode="append", branch="staging")
        spark.conf.set("spark.wap.branch", "staging")
        spark.createDataFrame([(3, "br2")], ["id", "v"]).write_iceberg("ice.app.wap_t", mode="append")
        spark.conf.unset("spark.wap.branch")

        assert [r.id for r in spark.table("ice.app.wap_t").orderBy("id").collect()] == [1]
        assert [
            r.id for r in spark.read.option("branch", "staging").table("ice.app.wap_t").orderBy("id").collect()
        ] == [
            1,
            2,
            3,
        ]
