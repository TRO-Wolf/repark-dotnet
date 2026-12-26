from __future__ import annotations

import math
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import repark_dotnet as rp
from repark_dotnet import functions as rf
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import types as T


def test_float32_end_to_end_core_and_spark(tmp_path: Path) -> None:
    parquet_path = tmp_path / "f32.parquet"
    table = pa.table(
        {
            "grp": pa.array(["a", "a", "a", "b", "b"], type=pa.string()),
            "x": pa.array([1.5, -2.5, float("nan"), 0.25, None], type=pa.float32()),
            "y": pa.array([2.0, 2.0, 1.0, 0.75, 4.0], type=pa.float32()),
        }
    )
    pq.write_table(table, parquet_path)

    with rp.Session() as session:
        df = session.read.parquet(parquet_path)
        assert pa.types.is_float32(df.schema.field("x").type)

        # Arithmetic, cast, filter, isnan, fill_nan, drop_nans
        out = (
            df.with_columns(
                (rf.col("x") + rf.col("y")).alias("sum_ff"),
                (rf.col("x") + rf.lit(1)).alias("sum_fi"),
                rf.col("x").cast("double").alias("as_f64"),
                rf.col("x").cast("float32").alias("as_f32"),
            )
            .filter(rf.col("x") > 0.0)
            .to_arrow()
        )
        assert pa.types.is_float32(out.schema.field("sum_ff").type)
        assert pa.types.is_float64(out.schema.field("sum_fi").type)
        assert pa.types.is_float64(out.schema.field("as_f64").type)
        assert pa.types.is_float32(out.schema.field("as_f32").type)
        # Under IEEE total order, NaN > 0.0 is True alongside 1.5 and 0.25.
        xs = out["x"].to_pylist()
        assert len(xs) == 3
        assert any(math.isnan(v) for v in xs)

        filled = df.fill_nan(0.0).to_arrow()
        assert pa.types.is_float32(filled.schema.field("x").type)
        assert filled["x"].to_pylist() == [1.5, -2.5, 0.0, 0.25, None]

        # Vertical relaxed concat with float32 + int32 promotes to float64; float32 + float32 stays float32.
        a = session.createDataFrame(pa.table({"v": pa.array([1.25], type=pa.float32())}))
        b = session.createDataFrame(pa.table({"v": pa.array([2.75], type=pa.float32())}))
        c = session.createDataFrame(pa.table({"v": pa.array([3], type=pa.int32())}))
        same = rp.concat([a, b], how="vertical_relaxed").to_arrow()
        assert pa.types.is_float32(same.schema.field("v").type)
        widened = rp.concat([a, c], how="vertical_relaxed").to_arrow()
        assert pa.types.is_float64(widened.schema.field("v").type)
        assert sorted(widened["v"].to_pylist()) == [1.25, 3.0]

    with SparkSession.builder.create() as spark:
        schema = T.StructType(
            [
                T.StructField("k", T.StringType(), False),
                T.StructField("v", T.FloatType(), True),
                T.StructField("d", T.DecimalType(10, 2), True),
            ]
        )
        sdf = spark.createDataFrame(
            [
                ("a", 1.5, Decimal("1.00")),
                ("a", float("nan"), Decimal("2.00")),
                ("b", None, Decimal("3.00")),
                ("b", 2.5, Decimal("4.00")),
            ],
            schema=schema,
        )
        assert isinstance(sdf.schema["v"].dataType, T.FloatType)
        dropped = sdf.na.drop(subset=["v"]).orderBy("k").collect()
        assert [r.k for r in dropped] == ["a", "b"]
        assert [r.v for r in dropped] == [pytest.approx(1.5), pytest.approx(2.5)]

        filled_df = sdf.na.fill(0.5, subset=["v"]).orderBy("k", "v").collect()
        assert [r.v for r in filled_df] == [
            pytest.approx(0.5),
            pytest.approx(1.5),
            pytest.approx(0.5),
            pytest.approx(2.5),
        ]

        # SQL float literal, CAST AS FLOAT/REAL, aggregates & joins on float32 keys
        sdf.createOrReplaceTempView("f32_tbl")
        agg = spark.sql(
            "SELECT k, SUM(v) AS s, MIN(v) AS mn, MAX(v) AS mx FROM f32_tbl WHERE NOT ISNAN(v) GROUP BY k ORDER BY k"
        )
        assert isinstance(agg.schema["s"].dataType, T.DoubleType)
        assert isinstance(agg.schema["mn"].dataType, T.FloatType)
        rows = agg.collect()
        assert rows[0].s == pytest.approx(1.5)
        assert rows[1].s == pytest.approx(2.5)

        joined = spark.sql(
            "SELECT a.k, a.v + 1.5F AS shifted FROM f32_tbl a JOIN f32_tbl b ON a.v = b.v WHERE a.k = 'b'"
        )
        assert isinstance(joined.schema["shifted"].dataType, T.FloatType)
        assert joined.collect()[0].shifted == pytest.approx(4.0)


def test_float32_preserved_in_fill_null_and_na_replace() -> None:
    with rp.Session() as session:
        df = session.createDataFrame(
            pa.table(
                {
                    "id": pa.array([1, 2, 3], type=pa.int32()),
                    "x": pa.array([0.1, None, 0.7], type=pa.float32()),
                }
            )
        )
        filled = df.fill_null(0.5, subset=["x"]).to_arrow()
        assert pa.types.is_float32(filled.schema.field("x").type)
        assert filled["x"].to_pylist() == [pytest.approx(0.1), pytest.approx(0.5), pytest.approx(0.7)]

    with SparkSession.builder.create() as spark:
        schema = T.StructType(
            [
                T.StructField("id", T.IntegerType(), False),
                T.StructField("v", T.FloatType(), True),
            ]
        )
        sdf = spark.createDataFrame([(1, 0.1), (2, 0.7), (3, None)], schema=schema)
        replaced = sdf.na.replace(0.1, 0.25, subset=["v"])
        assert isinstance(replaced.schema["v"].dataType, T.FloatType)
        rows = replaced.orderBy("id").collect()
        assert rows[0].v == pytest.approx(0.25)
        assert rows[1].v == pytest.approx(0.7)
        assert rows[2].v is None

        replaced_null = sdf.na.replace(0.7, None, subset=["v"])
        assert isinstance(replaced_null.schema["v"].dataType, T.FloatType)
        null_rows = replaced_null.orderBy("id").collect()
        assert null_rows[0].v == pytest.approx(0.1)
        assert null_rows[1].v is None


def test_hive_parquet_nan_total_ordering_and_float32_partitions(tmp_path: Path) -> None:
    from repark_dotnet._hive_parquet import (
        _eval_expr,
        _eval_literal,
        _HiveDataset,
        _HiveFragment,
        build_hive_frame,
        prune_hive_dataset,
    )

    # _eval_literal rounds finite float32 values through IEEE-754 single precision.
    f32_01 = _eval_literal({"type": "float32", "value": 0.1})
    assert isinstance(f32_01, float)
    assert f32_01 != 0.1
    assert f32_01 == pytest.approx(0.1, rel=1e-6)
    assert math.isnan(float(_eval_literal({"type": "float32", "value": "nan"})))  # type: ignore[arg-type]

    # _eval_expr follows Spark total ordering for NaN: NaN == NaN, NaN > non-NaN.
    nan_lit = {"lit": {"type": "float64", "value": "nan"}}
    assert _eval_expr({"op": "lt", "left": {"col": "p"}, "right": nan_lit}, {"p": 1.0}) is True
    assert _eval_expr({"op": "eq", "left": {"col": "p"}, "right": nan_lit}, {"p": float("nan")}) is True
    assert _eval_expr({"op": "gt", "left": {"col": "p"}, "right": {"lit": 0.0}}, {"p": float("nan")}) is True
    assert _eval_expr({"op": "ne", "left": {"col": "p"}, "right": nan_lit}, {"p": float("nan")}) is False
    assert _eval_expr({"op": "in", "arg": {"col": "p"}, "args": [nan_lit]}, {"p": float("nan")}) is True
    assert (
        _eval_expr({"op": "between", "arg": {"col": "p"}, "left": {"lit": 0.0}, "right": nan_lit}, {"p": 1.0}) is True
    )

    # End-to-end Hive float32 partition frame preserves float32 schema and prunes accurately.
    p1 = tmp_path / "part1.parquet"
    p2 = tmp_path / "part2.parquet"
    p3 = tmp_path / "part3.parquet"
    p4 = tmp_path / "part4.parquet"
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), p1)
    pq.write_table(pa.table({"id": pa.array([2], type=pa.int32())}), p2)
    pq.write_table(pa.table({"id": pa.array([3], type=pa.int32())}), p3)
    pq.write_table(pa.table({"id": pa.array([4], type=pa.int32())}), p4)

    ds = _HiveDataset(
        fragments=(
            _HiveFragment(path=p1, partitions=(("pf", 0.1),)),
            _HiveFragment(path=p2, partitions=(("pf", 0.7),)),
            _HiveFragment(path=p3, partitions=(("pf", float("nan")),)),
            _HiveFragment(path=p4, partitions=(("pf", None),)),
        ),
        partition_types=(("pf", pa.float32()),),
        sample_file=p1,
    )
    pruned_lt_nan = prune_hive_dataset(ds, {"op": "lt", "left": {"col": "pf"}, "right": nan_lit})
    assert [f.path for f in pruned_lt_nan.fragments] == [p1, p2]
    pruned_eq_nan = prune_hive_dataset(ds, {"op": "eq", "left": {"col": "pf"}, "right": nan_lit})
    assert [f.path for f in pruned_eq_nan.fragments] == [p3]
    pruned_gt_01 = prune_hive_dataset(ds, {"op": "gt", "left": {"col": "pf"}, "right": {"lit": 0.1}})
    # (double)0.1f > 0.1d, 0.7f > 0.1d, NaN > 0.1d -> all 3 non-null retained; NULL pruned.
    assert [f.path for f in pruned_gt_01.fragments] == [p1, p2, p3]
    pruned_eq_f32 = prune_hive_dataset(
        ds, {"op": "eq", "left": {"col": "pf"}, "right": {"lit": {"type": "float32", "value": 0.1}}}
    )
    assert [f.path for f in pruned_eq_f32.fragments] == [p1]

    with rp.Session() as session:
        frame = build_hive_frame(session, ds)
        out = frame.sort("id").to_arrow()
        assert pa.types.is_float32(out.schema.field("pf").type)
        vals = out["pf"].to_pylist()
        assert vals[0] == pytest.approx(0.1)
        assert vals[1] == pytest.approx(0.7)
        assert math.isnan(vals[2])
        assert vals[3] is None
