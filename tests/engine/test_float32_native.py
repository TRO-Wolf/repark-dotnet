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
