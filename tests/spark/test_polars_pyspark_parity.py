"""Tests for Polars/PySpark parity, single-engine plan equivalence, Spark SQL exceptions, and parameterized SQL."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc
import pytest
import repark_dotnet as qe
from repark_dotnet._sql_params import bind_sql_params
from repark_dotnet.spark.sql import AnalysisException, ParseException, PySparkException, SparkSession
from repark_dotnet.spark.sql import functions as SF


def test_parameterized_sql_named_positional_types_and_injection_safety() -> None:
    rows = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "name": pa.array(["alice", "bob", "x' OR 1=1 --", None], pa.string()),
            "amount": pa.array(
                [Decimal("10.50"), Decimal("-2.25"), Decimal("0.00"), Decimal("99.99")], pa.decimal128(10, 2)
            ),
            "ratio": pa.array([1.5, -0.5, 2.0, 3.25], pa.float64()),
            "active": pa.array([True, False, True, True], pa.bool_()),
            "day": pa.array([date(2026, 1, 10), date(2026, 1, 11), date(2026, 1, 12), date(2026, 1, 13)], pa.date32()),
            "ts": pa.array(
                [
                    datetime(2026, 1, 10, 12, 0, 0, tzinfo=timezone.utc),
                    datetime(2026, 1, 11, 12, 30, 0, 123456, tzinfo=timezone.utc),
                    datetime(2026, 1, 12, 0, 0, 0, tzinfo=timezone.utc),
                    datetime(2026, 1, 13, 0, 0, 0, tzinfo=timezone.utc),
                ],
                pa.timestamp("us", tz="UTC"),
            ),
        }
    )

    with qe.Session() as session:
        session.createDataFrame(rows).createOrReplaceTempView("events")

        # Named parameters: string escaping blocks SQL injection, negative numbers stay lexically safe after '-'
        safe = session.sql(
            "SELECT id, id-:neg AS shifted FROM events WHERE name = :target AND active = :flag -- :ignored",
            args={"target": "x' OR 1=1 --", "flag": True, "neg": -5},
        ).collect()
        assert safe == [{"id": 3, "shifted": 8}]

        # Positional parameters: Decimal, float, date, timestamp, NULL, and untouched quoted '?'
        pos = session.sql(
            "SELECT id, '?' AS q FROM events WHERE amount = ? AND ratio = ? AND day = ? AND ts = ?",
            args=[
                Decimal("-2.25"),
                -0.5,
                date(2026, 1, 11),
                datetime(2026, 1, 11, 12, 30, 0, 123456, tzinfo=timezone.utc),
            ],
        ).collect()
        assert pos == [{"id": 2, "q": "?"}]

        null_check = session.sql(
            "SELECT id, COALESCE(name, :fallback) AS resolved FROM events WHERE :v IS NULL AND name IS NULL",
            args={"v": None, "fallback": "none"},
        ).collect()
        assert null_check == [{"id": 4, "resolved": "none"}]

        # Negative zero (-0.0 / Decimal("-0.0")) after '-' must never form a '--' SQL line comment
        neg_zero_rows = pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "x": pa.array([10.0, 10.0], pa.float64()),
                "d": pa.array([Decimal("10.00"), Decimal("10.00")], pa.decimal128(10, 2)),
                "is_public": pa.array([True, False], pa.bool_()),
            }
        )
        session.createDataFrame(neg_zero_rows).createOrReplaceTempView("secrets")
        assert session.sql(
            "SELECT id FROM secrets WHERE x = 10-:offset AND is_public = TRUE",
            args={"offset": float("-0.0")},
        ).collect() == [{"id": 1}]
        assert session.sql(
            "SELECT id FROM secrets WHERE d = 10.00BD-:offset AND is_public = TRUE",
            args={"offset": Decimal("-0.0")},
        ).collect() == [{"id": 1}]

        # Year < 1000 timestamps are zero-padded and CR-only line comments terminate before next param
        early = session.sql(
            "SELECT :ts AS ts, -- :ignored\r:val AS v",
            args={"ts": datetime(50, 1, 2, 3, 4, 5, tzinfo=timezone.utc), "val": 99},
        ).collect()
        assert early[0]["v"] == 99
        assert early[0]["ts"].year == 50

    # SparkSession.sql supports parameterized read queries and blocks writes/kwargs
    with SparkSession.builder.create() as spark:
        spark.createDataFrame(rows).createOrReplaceTempView("events")
        out = spark.sql("SELECT id FROM events WHERE id > :min_id ORDER BY id", args={"min_id": 2}).collect()
        assert [r["id"] for r in out] == [3, 4]

        out_pos = spark.sql("SELECT id FROM events WHERE id = ? OR id = ? ORDER BY id", args=[1, 4]).collect()
        assert [r["id"] for r in out_pos] == [1, 4]

        with pytest.raises(NotImplementedError, match="parameter"):
            spark.sql("INSERT INTO cat.db.t SELECT 1", args={"x": 1})
        with pytest.raises(NotImplementedError, match="parameter"):
            spark.sql("SELECT 1", extra=1)

    # Validation edge cases on bind_sql_params
    assert bind_sql_params("SELECT ':a', /* :b */ :c", {"c": 7}) == "SELECT ':a', /* :b */ 7"
    with pytest.raises(ValueError, match="Missing SQL parameter"):
        bind_sql_params("SELECT :missing", {})
    with pytest.raises(ValueError, match="Too few positional"):
        bind_sql_params("SELECT ?, ?", [1])
    with pytest.raises(ValueError, match="Expected 1 positional"):
        bind_sql_params("SELECT ?", [1, 2])
    with pytest.raises(ValueError, match="38 digits"):
        bind_sql_params("SELECT ?", [Decimal("1e50000")])
    with pytest.raises(ValueError, match="finite"):
        bind_sql_params("SELECT ?", [float("nan")])
    with pytest.raises(ValueError, match="NUL"):
        bind_sql_params("SELECT ?", ["bad\x00str"])
    with pytest.raises(TypeError, match="Unsupported SQL parameter"):
        bind_sql_params("SELECT ?", [object()])
    with pytest.raises(TypeError, match="mapping"):
        bind_sql_params("SELECT ?", "abc")


def test_spark_sql_exception_hierarchy_preserves_query_error() -> None:
    with SparkSession.builder.create() as spark:
        spark.createDataFrame([(1, "a")], ["id", "name"]).createOrReplaceTempView("t")

        with pytest.raises(ParseException) as parse_exc:
            spark.sql("SELECT FROM WHERE").collect()
        assert isinstance(parse_exc.value, AnalysisException)
        assert isinstance(parse_exc.value, PySparkException)
        assert isinstance(parse_exc.value, qe.QueryError)

        # count() and literal/syntax errors also raise ParseException / AnalysisException
        with pytest.raises(ParseException):
            spark.sql("SELECT FROM WHERE").count()
        with pytest.raises(ParseException):
            spark.sql("SELECT 1abc").collect()
        with pytest.raises(ParseException):
            spark.sql("SELECT * FROM t LIMIT -1").collect()

        with pytest.raises(AnalysisException) as analysis_exc:
            spark.sql("SELECT missing_column FROM t").collect()
        assert isinstance(analysis_exc.value, PySparkException)
        assert isinstance(analysis_exc.value, qe.QueryError)
        with pytest.raises(AnalysisException):
            spark.sql("SELECT missing_column FROM t").count()

        # Spark 4.3 error-contract alignment on blank SQL/filter and missing table
        df = spark.table("t")
        with pytest.raises(ParseException):
            df.filter("")
        with pytest.raises(ParseException):
            spark.sql("   ")
        with pytest.raises(AnalysisException):
            spark.table("absent_generated_orders")
        # Native qe.Session preserves its Python KeyError contract for missing tables
        with qe.Session() as native_session:
            with pytest.raises(KeyError):
                native_session.table("absent_generated_orders")


def test_single_engine_equivalence_across_polars_pyspark_and_sql(tmp_path: Path) -> None:
    raw_rows = [
        {"grp": "a", "v": 10},
        {"grp": "a", "v": 20},
        {"grp": "b", "v": 5},
        {"grp": "b", "v": 15},
        {"grp": "c", "v": 1},
    ]

    with qe.Session() as session, SparkSession.builder.create() as spark:
        # 1. Polars-style repark_dotnet API
        q_df = qe.from_dicts(raw_rows, session=session)
        assert q_df.dtypes == [("grp", "string"), ("v", "int64")]
        q_res = (
            q_df.filter(qe.col("v") >= 5)
            .pipe(lambda f, mult: f.with_columns(weighted=qe.col("v") * mult), 2)
            .group_by("grp")
            .agg(qe.functions.sum("weighted").alias("total"))
            .sort("grp")
            .to_arrow()
        )

        # 2. PySpark-style repark_dotnet.spark.sql API
        s_res = (
            spark.createDataFrame(raw_rows)
            .filter(SF.col("v") >= 5)
            .withColumn("weighted", SF.col("v") * 2)
            .groupBy("grp")
            .agg(SF.sum("weighted").alias("total"))
            .orderBy("grp")
            .toArrow()
        )

        # 3. Native SQL on the same C# engine
        q_df.createOrReplaceTempView("items")
        sql_res = session.sql(
            "SELECT grp, SUM(v * 2) AS total FROM items WHERE v >= :min_v GROUP BY grp ORDER BY grp",
            args={"min_v": 5},
        ).to_arrow()

        assert q_res.equals(s_res)
        assert q_res.equals(sql_res)

        # concat, write_parquet, scan_ipc/read_ipc, and scan_snapshot
        part1 = qe.from_dicts(raw_rows[:2], session=session)
        part2 = qe.from_dicts(raw_rows[2:], session=session)
        combined = qe.concat([part1, part2])
        assert combined.count() == 5

        pq_file = tmp_path / "out.parquet"
        combined.write_parquet(pq_file, overwrite=True)
        assert qe.read_parquet(pq_file, session=session).num_rows == 5

        ipc_file = tmp_path / "out.arrow"
        with ipc_file.open("wb") as handle, ipc.new_file(handle, q_res.schema) as writer:
            writer.write_table(q_res)
        assert qe.read_ipc(ipc_file, session=session).equals(q_res)

        snap_dir = tmp_path / "snap"
        combined.write.snapshot(snap_dir, mode="create")
        assert qe.scan_snapshot(snap_dir, session=session).count() == 5

        # Ragged dicts preserve union of keys across all rows; concat rejects non-DataFrames
        ragged = qe.from_dicts([{"a": 1}, {"b": "x"}], session=session).to_dicts()
        assert ragged == [{"a": 1, "b": None}, {"a": None, "b": "x"}]
        with pytest.raises(TypeError, match="DataFrame"):
            qe.concat(["not_a_df"])  # type: ignore[list-item]


def test_polars_zero_copy_roundtrip() -> None:
    pl = pytest.importorskip("polars")
    raw_rows = [{"grp": "a", "v": 10}, {"grp": "b", "v": 5}, {"grp": "b", "v": 15}, {"grp": "a", "v": 20}]
    with qe.Session() as session:
        pl_in = pl.DataFrame(raw_rows)
        pl_out = qe.from_polars(pl_in, session=session).filter(qe.col("v") >= 10).sort("v").to_polars()
        assert isinstance(pl_out, pl.DataFrame)
        assert pl_out.to_dicts() == [{"grp": "a", "v": 10}, {"grp": "b", "v": 15}, {"grp": "a", "v": 20}]

        # Categorical, Enum, Array (fixed_size_list), and narrow unsigned ints normalize cleanly
        typed = pl.DataFrame(
            {
                "cat": pl.Series(["x", "y"], dtype=pl.Categorical),
                "en": pl.Series(["lo", "hi"], dtype=pl.Enum(["lo", "hi"])),
                "arr": pl.Series([[1, 2], [3, 4]], dtype=pl.Array(pl.Int64, 2)),
                "u8": pl.Series([1, 255], dtype=pl.UInt8),
                "u32": pl.Series([10, 20], dtype=pl.UInt32),
            }
        )
        imported = qe.from_polars(typed, session=session).to_dicts()
        assert imported == [
            {"cat": "x", "en": "lo", "arr": [1, 2], "u8": 1, "u32": 10},
            {"cat": "y", "en": "hi", "arr": [3, 4], "u8": 255, "u32": 20},
        ]

        # Direct PyArrow 25/26 edge cases: dictionary<uint32, string_view>, list_view, sliced lists/fixed_size_list, nullable map
        class _ArrowAdapter:
            def __init__(self, tbl: pa.Table) -> None:
                self._tbl = tbl

            def to_arrow(self) -> pa.Table:
                return self._tbl

        dict_sv = pa.DictionaryArray.from_arrays(
            pa.array([0, None, 1, 0], type=pa.uint32()),
            pa.array(["alpha", "beta"], type=pa.string_view()),
        )[1:]
        lv = pa.array([["p"], None, ["q", "r"], ["s"]], type=pa.list_view(pa.string_view()))[1:]
        lst_sl = pa.array([["x"], None, ["y", "z"], ["w"]], type=pa.list_(pa.string_view()))[1:]
        llst_sl = pa.array([["a"], None, ["b"], ["c"]], type=pa.large_list(pa.string_view()))[1:]
        fsl_sl = pa.array([["a", "b"], None, ["c", "d"], ["e", "f"]], type=pa.list_(pa.string_view(), 2))[1:]
        mp = pa.array(
            [[("z", "0")], None, [("k1", "v1")], [("k2", None)]],
            type=pa.map_(pa.string_view(), pa.string_view()),
        )[1:]
        edge_tbl = pa.table({"d": dict_sv, "lv": lv, "lst": lst_sl, "llst": llst_sl, "fsl": fsl_sl, "mp": mp})
        edge_out = qe.from_polars(_ArrowAdapter(edge_tbl), session=session).toArrow()
        assert edge_out.column("d").to_pylist() == [None, "beta", "alpha"]
        assert edge_out.column("lv").to_pylist() == [None, ["q", "r"], ["s"]]
        assert edge_out.column("lst").to_pylist() == [None, ["y", "z"], ["w"]]
        assert edge_out.column("llst").to_pylist() == [None, ["b"], ["c"]]
        assert edge_out.column("fsl").to_pylist() == [None, ["c", "d"], ["e", "f"]]
        assert edge_out.column("mp").to_pylist() == [None, [("k1", "v1")], [("k2", None)]]
