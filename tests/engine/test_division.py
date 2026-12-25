"""True division uses exact decimal rounding and the native checked arithmetic contract."""

from decimal import ROUND_HALF_UP, Decimal, localcontext
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as SF


def test_integer_division_precedence_reflection_and_grouped_expressions() -> None:
    with Session(batch_size=2) as s:
        frame = s.createDataFrame({"a": [3, -3, None, -(2**63)], "b": [2, -2, 2, -1]})
        frame.createOrReplaceTempView("t")
        result = frame.select((frame["a"] / frame["b"]).alias("q"), (6 / frame["b"]).alias("r")).toArrow()
        assert result.schema == pa.schema([pa.field("q", pa.float64()), pa.field("r", pa.float64())])
        assert result["q"].to_pylist() == [1.5, 1.5, None, float(2**63)]
        assert result["r"].to_pylist() == [3.0, -3.0, 3.0, -6.0]
        assert s.sql("SELECT 24 / 4 / 3 AS a, 2 + 6 / 3 * 4 AS b, -3 / 2 AS c FROM t LIMIT 1").collect() == [
            {"a": 2.0, "b": 10.0, "c": -1.5}
        ]
        assert s.sql("SELECT b,SUM(a / b) AS q FROM t WHERE a > -10 GROUP BY b ORDER BY b").collect() == [
            {"b": -2, "q": 1.5},
            {"b": 2, "q": 1.5},
        ]
        # Every division result remains nullable, including non-nullable input.
        nonnull = s.createDataFrame(
            pa.table(
                {"a": pa.array([3], pa.int32()), "b": pa.array([2], pa.int32())},
                schema=pa.schema([pa.field("a", pa.int32(), False), pa.field("b", pa.int32(), False)]),
            )
        )
        assert nonnull.select((F.col("a") / F.col("b")).alias("q")).toArrow().schema.field("q").nullable


@pytest.mark.parametrize(
    "types", [(7, 2, 5, 3), (38, 18, 38, 18), (38, 38, 38, 38), (38, 0, 38, 38), (38, 38, 38, 0), (18, 0, 5, 0)]
)
@pytest.mark.parametrize("batch", [False, True])
def test_decimal_division_precision_scale_rounding_and_sliced_validity(
    types: tuple[int, int, int, int], batch: bool
) -> None:
    p1, s1, p2, s2 = types
    scale = max(6, s1 + p2 + 1)
    precision = p1 - s1 + s2 + scale
    if precision > 38:
        scale = max(38 - (precision - scale), min(scale, 6))
    precision = min(38, precision)
    with localcontext() as ctx:
        ctx.prec = 150
        left = [Decimal(x).scaleb(-s1) for x in [1, -1, 2, -2, 7, 0]] + [None]
        right = [Decimal(x).scaleb(-s2) for x in [6, 6, -3, -3, 9, 1, 3]]
        expected = [
            None if a is None else (a / b).quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
            for a, b in zip(left, right, strict=True)
        ]
        # The high-scale divisor can make a nonzero quotient exceed precision.
        overflow = any(x is not None and abs(x) >= Decimal(10) ** (precision - scale) for x in expected)
        table = pa.table(
            {
                "a": pa.array([None] + left + [None], pa.decimal128(p1, s1)),
                "b": pa.array([None] + right + [None], pa.decimal128(p2, s2)),
            }
        ).slice(1, len(left))
        with Session(batch_size=3, batch_decimal_expressions=batch) as s:
            frame = s.createDataFrame(table.to_reader(max_chunksize=5))
            query = frame.select((frame["a"] / frame["b"]).alias("q"))
            if overflow:
                with pytest.raises(QueryError) as error:
                    query.collect()
                assert error.value.code == "numeric_overflow"
                safe = frame.select(F.try_divide("a", "b").alias("q")).toArrow()
                assert safe["q"].to_pylist() == [
                    x if x is None or abs(x) < Decimal(10) ** (precision - scale) else None for x in expected
                ]
            else:
                result = query.toArrow()
                assert result.schema == pa.schema([pa.field("q", pa.decimal128(precision, scale))])
                assert result["q"].to_pylist() == expected


def test_decimal_halves_round_away_from_zero_and_wide_intermediate() -> None:
    with Session() as s:
        s.createDataFrame({"id": [1]}).createOrReplaceTempView("t")
        result = s.sql("SELECT 1BD / 128BD AS a, -1BD / 128BD AS b, 1BD / -128BD AS c FROM t").collect()
        assert result == [{"a": Decimal("0.007813"), "b": Decimal("-0.007813"), "c": Decimal("-0.007813")}]
        # Multiplication by the output scale overflows Int128; the exact quotient fits.
        huge = Decimal("98765432109876543210.987654321098765432")
        table = s.createDataFrame(
            pa.table(
                {
                    "a": pa.array([huge], pa.decimal128(38, 18)),
                    "b": pa.array([Decimal("3.000000000000000000")], pa.decimal128(38, 18)),
                }
            )
        )
        assert table.select((F.col("a") / F.col("b")).alias("q")).collect() == [
            {"q": Decimal("32921810703292181070.329218")}
        ]


def test_decimal_integer_double_and_null_type_coercions() -> None:
    with Session() as s:
        frame = s.createDataFrame(
            pa.table(
                {
                    "d": pa.array([Decimal("2.50"), None], pa.decimal128(4, 2)),
                    "i": pa.array([2, 2], pa.int32()),
                    "f": [2.0, 2.0],
                }
            )
        )
        frame.createOrReplaceTempView("t")
        result = frame.select(
            (F.col("d") / 2).alias("literal"),
            (F.col("d") / F.col("i")).alias("integer"),
            (F.col("d") / F.col("f")).alias("double"),
            (2.0 / F.col("d")).alias("reverse"),
        ).toArrow()
        assert result.schema == pa.schema(
            [
                pa.field("literal", pa.decimal128(8, 6)),
                pa.field("integer", pa.decimal128(15, 13)),
                pa.field("double", pa.float64()),
                pa.field("reverse", pa.float64()),
            ]
        )
        assert result.to_pylist() == [
            {"literal": Decimal("1.250000"), "integer": Decimal("1.2500000000000"), "double": 1.25, "reverse": 0.8},
            {"literal": None, "integer": None, "double": None, "reverse": None},
        ]
        assert s.sql("SELECT NULL / 0 AS a, NULL / 0BD AS b, 1BD / NULL AS c FROM t LIMIT 1").collect() == [
            {"a": None, "b": None, "c": None}
        ]


@pytest.mark.parametrize("zero", [0, 0.0, -0.0, Decimal("0.00")])
def test_zero_errors_are_typed_and_try_divide_releases_failed_requests(zero: int | float | Decimal) -> None:
    with Session(reuse_worker=True) as s:
        frame = s.createDataFrame({"id": [1, 2]})
        denominator = F.lit(zero)
        with pytest.raises(QueryError, match="Division by zero") as error:
            frame.select((F.lit(1) / denominator).alias("q")).collect()
        assert error.value.code == "division_by_zero"
        assert frame.select(F.try_divide(F.lit(1), denominator).alias("q")).collect() == [{"q": None}, {"q": None}]
        assert frame.select((F.lit(3) / 2).alias("q")).collect() == [{"q": 1.5}, {"q": 1.5}]


def test_denominator_first_evaluation_and_own_errors_only() -> None:
    with Session() as s:
        frame = s.createDataFrame({"id": [1]})
        overflow = F.lit(2**63 - 1) + 1
        assert frame.select(F.try_divide(overflow, F.lit(0)).alias("q")).collect() == [{"q": None}]
        assert frame.select((overflow / F.lit(None)).alias("q")).collect() == [{"q": None}]
        for query in [overflow / F.lit(1), F.try_divide(overflow, F.lit(1)), F.lit(None) / overflow]:
            with pytest.raises(QueryError) as error:
                frame.select(query.alias("q")).collect()
            assert error.value.code == "numeric_overflow"


@pytest.mark.parametrize("value", [True, "2"])
def test_unsupported_operands_and_function_arity_fail_before_execution(value: bool | str) -> None:
    with Session() as s:
        frame = s.createDataFrame({"id": [1]})
        with pytest.raises(QueryError, match="numeric operands"):
            frame.select((F.lit(value) / 2).alias("q")).collect()
        frame.createOrReplaceTempView("t")
        for arguments in ["", "1", "1,2,3"]:
            with pytest.raises(QueryError):
                s.sql(f"SELECT TRY_DIVIDE({arguments}) AS q FROM t").collect()


def test_spark_facade_preserves_column_wrappers_and_special_doubles() -> None:
    import math

    with SparkSession.builder.getOrCreate() as spark:
        frame = spark.createDataFrame(
            [(3.0, 2.0), (float("nan"), float("inf")), (float("inf"), float("inf")), (1.0, float("inf")), (None, 0.0)],
            ["a", "b"],
        )
        for column in [SF.col("a") / SF.col("b"), 6 / SF.col("b"), SF.try_divide("a", "b")]:
            assert isinstance(column, SF.Column)
        values = frame.select((SF.col("a") / SF.col("b")).alias("q")).toArrow()["q"].to_pylist()
        assert values[0] == 1.5 and math.isnan(values[1]) and math.isnan(values[2]) and values[3:] == [0.0, None]
        assert frame.select(SF.try_divide("a", "b").alias("q")).collect()[-1].q is None
        with pytest.raises(NotImplementedError, match="requires"):
            spark.conf.set("spark.sql.ansi.enabled", False)


def test_division_filters_respect_errors_and_parquet_offsets(tmp_path: Path) -> None:
    path = tmp_path / "numbers.parquet"
    pq.write_table(pa.table({"a": [9, 3, None, 4], "b": [3, 2, 2, 0]}), path, row_group_size=2)
    with Session(batch_size=1, parquet_parallelism=2) as s:
        frame = s.read.parquet(path)
        with pytest.raises(QueryError) as error:
            frame.filter(F.col("a") / F.col("b") > 1).collect()
        assert error.value.code == "division_by_zero"
        assert frame.filter(F.try_divide("a", "b") > 1).collect() == [{"a": 9, "b": 3}, {"a": 3, "b": 2}]
