from __future__ import annotations

import math
from collections import Counter
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet._transport import QueryError


def test_grouped_aggregates_keep_null_keys_and_skip_null_values() -> None:
    with Session(batch_size=2) as session:
        source = session.createDataFrame(
            pa.table(
                {
                    "k": ["a", None, "a", "a", None],
                    "v": pa.array([5, None, 7, None, None], type=pa.int32()),
                }
            )
        )
        result = (
            source.groupBy("k")
            .agg(
                F.count().alias("rows"),
                F.count("v").alias("known"),
                F.sum("v").alias("sum"),
                F.avg("v").alias("avg"),
                F.min("v").alias("min"),
                F.max("v").alias("max"),
            )
            .orderBy("k")
            .toArrow()
        )
        assert result.to_pylist() == [
            {"k": None, "rows": 2, "known": 0, "sum": None, "avg": None, "min": None, "max": None},
            {"k": "a", "rows": 3, "known": 2, "sum": 12, "avg": 6.0, "min": 5, "max": 7},
        ]
        assert result.schema.field("rows") == pa.field("rows", pa.int64(), nullable=False)
        assert result.schema.field("sum").type == pa.int64()
        assert result.schema.field("min").type == pa.int32()


def test_empty_input_still_has_typed_group_or_global_result() -> None:
    with Session() as session:
        source = session.createDataFrame(pa.table({"k": pa.array([], type=pa.int64())}))
        grouped = source.groupBy("k").agg(F.count().alias("n")).toArrow()
        assert grouped.num_rows == 0
        assert grouped.column_names == ["k", "n"]
        assert source.groupBy().agg(F.count().alias("n"), F.max("k").alias("v")).collect() == [{"n": 0, "v": None}]


@pytest.mark.parametrize("how", ["inner", "left"])
def test_multikey_join_preserves_fanout_and_null_semantics(how: str) -> None:
    with Session(batch_size=2) as session:
        left = session.createDataFrame({"k": [1, 1, 1, 2], "q": ["x", "x", None, "z"], "a": list("abcd")})
        right = session.createDataFrame({"k": [1, 1, 1, 1], "q": ["x", None, "x", "x"], "b": list("mnop")})
        table = left.join(right, ["k", "q"], how).toArrow()
        assert table.column_names == ["k", "q", "a", "b"]
        pairs: list[tuple[str, str | None]] = [(a, b) for a in "ab" for b in "mop"]
        if how == "left":
            pairs.extend([("c", None), ("d", None)])
        assert Counter((r["a"], r["b"]) for r in table.to_pylist()) == Counter(pairs)
        assert all(len(b) <= 2 for b in table.to_batches())


def test_union_uses_left_names_and_combines_nullability() -> None:
    with Session(batch_size=1) as session:
        left_table = pa.table({"a": [1]}, schema=pa.schema([pa.field("a", pa.int64(), False)]))
        right_table = pa.table({"b": pa.array([None], type=pa.int64())})
        result = session.createDataFrame(left_table).unionAll(session.createDataFrame(right_table)).toArrow()
        assert result.schema == pa.schema([pa.field("a", pa.int64(), True)])
        assert result.to_pylist() == [{"a": 1}, {"a": None}]


def test_mixed_direction_sort_uses_spark_nan_null_order() -> None:
    with Session(batch_size=2) as session:
        frame = session.createDataFrame({"k": [1, 1, 0, 1, 1, 0], "v": [None, 3.0, 1.0, math.nan, -1.0, None]})
        rows = frame.orderBy(F.col("k").asc(), F.col("v").desc()).collect()
        values = [r["v"] for r in rows]
        assert math.isnan(values[2])
        assert [r["k"] for r in rows] == [0, 0, 1, 1, 1, 1]
        assert values[:2] == [1.0, None]
        assert values[3:] == [3.0, -1.0, None]


@pytest.mark.parametrize("operator", ["sort", "aggregate", "join"])
def test_state_limit_fails_whole_action(operator: str) -> None:
    with Session(max_state_rows=2) as session:
        frame = session.createDataFrame({"k": [1, 2, 3]})
        plan = {
            "sort": lambda: frame.orderBy("k"),
            "aggregate": lambda: frame.groupBy("k").agg(F.count().alias("n")),
            "join": lambda: frame.join(frame, "k", "inner"),
        }[operator]()
        with pytest.raises(QueryError, match="maxStateRows") as exc:
            plan.toArrow()
        assert exc.value.code == "resource_limit"


def test_integer_sum_overflow_and_incompatible_schemas() -> None:
    with Session() as session:
        large = session.createDataFrame({"x": [2**63 - 1, 1]})
        with pytest.raises(QueryError) as error:
            large.groupBy().agg(F.sum("x").alias("total")).collect()
        assert error.value.code == "numeric_overflow"
        with pytest.raises(QueryError) as error:
            large.unionAll(session.createDataFrame({"x": ["value"]})).collect()
        assert error.value.code == "invalid_query"
        with pytest.raises(QueryError, match="Duplicate output"):
            duplicate = session.createDataFrame({"k": [1], "v": [2]})
            duplicate.join(duplicate, "k", "inner").collect()


@pytest.mark.parametrize("descending", [True, False])
def test_top_k_matches_full_sort_beyond_state_limit(descending: bool) -> None:
    # Repeat identical rows deliberately so a boundary can split a run of ties.
    keys = [None, "a", "😀", "\ue000", "b", "a"]
    values = [float("nan"), None, -1.2, float("inf"), 4.5, 4.5, -float("inf")]
    pairs = [(k, v) for k in keys for v in values] * 2
    table = pa.table({"label": [k for k, _ in pairs], "score": [v for _, v in pairs]})
    order = (
        [F.col("score").desc(), F.col("label").asc()] if descending else [F.col("label").asc(), F.col("score").desc()]
    )
    k = 23
    with Session(batch_size=3) as session:
        expected = session.createDataFrame(table).orderBy(*order).collect()[:k]
    with Session(batch_size=3, max_state_rows=k) as session:
        df = session.createDataFrame(table).orderBy(*order)
        with pytest.raises(QueryError, match="maxStateRows"):
            df.collect()
        got = df.limit(k).toArrow()
        assert all(len(batch) <= 3 for batch in got.to_batches())

    def normalized(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
        return [(r["label"], "NaN" if r["score"] is not None and math.isnan(r["score"]) else r["score"]) for r in rows]

    assert normalized(got.to_pylist()) == normalized(expected)


def test_top_k_empty_zero_and_k_larger_than_input() -> None:
    with Session(batch_size=2, max_state_rows=3) as session:
        empty_table = pa.table({"v": pa.array([], type=pa.int32())})
        empty = session.createDataFrame(empty_table)
        assert empty.orderBy("v").limit(3).toArrow().equals(empty_table)
        source = session.createDataFrame({"v": [2, 1]})
        assert source.orderBy("v").limit(3).collect() == [{"v": 1}, {"v": 2}]
        assert source.orderBy("v").limit(0).collect() == []
        with pytest.raises(QueryError, match="Unknown column"):
            source.orderBy("missing").limit(0).collect()


@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64(), pa.float64()])
def test_global_numeric_aggregates_on_sliced_nullable_input(dtype: pa.DataType, tmp_path: Path) -> None:
    # One IPC batch deliberately sliced at non-byte-aligned validity offsets in C#.
    values = [None, None, None, 8, 10, 12, None, 16, None, 20, 22, None, -2]
    source = pa.table({"v": pa.array(values, type=dtype)})
    path = tmp_path / "numbers.arrows"
    with path.open("wb") as sink, pa.ipc.new_stream(sink, source.schema) as writer:
        writer.write_table(source)
    with Session(batch_size=3) as session:
        result = (
            session.read.arrow(path)
            .groupBy()
            .agg(
                F.count().alias("rows"),
                F.count("v").alias("known"),
                F.sum("v").alias("total"),
                F.avg("v").alias("mean"),
                F.max("v").alias("max"),
            )
            .toArrow()
        )
    known = [v for v in values if v is not None]
    assert result.to_pylist() == [
        {"rows": len(values), "known": len(known), "total": sum(known), "mean": sum(known) / len(known), "max": 22}
    ]
    assert result.schema.field("total").type == (pa.float64() if dtype == pa.float64() else pa.int64())
    assert result.schema.field("mean").type == pa.float64()


def test_global_numeric_accumulators_preserve_cross_batch_order() -> None:
    with Session(batch_size=2) as session:
        values = session.createDataFrame({"v": [1.0e16, 0.0, -1.0e16, 1.0]})
        assert values.groupBy().agg(F.sum("v").alias("s"), F.avg("v").alias("a")).collect() == [{"s": 1.0, "a": 0.25}]
        overflow = session.createDataFrame({"v": [2**63 - 1, 0, 1, -1]})
        with pytest.raises(QueryError) as error:
            overflow.groupBy().agg(F.sum("v").alias("s")).collect()
        assert error.value.code == "numeric_overflow"
        # Integer AVG accumulates as double and can represent a running total beyond Int64.
        assert overflow.groupBy().agg(F.avg("v").alias("a")).collect() == [{"a": float(2**61)}]


def test_aggregate_scalar_arguments_both_frontends_and_pushdown(tmp_path: Path) -> None:
    from decimal import Decimal

    import pyarrow.parquet as pq

    path = tmp_path / "costs.parquet"
    pa_type = pa.decimal128(15, 2)
    pq.write_table(
        pa.table(
            {
                "g": ["x", "x", "y", "y"],
                "p": pa.array([Decimal("2.10"), None, Decimal("1.05"), Decimal("-3.00")], pa_type),
                "n": [4, 2, 2, None],
                "__arg_3": [1, 2, 3, 4],
                "unused": range(4),
            }
        ),
        path,
    )
    with Session(batch_size=1, max_state_rows=1, spill_directory=tmp_path) as session:
        frame = session.read.parquet(path)
        frame.createOrReplaceTempView("costs")
        value = F.col("p") * F.col("n")
        api = frame.groupBy("g").agg(F.sum(value).alias("total"), F.count(value).alias("present"))
        sql = session.sql("SELECT g, SUM(p * n) AS total, COUNT(p * n) AS present FROM costs GROUP BY g")
        expected = [
            {"g": "x", "total": Decimal("8.40"), "present": 1},
            {"g": "y", "total": Decimal("2.10"), "present": 1},
        ]
        assert api.orderBy("g").collect() == sql.orderBy("g").collect() == expected
        assert api.profile()["parquetColumnChunksRead"] == 3
        assert frame.agg(F.count(F.lit(1)).alias("n")).collect() == [{"n": 4}]
        assert frame.agg(F.count(F.lit(1)).alias("n")).profile()["parquetColumnChunksRead"] == 0
