"""Column predicate wiring and native semantics across both Python façades."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from typing import cast

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as SF


@pytest.mark.parametrize("column", [F.col, SF.col])
def test_membership_wire_literals_columns_and_collections(column: Callable[[str], F.Column]) -> None:
    value, other = column("value"), column("other")
    literals = [None, True, 3, 2.5, "literal.with.dots", Decimal("1.20"), date(2026, 1, 2), datetime(2026, 1, 2, 3)]
    expected = {"op": "in", "arg": {"col": "value"}, "args": [F.lit(item)._expr for item in literals]}
    assert value.isin(*literals)._expr == expected
    assert value.isin(literals)._expr == expected
    assert value.isin(tuple(literals))._expr == expected
    assert value.isin(other, "a.b", None)._expr == {
        "op": "in",
        "arg": {"col": "value"},
        "args": [{"col": "other"}, {"lit": "a.b"}, {"lit": None}],
    }
    assert sorted(cast(list[dict[str, int]], value.isin({2, 1})._expr["args"]), key=lambda item: item["lit"]) == [
        {"lit": 1},
        {"lit": 2},
    ]
    assert value.isin()._expr == value.isin([])._expr == value.isin(())._expr == value.isin(set())._expr
    assert value.isin()._expr["args"] == []


@pytest.mark.parametrize("column", [F.col, SF.col])
def test_between_and_string_predicate_wire_keeps_literals_distinct(column: Callable[[str], F.Column]) -> None:
    value, other = column("value"), column("other")
    assert value.between(Decimal("1.20"), other)._expr == {
        "op": "between",
        "arg": {"col": "value"},
        "left": F.lit(Decimal("1.20"))._expr,
        "right": {"col": "other"},
    }
    assert value.between(date(2026, 1, 1), date(2026, 2, 1))._expr["left"] == F.lit(date(2026, 1, 1))._expr
    for method, op in [("contains", "contains"), ("startswith", "startsWith"), ("endswith", "endsWith")]:
        call = cast(Callable[[F.Column | F.Scalar], F.Column], getattr(value, method))
        assert call("a.b")._expr == {"op": op, "left": {"col": "value"}, "right": {"lit": "a.b"}}
        assert call(other)._expr["right"] == {"col": "other"}
        assert call(None)._expr["right"] == {"lit": None}
    assert value.like("a._%")._expr == {"op": "like", "left": {"col": "value"}, "right": {"lit": "a._%"}}
    assert value._expr == {"col": "value"}


def test_spark_predicates_retain_spark_column_methods_and_nonfinite_literals() -> None:
    value = SF.col("`value.with.dots`")
    predicates: list[SF.Column] = [
        value.isin(1, None),
        value.between(0, 2),
        value.contains("."),
        value.startswith("a"),
        value.endswith("z"),
        value.like("a%"),
    ]
    assert all(type(predicate) is SF.Column for predicate in predicates)
    assert all(type(predicate.alias("p").cast("boolean")) is SF.Column for predicate in predicates)
    assert value._expr == {"col": "value.with.dots"}
    nan = SF.lit(float("nan"))._expr
    assert value.isin(float("nan"))._expr["args"] == [nan]
    assert value.between(float("-inf"), float("inf"))._expr["left"] == SF.lit(float("-inf"))._expr
    with pytest.raises(ValueError, match="finite"):
        F.col("v").isin(float("nan"))


@pytest.mark.parametrize("column", [F.col, SF.col])
@pytest.mark.parametrize("bad", [object(), {"a": 1}, [[1]], 1j])
def test_invalid_membership_literals_fail_before_execution(column: Callable[[str], F.Column], bad: object) -> None:
    with pytest.raises(TypeError, match="Unsupported literal type"):
        column("v").isin(bad)


@pytest.mark.parametrize("column", [F.col, SF.col])
@pytest.mark.parametrize("pattern", [None, 3, F.col("pattern"), ["x"]])
def test_like_requires_a_literal_string(column: Callable[[str], F.Column], pattern: object) -> None:
    with pytest.raises(TypeError, match="literal string pattern"):
        column("s").like(cast(str, pattern))


@pytest.mark.parametrize("column", [F.col, SF.col])
def test_predicates_reject_invalid_bounds_and_preserve_lazy_boolean_guard(column: Callable[[str], F.Column]) -> None:
    with pytest.raises(TypeError, match="Unsupported literal type"):
        column("v").between(cast(F.Scalar, object()), 1)
    with pytest.raises(ValueError, match="signed 64-bit"):
        column("v").isin(2**63)
    with pytest.raises(TypeError, match="predicates"):
        bool(column("v").isin(1))
    with pytest.raises(TypeError, match="Unsupported literal type"):
        column("v").isin([1], 2)


@pytest.mark.parametrize("spark_facade", [False, True])
def test_runtime_membership_and_between_three_valued_logic(spark_facade: bool) -> None:
    session = SparkSession.builder.create() if spark_facade else Session(batch_size=2)
    column = SF.col if spark_facade else F.col
    with session:
        frame = session.createDataFrame(pa.table({"v": [None, -1, 0, 1, 2, 3], "other": [5, 5, 3, 9, 2, 2]}))
        result = frame.select(
            column("v").isin(1, column("other"), None).alias("member"),
            (~column("v").isin(1, None, 1)).alias("absent"),
            column("v").between(-1, 2).alias("ranged"),
            column("v").between(None, 0).alias("null_lower"),
            column("v").between(0, None).alias("null_upper"),
            column("v").isin([]).alias("empty"),
        ).toArrow()
        assert result.to_pydict() == {
            "member": [None, None, None, True, True, None],
            "absent": [None, None, None, False, None, None],
            "ranged": [None, True, True, True, True, False],
            "null_lower": [None, None, None, False, False, False],
            "null_upper": [None, False, None, None, None, None],
            "empty": [False] * 6,
        }
        assert all(pa.types.is_boolean(field.type) for field in result.schema)
        assert frame.filter(column("v").isin(1, 2)).toArrow().to_pydict()["v"] == [1, 2]


@pytest.mark.parametrize("spark_facade", [False, True])
def test_runtime_typed_membership_and_literal_string_predicates(spark_facade: bool) -> None:
    session = SparkSession.builder.create() if spark_facade else Session(batch_size=1)
    column = SF.col if spark_facade else F.col
    with session:
        frame = session.createDataFrame(
            pa.table(
                {
                    "s": [None, "a.b", "a%b", "a_b", "🍎", ""],
                    "other": ["a", "b", "%", "_", "🍎", ""],
                    "d": [
                        None,
                        date(2026, 1, 1),
                        date(2026, 1, 2),
                        date(2026, 1, 3),
                        date(2026, 1, 4),
                        date(2026, 1, 5),
                    ],
                    "amount": [
                        None,
                        Decimal("1.20"),
                        Decimal("1.30"),
                        Decimal("2.00"),
                        Decimal("0.00"),
                        Decimal("3.00"),
                    ],
                }
            )
        )
        actual = (
            frame.select(
                column("s").contains(column("other")).alias("dynamic"),
                column("s").contains("%").alias("percent"),
                column("s").startswith("a.").alias("prefix"),
                column("s").endswith("_b").alias("suffix"),
                column("s").like("_").alias("single"),
                column("s").isin("a.b", "🍎").alias("member"),
                column("d").between(date(2026, 1, 2), date(2026, 1, 3)).alias("days"),
                column("d").isin(date(2026, 1, 2), None).alias("day_member"),
                column("amount").isin(Decimal("1.20"), 2).alias("numbers"),
            )
            .toArrow()
            .to_pydict()
        )
        assert actual == {
            "dynamic": [None, True, True, True, True, True],
            "percent": [None, False, True, False, False, False],
            "prefix": [None, True, False, False, False, False],
            "suffix": [None, False, False, True, False, False],
            "single": [None, False, False, False, True, False],
            "member": [None, True, False, False, True, False],
            "days": [None, False, True, True, False, False],
            "day_member": [None, None, True, None, None, None],
            "numbers": [None, True, False, True, False, False],
        }


@pytest.mark.parametrize("spark_facade", [False, True])
def test_runtime_predicate_type_errors_are_reported_during_analysis(spark_facade: bool) -> None:
    session = SparkSession.builder.create() if spark_facade else Session()
    column = SF.col if spark_facade else F.col
    with session:
        frame = session.createDataFrame({"number": [1], "text": ["one"]})
        predicates = [
            column("number").isin("one"),
            column("number").between(0, "one"),
            column("number").contains("1"),
            column("text").startswith(1),
            column("text").endswith(1),
            column("text").isin(column("missing")),
        ]
        for predicate in predicates:
            with pytest.raises(QueryError):
                frame.select(predicate.alias("p")).toArrow()
