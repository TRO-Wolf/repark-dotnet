from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from math import inf, isnan
from typing import Any

import pytest
from repark_dotnet import QueryError
from repark_dotnet.spark.sql import Row, SparkSession
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql import types as T


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    with SparkSession.builder.create() as session:
        yield session


def test_subset_dedup_preserves_selected_row_and_schema(spark: SparkSession) -> None:
    frame = spark.createDataFrame(
        [(1, "a", 3), (1, "b", 4), (None, "a", 5), (None, "a", 5)],
        "id BIGINT, payload STRING, __repark_dedup_rank INT NOT NULL",
    )
    deduped = frame.drop_duplicates(["id", "id"])
    assert deduped.schema == frame.schema
    rows = deduped.orderBy("id").collect()
    assert rows[0] == (None, "a", 5)
    assert rows[1] in [(1, "a", 3), (1, "b", 4)]
    assert len(frame.dropDuplicates().collect()) == 3
    assert frame.dropDuplicates([]).count() == 1
    assert frame.limit(0).dropDuplicates([]).count() == 0
    with pytest.raises(ValueError, match="Unknown deduplication"):
        frame.dropDuplicates(["missing"])
    with pytest.raises(TypeError, match="iterable of column names"):
        frame.dropDuplicates("id")


def test_union_by_name_null_projection_and_numeric_types(spark: SparkSession) -> None:
    left = spark.createDataFrame(
        [(1, Decimal("7.50"), date(2024, 2, 29))], "id INT NOT NULL, amount DECIMAL(6, 2), `day.key` DATE NOT NULL"
    )
    right = spark.createDataFrame([("q", 2, 10)], "text STRING NOT NULL, id BIGINT, amount INT")
    result = left.unionByName(right, allowMissingColumns=True)
    assert result.schema == (
        T.StructType().add("id", "bigint").add("amount", "decimal(12,2)").add("day.key", "date").add("text", "string")
    )
    assert result.orderBy("id").collect() == [
        (1, Decimal("7.50"), date(2024, 2, 29), None),
        (2, Decimal("10.00"), None, "q"),
    ]
    with pytest.raises(ValueError, match="same column names"):
        left.unionByName(right)
    with pytest.raises(TypeError, match="Unsupported union coercion"):
        left.select("id").unionByName(right.select(F.col("text").alias("id")))
    with spark.newSession() as other:
        with pytest.raises(ValueError, match="same native SparkSession"):
            left.unionByName(other.range(2), True)


def test_dropna_thresholds_and_nonfinite_values(spark: SparkSession) -> None:
    frame = spark.createDataFrame(
        [(10, None, None), (20, float("nan"), "x"), (30, inf, "y"), (40, 1.0, None)],
        "id INT NOT NULL, d DOUBLE, s STRING",
    )
    assert frame.na.drop(subset=["d", "s"]).collect() == [(30, inf, "y")]
    assert [row.id for row in frame.dropna("all", subset=["d", "s"]).collect()] == [20, 30, 40]
    assert [row.id for row in frame.dropna(thresh=2).collect()] == [20, 30, 40]
    assert frame.dropna(thresh=2, subset=["d", "d"]).collect() == [(30, inf, "y"), (40, 1.0, None)]
    assert frame.dropna(subset=[]).count() == 4
    assert frame.dropna(how="all", subset=[]).count() == 0
    assert frame.dropna(thresh=-1).count() == 4


def test_fillna_types_and_lazy_checked_casts(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = spark.createDataFrame(
        [(1, None, float("nan"), None, None, None), (2, 7, inf, "kept", True, None)],
        "id BIGINT, i INT, d DOUBLE, label STRING, flag BOOLEAN, price DECIMAL(7, 2)",
    )
    with monkeypatch.context() as patch:

        def refuse_action(*args: Any, **kwargs: Any) -> None:
            pytest.fail("Building a missing-value plan executed its input")

        patch.setattr(frame._frame._session, "_execute", refuse_action)
        filled = frame.na.fill({"i": 4, "d": 2.5, "label": "", "flag": False, "price": "3.99"}, subset=["ignored"])
        assert [field.nullable for field in filled.schema] == [True, False, False, False, False, True]
    assert filled.orderBy("id").collect() == [
        Row(id=1, i=4, d=2.5, label="", flag=False, price=Decimal("3.99")),
        Row(id=2, i=7, d=inf, label="kept", flag=True, price=Decimal("3.99")),
    ]
    numeric = frame.fillna(1.75)
    assert numeric.orderBy("id").first() == (1, 1, 1.75, None, None, Decimal("1.75"))
    assert [field.nullable for field in numeric.schema] == [True, True, False, True, True, True]
    first = frame.fillna(float("nan"), subset="d").orderBy("id").first()
    assert first is not None and isnan(first.d)
    with pytest.raises(QueryError):
        frame.fillna({"i": 1 << 50}).collect()
    assert frame.filter(F.col("i").isNotNull()).fillna({"i": 1 << 50}).count() == 1
    with pytest.raises(ValueError, match="Unknown column"):
        frame.na.fill({"missing": 1})


def test_grouped_aggregates_and_null_safe_predicates(spark: SparkSession) -> None:
    frame = spark.createDataFrame(
        [("a", 1, 0.0), ("a", 3, float("nan")), ("b", None, None)], "id STRING, `item.count` INT, reading DOUBLE"
    )
    totals = frame.groupBy("id").agg({"`item.count`": "SUM", "id": "count"}).orderBy("id")
    assert totals.columns == ["id", "sum(item.count)", "count(id)"]
    assert totals.collect() == [("a", 4, 2), ("b", None, 1)]
    assert frame.groupBy("id").mean("`item.count`").orderBy("id").collect() == [("a", 2.0), ("b", None)]
    assert frame.groupBy("id").min("`item.count`").orderBy("id").collect() == [("a", 1), ("b", None)]
    assert frame.groupBy("id").agg(F.max_by("id", "`item.count`").alias("latest")).orderBy("id").collect() == [
        ("a", "a"),
        ("b", None),
    ]
    with pytest.raises(TypeError, match="requires numeric"):
        frame.groupBy("id").sum("id")
    value = F.col("reading")
    predicates = frame.select(
        value.eqNullSafe(None).alias("missing"),
        value.eqNullSafe(float("nan")).alias("nan"),
        F.isnan(value).alias("is_nan"),
        F.col("`item.count`").between(0, 2).alias("small"),
    )
    assert [field.nullable for field in predicates.schema] == [False, False, False, True]
    assert predicates.collect() == [(False, False, False, True), (False, True, True, False), (True, False, False, None)]


@pytest.mark.parametrize(
    ("alias", "how", "expected"),
    [
        ("leftsemi", "left_semi", [(1, "a"), (1, "a")]),
        ("left_semi", "left_semi", [(1, "a"), (1, "a")]),
        ("SEMI", "left_semi", [(1, "a"), (1, "a")]),
        ("leftanti", "left_anti", [(None, "nil"), (2, "b")]),
        ("left_anti", "left_anti", [(None, "nil"), (2, "b")]),
        ("anti", "left_anti", [(None, "nil"), (2, "b")]),
    ],
)
def test_existence_join_aliases(
    spark: SparkSession, alias: str, how: str, expected: list[tuple[int | None, str]]
) -> None:
    left = spark.createDataFrame([("a", 1), ("a", 1), ("b", 2), ("nil", None)], "label STRING NOT NULL, id INT")
    right = spark.createDataFrame([(1, "x"), (1, "y"), (None, "z")], "id INT, label STRING")
    joined = left.join(right, "id", alias)
    assert joined._frame._plan["how"] == how
    assert joined.schema == T.StructType().add("id", "int").add("label", "string", nullable=False)
    assert joined.orderBy("id").collect() == expected


def test_when_builder_requires_an_open_conditional() -> None:
    with pytest.raises(TypeError, match="expects a Column predicate"):
        F.when(True, 1)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="requires an open conditional"):
        F.col("value").when(F.lit(True), 1)
    closed = F.when(F.lit(True), 1).otherwise(None)
    with pytest.raises(TypeError, match="requires an open conditional"):
        closed.otherwise(0)
