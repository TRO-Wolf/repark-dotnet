from __future__ import annotations

from datetime import date
from decimal import Decimal

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


def test_text_scalars_compose_in_filters_and_projections() -> None:
    with Session(batch_size=2) as session:
        frame = session.createDataFrame({"event.label": ["  Å😀e\u0301  ", "\tA\t", " \u00a0 ", "", None]})
        trimmed = F.trim("event.label")
        result = frame.filter(F.length(trimmed) > 0).select(
            F.length("event.label").alias("size"),
            F.upper(trimmed).alias("upper"),
            F.lower(trimmed).alias("lower"),
        )
        assert result.collect() == [
            {"size": 8, "upper": "Å😀E\u0301", "lower": "å😀e\u0301"},
            {"size": 3, "upper": "\tA\t", "lower": "\ta\t"},
            {"size": 3, "upper": "\u00a0", "lower": "\u00a0"},
        ]


def test_when_builds_independent_branches_and_infers_typed_nulls() -> None:
    with Session(batch_size=1) as session:
        frame = session.createDataFrame({"id": [0, 1, 2], "flag": [True, False, None]})
        flag = frame["flag"]
        day = F.when(flag, date(2024, 2, 29))
        other_day = day.when(frame["id"] == 1, date(2023, 12, 31))
        result = frame.select(
            F.year(day).alias("year"),
            F.month(other_day).alias("month"),
            F.dayofmonth(day.otherwise(date(2024, 2, 1))).alias("day"),
            F.when(flag, Decimal("1.25")).alias("decimal"),
        ).toArrow()
        assert result.schema == pa.schema(
            [
                pa.field("year", pa.int32()),
                pa.field("month", pa.int32()),
                pa.field("day", pa.int32(), nullable=False),
                pa.field("decimal", pa.decimal128(3, 2)),
            ]
        )
        assert result.to_pylist() == [
            {"year": 2024, "month": 2, "day": 29, "decimal": Decimal("1.25")},
            {"year": None, "month": 12, "day": 1, "decimal": None},
            {"year": None, "month": None, "day": 1, "decimal": None},
        ]


def test_when_evaluates_only_the_selected_branch() -> None:
    overflowing = F.lit(2**63 - 1) + 1
    with Session() as session:
        frame = session.createDataFrame({"flag": [True, None]})
        safe = F.when(frame["flag"], 1).when(frame["flag"], overflowing).otherwise(2)
        assert frame.select(safe.alias("value")).collect() == [{"value": 1}, {"value": 2}]
        with pytest.raises(QueryError) as error:
            frame.select(F.when(frame["flag"], 1).otherwise(overflowing)).collect()
        assert error.value.code == "numeric_overflow"
