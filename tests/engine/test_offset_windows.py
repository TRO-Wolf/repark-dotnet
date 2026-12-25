"""Offset windows and explicit null ordering in the core and Spark-shaped APIs."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Protocol, cast

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session, Window, WindowSpec
from repark_dotnet import functions as F
from repark_dotnet.dataframe import DataFrame
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as SF
from repark_dotnet.spark.sql.dataframe import DataFrame as SparkDataFrame


class _WindowFunction(Protocol):
    def over(self, window: WindowSpec) -> F.Column: ...


_OffsetFunction = Callable[[str | F.Column, int, F.Scalar], _WindowFunction]


@pytest.mark.parametrize(("function", "name"), [(F.lag, "lag"), (F.lead, "lead"), (SF.lag, "lag"), (SF.lead, "lead")])
@pytest.mark.parametrize("offset", [0, 1, -3, -(2**31 - 1), 2**31 - 1])
def test_offset_wire_named_columns_signed_offsets_and_literal_defaults(
    function: _OffsetFunction, name: str, offset: int
) -> None:
    spec = Window.partitionBy("group").orderBy(F.col("order").desc_nulls_first())
    default = Decimal("7.50")
    actual = function(F.col("value"), offset, default).over(spec)
    assert actual._expr == {
        "window": {
            "fn": name,
            "column": "value",
            "offset": offset,
            "default": F.lit(default)._expr,
            "partition": ["group"],
            "order": [{"column": "order", "descending": True, "nullsFirst": True}],
        }
    }
    assert function("value", offset, None).over(spec)._expr["window"] == {
        **cast(dict[str, object], actual._expr["window"]),
        "default": {"lit": None},
    }


def test_spark_offsets_return_spark_columns_and_keep_literal_types() -> None:
    spec = Window.orderBy(SF.col("`sort.key`").asc_nulls_last())
    columns: list[SF.Column] = [SF.lag("`value.key`").over(spec), SF.lead(SF.col("`value.key`")).over(spec)]
    assert all(type(column) is SF.Column for column in columns)
    assert all(type(column.alias("result").cast("long")) is SF.Column for column in columns)
    for column in columns:
        definition = cast(dict[str, object], column._expr["window"])
        assert definition["column"] == "value.key"
        assert definition["offset"] == 1
        assert definition["default"] == {"lit": None}
    for default in (date(2026, 2, 3), datetime(2026, 2, 3, 4, 5), "a.b", True):
        definition = cast(dict[str, object], SF.lag("value", 1, default).over(spec)._expr["window"])
        assert definition["default"] == SF.lit(default)._expr
    definition = cast(dict[str, object], SF.lead("value", 1, float("nan")).over(spec)._expr["window"])
    assert definition["default"] == SF.lit(float("nan"))._expr


@pytest.mark.parametrize("function", [F.lag, F.lead, SF.lag, SF.lead])
def test_offset_argument_errors_and_explicit_frames(function: _OffsetFunction) -> None:
    spec = Window.orderBy("id")
    for offset in (True, 1.0, "1", None, F.col("id")):
        with pytest.raises(TypeError, match="integer literal"):
            function("value", cast(int, offset), None)
    for offset in (-(2**31), 2**31, 2**63):
        with pytest.raises(ValueError, match="2147483647"):
            function("value", offset, None)
    for value in (F.col("value") + 1, F.lit(1)):
        with pytest.raises(TypeError, match="source column"):
            function(value, 1, None)
    for default in (F.col("fallback"), F.lit(1)):
        with pytest.raises(TypeError, match="literal value"):
            function("value", 1, cast(F.Scalar, default))
    with pytest.raises(TypeError, match="Unsupported literal type"):
        function("value", 1, cast(F.Scalar, object()))
    with pytest.raises(TypeError, match="Window specification"):
        function("value", 1, None).over(cast(WindowSpec, object()))
    with pytest.raises(ValueError, match="require ORDER BY"):
        function("value", 1, None).over(Window.partitionBy("group"))
    framed = spec.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    for window in (framed, framed.partitionBy("group"), framed.orderBy("other")):
        with pytest.raises(ValueError, match="explicit window frame"):
            function("value", 1, None).over(window)
    for rank in (F.rank(), F.dense_rank(), F.row_number()):
        assert rank.over(framed)._expr == rank.over(spec)._expr


@pytest.mark.parametrize("column", [F.col, SF.col])
@pytest.mark.parametrize(
    ("method", "descending", "nulls_first"),
    [
        ("asc_nulls_first", False, True),
        ("asc_nulls_last", False, False),
        ("desc_nulls_first", True, True),
        ("desc_nulls_last", True, False),
    ],
)
def test_null_ordering_methods_and_functions_wire(
    column: Callable[[str], F.Column], method: str, descending: bool, nulls_first: bool
) -> None:
    value = column("value")
    method_call = cast(Callable[[], F._SortKey], getattr(value, method))
    key = method_call()
    expected = {"column": "value", "descending": descending, "nullsFirst": nulls_first}
    assert key._wire() == expected
    module = SF if column is SF.col else F
    function = cast(Callable[[str | F.Column], F._SortKey], getattr(module, method))
    assert function(value)._wire() == function("value")._wire() == expected
    native = DataFrame(cast(Session, object()), {"op": "scan", "name": "input"})
    assert native.orderBy(key)._plan["keys"] == [expected]
    spark = SparkDataFrame(cast(SparkSession, object()), native)
    assert spark.orderBy(key)._frame._plan["keys"] == [expected]
    definition = cast(dict[str, object], F.rank().over(Window.orderBy(key))._expr["window"])
    assert definition["order"] == [expected]
    assert native.orderBy("value")._plan["keys"] == [{"column": "value", "descending": False}]
    assert value.asc()._wire() == {"column": "value", "descending": False}
    assert value.desc()._wire() == {"column": "value", "descending": True}
    with pytest.raises(ValueError, match="only once"):
        native.orderBy(key, ascending=not descending)
    with pytest.raises(TypeError, match="source column"):
        function(value + 1)


@pytest.mark.parametrize("spill", [False, True])
def test_runtime_mixed_rank_lead_lag_nulls_signed_offsets_and_spill(tmp_path: Path, spill: bool) -> None:
    source = [
        {
            "id": i,
            "grp": None if i % 13 == 0 else i % 3,
            "score": None if i % 7 == 0 else i % 5,
            "value": None if i % 11 == 0 else i * 10,
        }
        for i in range(120)
    ]
    directory = tmp_path / "spill"
    directory.mkdir()
    with Session(
        batch_size=3,
        max_state_rows=8 if spill else 1000,
        max_memory_bytes=512 * 1024,
        spill_directory=directory if spill else None,
    ) as session:
        frame = session.createDataFrame(source)
        spec = Window.partitionBy("grp").orderBy(F.col("score").asc_nulls_last())
        result = frame.select(
            "id",
            F.row_number().over(spec).alias("n"),
            F.rank().over(spec).alias("r"),
            F.dense_rank().over(spec).alias("d"),
            F.lag("value", 1, -999).over(spec).alias("lag"),
            F.lead("value", 2, -888).over(spec).alias("lead"),
            F.lag("value", 0, -777).over(spec).alias("same"),
            F.lead("value", -1, -666).over(spec).alias("backward"),
            F.lag("value", -1, -555).over(spec).alias("forward"),
        ).orderBy("id")
        expected: dict[int | None, dict[str, int | None]] = {}
        for group in {row["grp"] for row in source}:
            members = [row for row in source if row["grp"] == group]
            members.sort(key=lambda row: (row["score"] is None, row["score"] or 0))
            rank, dense, previous = 0, 0, None
            for index, row in enumerate(members):
                if index == 0 or row["score"] != previous:
                    rank, dense = index + 1, dense + 1
                expected[row["id"]] = {
                    "id": row["id"],
                    "n": index + 1,
                    "r": rank,
                    "d": dense,
                    "lag": members[index - 1]["value"] if index else -999,
                    "lead": members[index + 2]["value"] if index + 2 < len(members) else -888,
                    "same": row["value"],
                    "backward": members[index - 1]["value"] if index else -666,
                    "forward": members[index + 1]["value"] if index + 1 < len(members) else -555,
                }
                previous = row["score"]
        assert result.collect() == [expected[i] for i in range(len(source))]
        profile = result.profile()
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        if spill:
            assert profile["spillRuns"] > 0
            with result.iter_batches() as batches:
                assert next(batches).num_rows > 0
        assert list(directory.iterdir()) == []


def test_runtime_offset_projection_replacement_boundaries_and_empty_input() -> None:
    with Session(batch_size=1) as session:
        frame = session.createDataFrame({"id": [0, 1, 2], "v": [None, 10, 20]})
        spec = Window.orderBy("id")
        assert frame.select(
            "id", (F.lag("v", 1, 0).over(spec) + F.lead("v", 1, 0).over(spec)).alias("neighbors")
        ).orderBy("id").collect() == [
            {"id": 0, "neighbors": 10},
            {"id": 1, "neighbors": None},
            {"id": 2, "neighbors": 10},
        ]
        assert frame.withColumn("v", F.lag("v", 1, -1).over(spec)).orderBy("id").collect() == [
            {"id": 0, "v": -1},
            {"id": 1, "v": None},
            {"id": 2, "v": 10},
        ]
        assert (
            frame.select(
                F.lead("v", 2**31 - 1, 7).over(spec).alias("far"),
                F.lag("v", -(2**31 - 1), 8).over(spec).alias("negative"),
            ).collect()
            == [{"far": 7, "negative": 8}] * 3
        )
        assert frame.limit(0).select(F.lag("v").over(spec).alias("v")).collect() == []
        with pytest.raises(QueryError, match="Unknown column"):
            frame.select(F.lag("missing").over(spec).alias("v")).limit(0).collect()


@pytest.mark.parametrize("spark_facade", [False, True])
def test_runtime_offset_typed_defaults_and_null_targets(spark_facade: bool) -> None:
    session = SparkSession.builder.create() if spark_facade else Session(batch_size=1)
    module = SF if spark_facade else F
    table = pa.table(
        {
            "id": [0, 1, 2],
            "text": [None, "a", "b"],
            "flag": [None, True, False],
            "day": pa.array([None, date(2026, 1, 1), date(2026, 1, 2)], pa.date32()),
            "stamp": pa.array([None, datetime(2026, 1, 1), datetime(2026, 1, 2)], pa.timestamp("us")),
            "amount": pa.array([None, Decimal("1.20"), Decimal("2.30")], pa.decimal128(10, 2)),
        }
    )
    defaults: dict[str, F.Scalar] = {
        "text": "a.b",
        "flag": False,
        "day": date(2025, 12, 31),
        "stamp": datetime(2025, 12, 31),
        "amount": Decimal("7.50"),
    }
    with session:
        frame = session.createDataFrame(table)
        spec = Window.orderBy(module.col("id").asc_nulls_last())
        result = frame.select(
            *[module.lag(name, 1, default).over(spec).alias(name) for name, default in defaults.items()]
        ).toArrow()
        for name, default in defaults.items():
            assert result[name].to_pylist() == [default, None, table[name][1].as_py()]
            assert result.schema.field(name).type == table.schema.field(name).type


@pytest.mark.parametrize(
    ("method", "expected"),
    [
        ("asc_nulls_first", [None, 1, 2]),
        ("asc_nulls_last", [1, 2, None]),
        ("desc_nulls_first", [None, 2, 1]),
        ("desc_nulls_last", [2, 1, None]),
    ],
)
def test_runtime_explicit_null_ordering_for_sorts_and_windows(method: str, expected: list[int | None]) -> None:
    with Session(batch_size=1) as session:
        frame = session.createDataFrame({"id": [0, 1, 2], "value": [2, None, 1]})
        key = cast(Callable[[], F._SortKey], getattr(F.col("value"), method))()
        assert frame.orderBy(key).toArrow()["value"].to_pylist() == expected
        result = frame.select("value", F.row_number().over(Window.orderBy(key)).alias("n")).orderBy("n")
        assert result.toArrow()["value"].to_pylist() == expected


@pytest.mark.parametrize("offset", [False, True])
@pytest.mark.parametrize("include_rank", [False, True])
def test_row_number_only_and_shared_peer_tracking_across_batches(offset: bool, include_rank: bool) -> None:
    with Session(batch_size=2) as session:
        frame = session.createDataFrame({"p": [1, 1, 1, 1, 2, 2], "k": ["a", "b", "b", None, "a", "a"]})
        window = Window.partitionBy("p").orderBy(F.col("k").asc_nulls_last())
        columns = [F.row_number().over(window).alias("n")]
        if offset:
            columns.append(F.lag("k").over(window).alias("prior"))
        if include_rank:
            columns.append(F.rank().over(window).alias("rank"))
            columns.append(F.dense_rank().over(window).alias("dense"))
        result = frame.select(*columns).toArrow().to_pydict()
        assert result["n"] == [1, 2, 3, 4, 1, 2]
        if offset:
            assert result["prior"] == [None, "a", "b", "b", None, "a"]
        if include_rank:
            assert result["rank"] == [1, 2, 2, 4, 1, 1]
            assert result["dense"] == [1, 2, 2, 3, 1, 1]
