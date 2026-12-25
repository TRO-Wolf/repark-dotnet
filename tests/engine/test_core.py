from __future__ import annotations

import itertools
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet._transport import QueryError


def test_scan_splits_ipc_batch_and_preserves_offsets_and_ownership(tmp_path: Path) -> None:
    path = tmp_path / "wide_batch.arrow"
    original = pa.table(
        {
            "id": list(range(23)),
            "value": ["k" * i if i % 4 else None for i in range(23)],
            "enabled": [None if i % 5 == 0 else i % 2 == 0 for i in range(23)],
        }
    )
    with path.open("wb") as sink, pa.ipc.new_stream(sink, original.schema) as writer:
        writer.write_table(original)

    with Session(batch_size=3) as session:
        scanned = session.read.arrow(path)
        with scanned.iter_batches() as stream:
            batches = list(stream)
        assert list(map(len, batches)) == [3] * 7 + [2]
        assert pa.Table.from_batches(batches).equals(original)

        # Sort retains the projected views while the scan advances and releases its input.
        result = (
            scanned.filter(F.col("id") >= 2)
            .select("id", "value", F.col("value").alias("copy"), "enabled")
            .limit(17)
            .orderBy(F.col("id").desc())
            .collect()
        )
        assert result == [{**row, "copy": row["value"]} for row in original.to_pylist()[2:19][::-1]]


def test_nullable_boolean_truth_table() -> None:
    pairs = list(itertools.product((True, False, None), repeat=2))
    with Session() as session:
        data = session.createDataFrame({"a": [a for a, _ in pairs], "b": [b for _, b in pairs]})
        a, b = data["a"], data["b"]
        rows = data.select(
            (a & b).alias("and"),
            (a | b).alias("or"),
            (~a).alias("not"),
            a.isNull().alias("missing"),
            a.isNotNull().alias("known"),
        ).collect()
        for (x, y), row in zip(pairs, rows, strict=True):
            expected_and = False if False in (x, y) else None if None in (x, y) else True
            expected_or = True if True in (x, y) else None if None in (x, y) else False
            assert row == {
                "and": expected_and,
                "or": expected_or,
                "not": None if x is None else not x,
                "missing": x is None,
                "known": x is not None,
            }


def test_numeric_coercion_literals_nan_and_unicode_order() -> None:
    with Session(batch_size=3) as session:
        data = session.createDataFrame(
            pa.table(
                {
                    "i": pa.array([1, 2, None], type=pa.int32()),
                    "f": [float("nan"), None, 3.5],
                    "s": ["\U00010000", "\ue000", None],
                }
            )
        )
        rows = data.select(
            (data["i"] + 1).alias("small"),
            (data["i"] + 2**32).alias("wide"),
            (data["i"] * 1.5).alias("double"),
            (data["f"] > 10.0).alias("above"),
            (data["f"] == data["f"]).alias("same"),
            (data["s"] > "\ue000").alias("after"),
        ).toArrow()
        assert rows.schema.types == [pa.int32(), pa.int64(), pa.float64(), pa.bool_(), pa.bool_(), pa.bool_()]
        assert rows.to_pydict() == {
            "small": [2, 3, None],
            "wide": [2**32 + 1, 2**32 + 2, None],
            "double": [1.5, 3.0, None],
            "above": [True, None, False],
            "same": [True, None, True],
            "after": [True, False, None],
        }


def test_checked_arithmetic_and_early_limit() -> None:
    with Session(batch_size=1) as session:
        data = session.createDataFrame(pa.table({"i": pa.array([4, 2**31 - 1], type=pa.int32())}))
        projected = data.select((data["i"] + 1).alias("value"))
        assert projected.limit(1).collect() == [{"value": 5}]
        with pytest.raises(QueryError) as error:
            projected.collect()
        assert error.value.code == "numeric_overflow"


def test_filter_gathers_sparse_rows_and_preserves_empty_schema() -> None:
    with Session() as session:
        data = session.createDataFrame(
            {"id": [0, 1, 2, 3, 4], "keep": [None, True, False, True, False], "s": ["A", "", None, "安", "B"]}
        )
        assert data.filter(data["keep"]).collect() == [
            {"id": 1, "keep": True, "s": ""},
            {"id": 3, "keep": True, "s": "安"},
        ]
        empty = data.filter(data["id"] < 0).select("s").toArrow()
        assert empty.num_rows == 0
        assert empty.schema == pa.schema([pa.field("s", pa.string())])
        for invalid in (
            data.select("no_column"),
            data.filter(data["s"]),
            data.select("id", "id"),
            data.select((data["id"] + data["s"]).alias("bad")),
        ):
            with pytest.raises(QueryError) as error:
                invalid.limit(0).collect()
            assert error.value.code == "invalid_query"


def test_replace_append_drop_and_distinct_preserve_schema_order() -> None:
    with Session(batch_size=2) as session:
        data = session.createDataFrame({"a": [None, 1, 1, None], "b": ["x", "y", "y", "x"]})
        result = (
            data.withColumn("a", data["a"] + 1)
            .withColumn("c", data["b"])
            .drop("b", "absent")
            .distinct()
            .orderBy("a")
            .toArrow()
        )
        assert result.column_names == ["a", "c"]
        assert result.to_pylist() == [{"a": None, "c": "x"}, {"a": 2, "c": "y"}]
        assert data.drop("missing").collect() == data.collect()
        with pytest.raises(QueryError):
            data.drop("a", "b").collect()


@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64()])
def test_integral_filter_kernel_matches_scalar_predicate(dtype: pa.DataType) -> None:
    import operator

    values = [((i * 31) % 41) - 20 for i in range(109)]
    with Session(batch_size=63) as session:
        for inputs in (values, [None if i % 5 == 0 else v for i, v in enumerate(values)]):
            data = session.createDataFrame(pa.table({"x": pa.array(inputs, type=dtype)}))
            for compare in (operator.lt, operator.le, operator.ge, operator.gt, operator.eq, operator.ne):
                got = data.filter(compare(data["x"], 3)).collect()
                assert got == [{"x": x} for x in inputs if x is not None and compare(x, 3)]
