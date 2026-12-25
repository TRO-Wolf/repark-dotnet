"""Nested local Arrow payloads retain ordered entries and validity through IPC."""

from __future__ import annotations

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


def test_nested_ipc_slices_and_duplicate_map_entries_survive_selection() -> None:
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("payload", pa.struct([("values", pa.list_(pa.int32())), ("attrs", pa.map_(pa.string(), pa.int64()))])),
        ]
    )
    table = pa.Table.from_pylist(
        [
            {"id": 0, "payload": {"values": [0], "attrs": [("a", 42)]}},
            {"id": 1, "payload": None},
            {"id": 2, "payload": {"values": [], "attrs": []}},
            {"id": 3, "payload": {"values": [1, None], "attrs": [("z", 1), ("z", None)]}},
            {"id": 4, "payload": {"values": None, "attrs": None}},
        ],
        schema=schema,
    ).slice(1)
    with Session(batch_size=2) as engine:
        frame = engine.createDataFrame(table)
        assert frame.toArrow().equals(table)
        payload = F.col("payload")
        projected = frame.filter(F.col("id") != 4).select(
            payload.getField("values").alias("values"), payload.getField("attrs").alias("attrs")
        )
        actual = projected.toArrow()
        actual.validate(full=True)
        assert actual.to_pydict() == {
            "values": [None, [], [1, None]],
            "attrs": [None, [], [("z", 1), ("z", None)]],
        }
        assert frame.orderBy(F.col("id").desc()).toArrow().equals(table.take([3, 2, 1, 0]))
        keys = engine.createDataFrame({"id": [2, 3, 5]})
        joined = keys.join(frame, on="id", how="left").orderBy("id").toArrow()
        assert joined.to_pylist() == [*table.slice(1, 2).to_pylist(), {"id": 5, "payload": None}]


@pytest.mark.parametrize(
    "dtype", [pa.list_(pa.uint64()), pa.map_(pa.string(), pa.large_binary()), pa.large_list(pa.int32())]
)
def test_ipc_rejects_unsupported_nested_types_before_reading_rows(dtype: pa.DataType) -> None:
    with Session() as engine, pytest.raises(QueryError, match="unsupported Arrow type"):
        engine.createDataFrame(pa.table({"payload": pa.array([], type=dtype)})).toArrow()
