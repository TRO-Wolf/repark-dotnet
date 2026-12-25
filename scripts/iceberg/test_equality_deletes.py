"""Verify native equality-delete field identity, scope, sequence, and query limits."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _native_delete_fixture import NativeDeleteFixture, NativeFile, descriptor
from repark_dotnet import QueryError, Session

NAME = "local.lab.values"
SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("label", pa.string()),
        ("score", pa.float64()),
        ("payload", pa.int64()),
        ("region", pa.string()),
    ]
)
_EqualityValues = list[list[int | float | str | None]]
_EqualityFixture = tuple[
    Session, NativeDeleteFixture, NativeFile, Callable[[list[int], _EqualityValues, list[pa.DataType]], NativeFile]
]


@pytest.fixture
def lab(tmp_path: Path) -> Iterator[_EqualityFixture]:
    store = NativeDeleteFixture(tmp_path, "lab", "values", SCHEMA)
    data = store.data(
        "data.parquet",
        pa.Table.from_pylist(
            [
                {"id": 1, "label": "x", "score": 0.0, "payload": 0, "region": "eu"},
                {"id": 1, "label": "x", "score": -0.0, "payload": 1, "region": "eu"},
                {"id": 1, "label": "y", "score": float("nan"), "payload": 2, "region": "eu"},
                {"id": 2, "label": None, "score": 4.5, "payload": 3, "region": "eu"},
                {"id": None, "label": "x", "score": None, "payload": 4, "region": "eu"},
            ],
            schema=SCHEMA,
        ),
        row_group_size=5,
    )
    active: set[NativeFile] = set()

    def add(ids: list[int], columns: _EqualityValues, types: list[pa.DataType]) -> NativeFile:
        path = store.directory / f"equality-{len(active)}.parquet"
        fields = [
            pa.field(f"renamed{i}", typ, metadata={"PARQUET:field_id": str(i)})
            for i, typ in zip(ids, types, strict=True)
        ]
        rows = pa.Table.from_arrays(columns, schema=pa.schema(fields))
        pq.write_table(rows, path, row_group_size=1)
        file = descriptor(path, len(rows), content=2, sequence=3)
        file.equality_ids = ids[::-1]
        active.add(file)
        store.publish([data], active)
        return file

    store.publish([data])
    with Session(batch_size=2) as session:
        session.register_catalog("local", store.catalog)
        yield session, store, data, add


def test_hidden_composite_key_uses_ids_nulls_and_duplicate_deletes(lab: _EqualityFixture) -> None:
    session, _, _, add = lab
    add([1, 2], [[1, 1, 2, None], ["x", "x", None, "x"]], [pa.int64(), pa.string()])
    frame = session.read.iceberg(NAME, reader="native", columns=["payload"])
    assert frame.collect() == [{"payload": 2}]
    assert frame.count() == 1
    assert frame.profile()["arrowScans"] == 0


def test_double_equality_respects_signed_zero_nan_and_null(lab: _EqualityFixture) -> None:
    session, _, _, add = lab
    add([3], [[-0.0, -float("nan"), None]], [pa.float64()])
    frame = session.read.iceberg(NAME, reader="native", columns=["payload"])
    assert frame.collect() == [{"payload": 0}, {"payload": 3}]


def test_invalid_key_type_fails_before_limit(lab: _EqualityFixture) -> None:
    session, _, _, add = lab
    add([1], [["1"]], [pa.string()])
    with pytest.raises(QueryError, match="incompatible Iceberg equality"):
        session.read.iceberg(NAME, reader="native").limit(0).collect()


def test_distinct_key_budget_includes_shared_query_state(lab: _EqualityFixture) -> None:
    session, _, _, add = lab
    add([1], [[1, 1, 2]], [pa.int64()])
    with Session(max_state_rows=1) as limited:
        limited.register_catalog("local", session._catalogs["local"])
        with pytest.raises(QueryError, match="maxStateRows"):
            limited.read.iceberg(NAME, reader="native").count()


def test_only_strictly_older_data_is_deleted_and_unpartitioned_keys_are_global(lab: _EqualityFixture) -> None:
    session, store, data, add = lab
    delete = add([1], [[1]], [pa.int64()])
    store.add_region_spec(5)
    data = replace(data, spec_id=1, partition={1000: "eu"}, sequence_number=2)

    def planned(sequence: int) -> set[NativeFile]:
        store.publish([data], {replace(delete, sequence_number=sequence)})
        plan = session.read.plan_iceberg(NAME, reader="native")
        visible = session.read.iceberg(NAME, reader="native", columns=["payload"]).collect()
        assert visible == (
            [{"payload": 3}, {"payload": 4}] if plan.delete_files else [{"payload": i} for i in range(5)]
        )
        assert plan.delete_files in {0, 1}
        return {delete} if plan.delete_files else set()

    assert planned(1) == planned(2) == set()
    assert planned(3) == {delete}
    delete = replace(delete, spec_id=1, partition={1000: "us"})
    assert planned(3) == set()
    delete = replace(delete, partition={1000: "eu"})
    assert planned(3) == {delete}
