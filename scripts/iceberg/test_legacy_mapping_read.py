"""Pin legacy identities to exact metadata paths in disposable v2 Parquet fixtures."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _native_delete_fixture import NativeFile, descriptor
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from test_nested_projection import TABLE, NestedFixture, field

PAIR = pa.struct([("number", pa.int64())])
SCHEMA = pa.schema([("left", PAIR), ("right", PAIR)])
MAPPING = [
    {"field-id": 1, "names": ["old.left", "left"], "fields": [{"field-id": 2, "names": ["n", "number"]}]},
    {"field-id": 3, "names": ["right"], "fields": [{"field-id": 4, "names": ["n", "number"]}]},
]


def publish(
    store: NestedFixture, table: pa.Table, mapping: object = MAPPING, *, deletes: tuple[NativeFile, ...] = ()
) -> None:
    path = store.directory / "legacy.parquet"
    pq.write_table(table, path, row_group_size=2)
    store.publish([descriptor(path, len(table))], deletes)
    if mapping is not None:
        meta = store.metadata / f"{store.counter}.metadata.json"
        packet = json.loads(meta.read_text())
        packet["properties"]["schema.name-mapping.default"] = json.dumps(mapping)
        meta.write_text(json.dumps(packet))


@pytest.mark.parametrize("readers", [1, 4])
def test_exact_parent_scopes_preserve_nulls_and_projected_leaves(tmp_path: Path, readers: int) -> None:
    store = NestedFixture(tmp_path, SCHEMA)
    child = pa.struct([("n", pa.int64())])
    publish(
        store,
        pa.table(
            {
                "right": pa.array([{"n": -1}, {"n": -2}, None], type=child),
                "old.left": pa.array([None, {"n": 2}, {"n": None}], type=child),
            }
        ),
    )
    with Session(parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        frame = session.read.iceberg(TABLE)
        assert frame.collect() == [
            {"left": None, "right": {"number": -1}},
            {"left": {"number": 2}, "right": {"number": -2}},
            {"left": {"number": None}, "right": None},
        ]
        query = frame.select(F.col("left").getField("number").alias("n"))
        assert query.collect() == [{"n": None}, {"n": 2}, {"n": None}]
        assert query.profile()["parquetColumnChunksRead"] == 2


@pytest.mark.parametrize("child_ids", [True, False])
def test_explicit_parent_ids_override_aliases_even_for_missing_child_ids(tmp_path: Path, child_ids: bool) -> None:
    store = NestedFixture(tmp_path, SCHEMA)

    # Both physical names now refer to the opposite parent in the mapping.
    # The physical ID selects the correct child scope, including for old files.
    def physical(name: str, number: int) -> pa.Field:
        child = field("n", pa.int64(), number + 1) if child_ids else pa.field("n", pa.int64())
        return field(name, pa.struct([child]), number)

    schema = pa.schema([physical("right", 1), physical("left", 3)])
    publish(store, pa.Table.from_pylist([{"right": {"n": 9}, "left": {"n": 11}}], schema=schema))
    with Session() as session:
        session.register_catalog("local", store.catalog)
        assert session.read.iceberg(TABLE).collect() == [{"left": {"number": 9}, "right": {"number": 11}}]


@pytest.mark.parametrize("bad", ["absent", "duplicate"])
def test_no_name_guessing_or_alias_collisions(tmp_path: Path, bad: str) -> None:
    store = NestedFixture(tmp_path, SCHEMA)
    source = {"old.left": [{"n": 7}], "right": [{"n": 8}]}
    if bad == "duplicate":
        source["left"] = [{"n": 99}]
    publish(store, pa.table(source), None if bad == "absent" else MAPPING)
    with Session() as session:
        session.register_catalog("local", store.catalog)
        with pytest.raises(QueryError, match="field ID|name mapping|mapped"):
            session.read.iceberg(TABLE).select("left").collect()


@pytest.mark.parametrize(
    ("bad", "expected"),
    [
        ("case", {"left": None, "right": {"number": 8}}),
        ("wrong_parent", {"left": {"number": None}, "right": {"number": 8}}),
        ("unselected", {"left": {"number": 7}, "right": None}),
    ],
)
def test_unmapped_legacy_columns_are_ignored(tmp_path: Path, bad: str, expected: dict[str, object]) -> None:
    # Iceberg ignores physical columns the name mapping does not cover and reads
    # the missing fields as null. Names match exactly, so nothing is guessed.
    store = NestedFixture(tmp_path, SCHEMA)
    mapping = json.loads(json.dumps(MAPPING))
    source = {"old.left": [{"n": 7}], "right": [{"n": 8}]}
    if bad == "case":
        source["OLD.LEFT"] = source.pop("old.left")
    elif bad == "wrong_parent":
        mapping[0]["fields"][0]["names"] = ["other"]
    else:
        source["unknown"] = source.pop("right")
    publish(store, pa.table(source), mapping)
    with Session() as session:
        session.register_catalog("local", store.catalog)
        assert session.read.iceberg(TABLE).collect() == [expected]


def test_projected_legacy_rows_keep_hidden_equality_key(tmp_path: Path) -> None:
    store = NestedFixture(tmp_path, pa.schema([("key", pa.int64()), ("label", pa.string())]))
    mapping = [{"field-id": 1, "names": ["legacy_id"]}, {"field-id": 2, "names": ["legacy_name"]}]
    data = pa.table({"legacy_name": ["keep", "delete", "keep too"], "legacy_id": [12, 13, 14]})
    path = store.directory / "delete.parquet"
    pq.write_table(pa.Table.from_arrays([[13]], schema=pa.schema([field("id", pa.int64(), 1)])), path)
    equality = descriptor(path, 1, content=2, sequence=3)
    equality.equality_ids = [1]
    publish(store, data, mapping, deletes=(equality,))
    with Session(parquet_parallelism=4) as session:
        session.register_catalog("local", store.catalog)
        frame = session.read.iceberg(TABLE).select("label")
        assert frame.collect() == [{"label": "keep"}, {"label": "keep too"}]
