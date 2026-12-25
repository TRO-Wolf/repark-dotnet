"""Read independent Parquet collections through the native Iceberg and Spark APIs."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _native_delete_fixture import descriptor
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import SparkSession
from test_nested_projection import TABLE, NestedFixture, field

ITEM = pa.struct([("code", pa.int64()), ("labels", pa.list_(pa.string())), ("added", pa.string())])
VALUE = pa.struct([("name", pa.string()), ("scores", pa.list_(pa.int64()))])
SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("items", pa.list_(ITEM)),
        ("lookup", pa.map_(pa.string(), VALUE)),
        ("buckets", pa.list_(pa.map_(pa.string(), pa.int64()))),
        ("added_map", pa.map_(pa.string(), pa.int64())),
    ]
)


def physical_schema() -> pa.Schema:
    # Keep IDs stable but reorder roots, map value fields and list element fields.
    item = pa.struct([field("tags", pa.list_(field("element", pa.string(), 6)), 5), field("number", pa.int32(), 4)])
    value = pa.struct(
        [field("values", pa.list_(field("element", pa.int32(), 13)), 12), field("old_name", pa.string(), 11)]
    )
    lookup = pa.map_(field("key", pa.string(), 9, required=True), field("value", value, 10))
    bucket = pa.map_(field("key", pa.string(), 16, required=True), field("value", pa.int32(), 17))
    return pa.schema(
        [
            field("old_lookup", lookup, 8),
            field("old_items", pa.list_(field("element", item, 3)), 2),
            field("number", pa.int64(), 1),
            field("old_buckets", pa.list_(field("element", bucket, 15)), 14),
        ]
    )


def row(i: int, *, physical: bool = False) -> dict[str, object]:
    data: dict[str, object] = {"number" if physical else "id": i}
    if not physical:
        data["added_map"] = None
    for name in ("items", "lookup", "buckets"):
        data["old_" + name if physical else name] = None if i % 5 == 0 else []
    if i % 5 < 2:
        return data
    labels = None if i % 5 == 2 else [] if i % 5 == 3 else ["α", None, str(i)]
    scores = [i, None, i + 1] if i % 5 == 2 else [] if i % 5 == 3 else None
    item = {"tags": labels, "number": i} if physical else {"code": i, "labels": labels, "added": None}
    value = {"values": scores, "old_name": str(i)} if physical else {"name": str(i), "scores": scores}
    data["old_items" if physical else "items"] = [None, item, item] if i % 2 else [item]
    data["old_lookup" if physical else "lookup"] = [("z", None), ("a", value)]
    data["old_buckets" if physical else "buckets"] = [None, [], [("x", i), ("y", None)]]
    return data


def seed(root: Path) -> NestedFixture:
    store = NestedFixture(root, SCHEMA)
    files = []
    for part in (0, 1):
        path = store.directory / f"nested-{part}.parquet"
        rows = [row(i, physical=True) for i in range(part * 12, (part + 1) * 12)]
        pq.write_table(pa.Table.from_pylist(rows, schema=physical_schema()), path, row_group_size=4)
        files.append(descriptor(path, len(rows)))
    store.publish(files)
    return store


@pytest.mark.parametrize("readers", [1, 4])
@pytest.mark.parametrize("batch", [1, 3, 16])
def test_nested_collection_ids_offsets_and_promotions(tmp_path: Path, readers: int, batch: int) -> None:
    store = seed(tmp_path)
    expected = pa.Table.from_pylist([row(i) for i in range(24)], schema=SCHEMA)
    with Session(batch_size=batch, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        actual = source.toArrow()
        actual.validate(full=True)
        assert actual.schema == SCHEMA
        assert actual.to_pylist() == expected.to_pylist()
        assert actual.equals(expected)
        assert source.limit(0).toArrow().schema == SCHEMA
        for name, leaves in (("items", 2), ("lookup", 3), ("buckets", 2)):
            selected = source.select(name)
            assert selected.toArrow().equals(expected.select([name]))
            assert selected.profile()["parquetColumnChunksRead"] == 6 * leaves


def test_collection_payload_survives_filtered_spill_and_top_k(tmp_path: Path) -> None:
    store = seed(tmp_path / "catalog")
    scratch = tmp_path / "spill"
    scratch.mkdir()
    with Session(batch_size=3, max_state_rows=4, spill_directory=scratch, parquet_parallelism=4) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE).filter(~F.col("id").isin(1, 4, 7, 10, 13, 16, 19, 22))
        ordered = source.orderBy(F.col("id").desc())
        expected = [row(i) for i in reversed(range(24)) if i % 3 != 1]
        assert ordered.limit(3).collect() == expected[:3]
        assert ordered.collect() == expected
        assert ordered.profile()["spillRuns"] > 1
    assert not list(scratch.iterdir())


def test_nested_spark_collection_rows_and_arrow_map_order(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        frame = spark.table(TABLE)
        reference = pa.Table.from_pylist([row(i) for i in range(24)], schema=SCHEMA)
        assert frame.toArrow().equals(reference)
        rows = frame.collect()
        assert [r.asDict(recursive=True) for r in rows] == reference.to_pylist(maps_as_pydicts="strict")
        assert rows[3]["items"][1].code == 3
        assert rows[2].lookup["a"].scores == [2, None, 3]
        assert rows[3].buckets == [None, {}, {"x": 3, "y": None}]


@pytest.mark.parametrize("name", ["items", "lookup"])
def test_collection_keys_and_scalar_operands_fail_at_binding(tmp_path: Path, name: str) -> None:
    store = seed(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        frame = spark.table(TABLE)
        for execute in (
            lambda: frame.orderBy(name).collect(),
            lambda: frame.groupBy(name).count().collect(),
            lambda: frame.select(name).distinct().collect(),
            lambda: frame.filter(frame[name] == frame[name]).collect(),
        ):
            with pytest.raises(QueryError):
                execute()


@pytest.mark.parametrize("fault", ["element-id", "value-id", "swapped-map-ids", "nullable-element", "nullable-value"])
def test_invalid_collection_identity_or_nullability_is_rejected(tmp_path: Path, fault: str) -> None:
    required = fault == "nullable-element"
    items = pa.list_(pa.field("element", pa.int64(), nullable=not required))
    lookup = pa.map_(pa.string(), pa.field("value", pa.int64(), nullable=fault != "nullable-value"))
    store = NestedFixture(tmp_path, pa.schema([("items", items), ("lookup", lookup)]))
    old_items = pa.list_(field("element", pa.int64(), 99 if fault == "element-id" else 2))
    key, value = (5, 4) if fault == "swapped-map-ids" else (4, 99 if fault == "value-id" else 5)
    old_lookup = pa.map_(field("key", pa.string(), key, required=True), field("value", pa.int64(), value))
    schema = pa.schema([field("items", old_items, 1), field("lookup", old_lookup, 3)])
    path = store.directory / "invalid.parquet"
    pq.write_table(pa.Table.from_pylist([{"items": [None], "lookup": [("x", None)]}], schema=schema), path)
    store.publish([descriptor(path, 1)])
    with Session() as session:
        session.register_catalog("local", store.catalog)
        with pytest.raises(QueryError):
            session.read.iceberg(TABLE).toArrow()


def test_nested_writer_copies_evolved_projection_and_replays_append(tmp_path: Path) -> None:
    store = seed(tmp_path)
    before = store.catalog.inspect("lab.events")["snapshot_id"]
    expected = pa.Table.from_pylist([row(i) for i in range(24)], schema=SCHEMA)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        source = spark.table(TABLE)
        source.writeTo("local.lab.copy").using("iceberg").create()
        pin = store.catalog.inspect("lab.copy")["snapshot_id"]
        assert pin is not None
        assert spark.table("local.lab.copy").orderBy("id").toArrow().equals(expected)
        commit = str(uuid4())
        for _ in range(2):
            source.writeTo("local.lab.copy").option("repark.commit-id", commit).append()
        assert len(store.catalog.snapshots("lab.copy")) == 2
        assert spark.table("local.lab.copy").count() == 48
        original = spark.read.option("snapshot-id", str(pin)).table("local.lab.copy")
        assert original.orderBy("id").toArrow().equals(expected)
        assert store.catalog.inspect("lab.events")["snapshot_id"] == before
