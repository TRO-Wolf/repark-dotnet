"""Native and Spark façade whole-struct projections from synthetic Iceberg v2 Parquet."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Literal
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _native_delete_fixture import NativeDeleteFixture, descriptor
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.dataframe import DataFrame
from repark_dotnet.iceberg import Catalog, IcebergConflict
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as SF
from repark_dotnet.spark.sql.dataframe import DataFrame as SparkDataFrame

TABLE = "local.lab.events"
NAME = "lab.events"
SCHEMA = pa.schema(
    [
        ("details", pa.struct([("id", pa.int64()), ("title", pa.string())])),
        ("tags", pa.list_(pa.string())),
        ("id", pa.int64()),
        ("label", pa.string()),
        ("metrics", pa.map_(pa.string(), pa.int64())),
    ]
)


def field(name: str, dtype: pa.DataType, number: int, *, required: bool = False) -> pa.Field:
    return pa.field(name, dtype, nullable=not required, metadata={"PARQUET:field_id": str(number)})


class NestedFixture(NativeDeleteFixture):
    def __init__(self, root: Path, schema: pa.Schema = SCHEMA) -> None:
        super().__init__(root, "lab", "events", schema)
        # Capture the empty table's definition before publishing a test snapshot.
        (initial,) = root.rglob("*.metadata.json")
        metadata = json.loads(initial.read_text())
        self.definition = metadata["schemas"][0]
        self.highest_id = metadata["last-column-id"]

    def table_schema(self) -> tuple[dict[str, object], int]:
        return self.definition, self.highest_id

    def seed(self, *, delete: bool = False, child_id: int = 2) -> None:
        # The physical names and order differ from the logical schema. One child
        # has the same name as a root field, and its values are deliberately wrong for that root.
        physical = pa.schema(
            [
                field("old_tags", pa.list_(field("element", pa.string(), 5)), 4),
                field(
                    "old_details",
                    pa.struct([field("old_title", pa.string(), 3), field("old_id", pa.int64(), child_id)]),
                    1,
                ),
                field("old_label", pa.string(), 7),
                field(
                    "metrics", pa.map_(field("key", pa.string(), 9, required=True), field("value", pa.int64(), 10)), 8
                ),
                field("event_number", pa.int64(), 6),
            ]
        )
        values = pa.Table.from_pylist(
            [
                {
                    "old_tags": ["a", None] if i % 2 else [],
                    "old_details": None
                    if i % 4 == 0
                    else {"old_id": None, "old_title": None}
                    if i % 4 == 1
                    else {"old_id": 100 + i, "old_title": "other"},
                    "old_label": f"row-{i}",
                    "metrics": [("x", i)] if i % 2 else None,
                    "event_number": i,
                }
                for i in range(12)
            ],
            schema=physical,
        )
        path = self.directory / "events.parquet"
        pq.write_table(values, path, row_group_size=3)
        deletes = []
        if delete:
            keys = self.directory / "delete.parquet"
            pq.write_table(pa.Table.from_arrays([[5, 9]], schema=pa.schema([field("old_key", pa.int64(), 6)])), keys)
            equality = descriptor(keys, 2, content=2, sequence=3)
            equality.equality_ids = [6]
            deletes.append(equality)
        self.publish([descriptor(path, len(values))], deletes)


def test_create_empty_nested_schema_ids_replay_and_conflict(tmp_path: Path) -> None:
    catalog = Catalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    operation = uuid4()
    receipt = catalog.create_table(NAME, schema=SCHEMA, commit_id=operation)
    assert receipt.rows == 0 and receipt.snapshot_id is None and receipt.status == "committed"
    assert catalog.create_table(NAME, schema=SCHEMA, commit_id=operation).status == "replayed"
    changed = SCHEMA.set(0, pa.field("details", pa.struct([("id", pa.int64()), ("renamed", pa.string())])))
    with pytest.raises(IcebergConflict):
        catalog.create_table(NAME, schema=changed, commit_id=operation)
    assert catalog.snapshots(NAME) == () and catalog.inspect(NAME)["snapshot_id"] is None
    assert not list(tmp_path.rglob("*.parquet"))
    (initial,) = tmp_path.rglob("*.metadata.json")
    metadata = json.loads(initial.read_text())
    assert metadata["last-column-id"] == 10
    fields = metadata["schemas"][0]["fields"]
    assert [f["id"] for f in fields] == [1, 4, 6, 7, 8]
    assert [child["id"] for child in fields[0]["type"]["fields"]] == [2, 3]
    assert fields[1]["type"]["element-id"] == 5
    assert fields[4]["type"] == {
        "type": "map",
        "key-id": 9,
        "key": "string",
        "value-id": 10,
        "value-required": False,
        "value": "long",
    }
    with pytest.raises(PermissionError):
        Catalog.local(tmp_path).create_table("lab.denied", schema=SCHEMA)
    with pytest.raises(QueryError):
        catalog.create_table(
            "lab.invalid", schema=pa.schema([("bad", pa.struct([("x", pa.string()), ("x", pa.int64())]))])
        )
    assert not catalog.table_exists("lab.invalid")


@pytest.mark.parametrize("delete", [False, True])
def test_nested_siblings_project_by_id_through_native_and_spark(tmp_path: Path, delete: bool) -> None:
    store = NestedFixture(tmp_path)
    store.seed(delete=delete)
    expected = [i for i in range(4, 12) if not delete or i not in (5, 9)]
    with Session(batch_size=2, parquet_parallelism=4) as session:
        session.register_catalog("local", store.catalog)
        plan = session.read.plan_iceberg(TABLE, columns=["label"], predicate=F.col("id") >= 4)
        assert plan.output_columns == ("label",) and plan.record_count == 12
        rows = session.read.iceberg(TABLE, columns=["label"], predicate=F.col("id") >= 4).toArrow()
        assert rows.to_pydict() == {"label": [f"row-{i}" for i in expected]}
        payload = session.read.iceberg(TABLE, columns=["tags", "metrics"], predicate=F.col("id") >= 4)
        actual = payload.toArrow()
        actual.validate(full=True)
        assert actual.to_pydict() == {
            "tags": [["a", None] if i % 2 else [] for i in expected],
            "metrics": [[("x", i)] if i % 2 else None for i in expected],
        }
        assert payload.profile()["parquetColumnChunksRead"] == 16
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        data = spark.table(TABLE).select("label", "id").orderBy("id").toArrow()
        ids = [i for i in range(12) if not delete or i not in (5, 9)]
        assert data.to_pydict() == {"label": [f"row-{i}" for i in ids], "id": ids}


def test_nested_child_cannot_shadow_a_root_id(tmp_path: Path) -> None:
    store = NestedFixture(tmp_path)
    store.seed(child_id=6)
    with Session() as session, pytest.raises(QueryError):
        session.register_catalog("local", store.catalog)
        session.read.iceberg(TABLE, columns=["id"]).toArrow()


def expected_details(i: int) -> dict[str, object] | None:
    if i % 4 == 0:
        return None
    return {"id": None, "title": None} if i % 4 == 1 else {"id": 100 + i, "title": "other"}


PRUNING_SCHEMA = pa.schema(
    [
        (
            "details",
            pa.struct(
                [
                    ("nested", pa.struct([("code", pa.int64()), ("caption", pa.string()), ("added", pa.string())])),
                    ("total", pa.int64()),
                    ("added_block", pa.struct([("note", pa.string())])),
                ]
            ),
        ),
        ("id", pa.int64()),
    ]
)


def pruning_details(i: int) -> dict[str, object] | None:
    if i % 4 == 0:
        return None
    nested = (
        None
        if i % 4 == 1
        else {"code": None, "caption": None, "added": None}
        if i % 4 == 2
        else {"code": 100 + i, "caption": f"row-{i}", "added": None}
    )
    return {"nested": nested, "total": i * 10 if i % 4 == 3 else None, "added_block": None}


def seed_pruning(store: NestedFixture, *, delete: bool = False) -> None:
    # Existing files retain old names and child order. The optional leaf 5 and
    # optional struct 7 (with leaf 8) were added after these files were written.
    physical = pa.schema(
        [
            field("old_id", pa.int64(), 9),
            field(
                "old_details",
                pa.struct(
                    [
                        field("old_total", pa.int64(), 6),
                        field(
                            "old_nested",
                            pa.struct([field("old_caption", pa.string(), 4), field("old_code", pa.int64(), 3)]),
                            2,
                        ),
                    ]
                ),
                1,
            ),
        ]
    )
    rows: list[dict[str, object]] = []
    for i in range(12):
        details = pruning_details(i)
        nested = None if details is None else details["nested"]
        assert nested is None or isinstance(nested, dict)
        rows.append(
            {
                "old_id": i,
                "old_details": None
                if details is None
                else {
                    "old_total": details["total"],
                    "old_nested": None
                    if nested is None
                    else {"old_caption": nested["caption"], "old_code": nested["code"]},
                },
            }
        )
    path = store.directory / "projection.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=physical), path, row_group_size=3)
    deletes = []
    if delete:
        keys = store.directory / "hidden-key.parquet"
        pq.write_table(pa.Table.from_arrays([[3, 9]], schema=pa.schema([field("previous_id", pa.int64(), 9)])), keys)
        equality = descriptor(keys, 2, content=2, sequence=3)
        equality.equality_ids = [9]
        deletes.append(equality)
    store.publish([descriptor(path, len(rows))], deletes)


@contextmanager
def pruning_source(
    store: NestedFixture, parallelism: int, api: Literal["native", "spark"]
) -> Iterator[DataFrame | SparkDataFrame]:
    if api == "native":
        with Session(batch_size=2, parquet_parallelism=parallelism) as session:
            session.register_catalog("local", store.catalog)
            yield session.read.iceberg(TABLE, columns=["details"])
    else:
        with SparkSession.builder.create() as spark:
            # The façade has no public execution tuning settings. Exercise its
            # table/select plans under both native reader modes in this fixture.
            spark._session._options.update({"batchSize": 2, "parquetParallelism": parallelism})
            spark.register_catalog("local", store.catalog)
            yield spark.table(TABLE)


def assert_pruned(frame: DataFrame | SparkDataFrame, expected: pa.Table, *, leaves: int) -> None:
    actual = frame.toArrow()
    assert actual.schema == expected.schema
    assert actual.to_pylist() == expected.to_pylist()
    native = frame._frame if isinstance(frame, SparkDataFrame) else frame
    profile = native.profile()
    assert profile["parquetRowGroupsRead"] == 4
    assert profile["parquetColumnChunksRead"] == 4 * leaves


@pytest.mark.parametrize("api", ["native", "spark"])
@pytest.mark.parametrize("parallelism", [1, 4])
@pytest.mark.parametrize("delete", [False, True])
def test_chained_getfield_prunes_repeated_paths_and_keeps_hidden_equality_key(
    tmp_path: Path, api: Literal["native", "spark"], parallelism: int, delete: bool
) -> None:
    store = NestedFixture(tmp_path, PRUNING_SCHEMA)
    seed_pruning(store, delete=delete)
    ids = [i for i in range(12) if not delete or i not in (3, 9)]
    captions = [f"row-{i}" if i % 4 == 3 else None for i in ids]
    expected = pa.table(
        {"caption": captions, "again": captions}, schema=pa.schema([("caption", pa.string()), ("again", pa.string())])
    )
    with pruning_source(store, parallelism, api) as source:
        col = SF.col if api == "spark" else F.col
        caption = col("details").getField("nested").getField("caption")
        projected = source.select(caption.alias("caption"), caption.alias("again"))
        # Repeated paths share a physical chunk. The primitive delete key stays
        # hidden, and neither nested.code nor details.total is read.
        assert_pruned(projected, expected, leaves=1 + int(delete))


@pytest.mark.parametrize("api", ["native", "spark"])
@pytest.mark.parametrize("parallelism", [1, 4])
@pytest.mark.parametrize("delete", [False, True])
def test_stacked_nested_filters_read_only_predicate_and_output_leaves(
    tmp_path: Path, api: Literal["native", "spark"], parallelism: int, delete: bool
) -> None:
    store = NestedFixture(tmp_path, PRUNING_SCHEMA)
    seed_pruning(store, delete=delete)
    ids = [i for i in range(12) if i % 4 != 3 and (not delete or i != 9)]
    expected = pa.table({"caption": [None] * len(ids)}, schema=pa.schema([("caption", pa.string())]))
    with pruning_source(store, parallelism, api) as source:
        col = SF.col if api == "spark" else F.col
        nested = col("details").getField("nested")
        caption = nested.getField("caption")
        projected = (
            source.filter(nested.getField("code").isNull()).filter(caption.isNull()).select(caption.alias("caption"))
        )
        assert_pruned(projected, expected, leaves=2 + int(delete))


@pytest.mark.parametrize("api", ["native", "spark"])
@pytest.mark.parametrize("parallelism", [1, 4])
def test_parent_requests_keep_all_siblings_with_child_projection(
    tmp_path: Path, api: Literal["native", "spark"], parallelism: int
) -> None:
    store = NestedFixture(tmp_path, PRUNING_SCHEMA)
    seed_pruning(store)
    details = [pruning_details(i) for i in range(12)]
    captions = [f"row-{i}" if i % 4 == 3 else None for i in range(12)]
    with pruning_source(store, parallelism, api) as source:
        col = SF.col if api == "spark" else F.col
        nested = col("details").getField("nested")
        caption = nested.getField("caption").alias("caption")
        expected = pa.table(
            {"details": details, "caption": captions},
            schema=pa.schema([PRUNING_SCHEMA.field("details"), ("caption", pa.string())]),
        )
        assert_pruned(source.select("details", caption), expected, leaves=3)
        nested_type = PRUNING_SCHEMA.field("details").type.field("nested").type
        expected_nested = pa.table(
            {"nested": [None if value is None else value["nested"] for value in details], "caption": captions},
            schema=pa.schema([("nested", nested_type), ("caption", pa.string())]),
        )
        assert_pruned(source.select(nested.alias("nested"), caption), expected_nested, leaves=2)


@pytest.mark.parametrize("api", ["native", "spark"])
@pytest.mark.parametrize("parallelism", [1, 4])
def test_missing_optional_projection_reads_one_validity_witness(
    tmp_path: Path, api: Literal["native", "spark"], parallelism: int
) -> None:
    store = NestedFixture(tmp_path, PRUNING_SCHEMA)
    seed_pruning(store)
    expected = pa.table(
        {"added": [None] * 12, "note": [None] * 12},
        schema=pa.schema([("added", pa.string()), ("note", pa.string())]),
    )
    with pruning_source(store, parallelism, api) as source:
        col = SF.col if api == "spark" else F.col
        details = col("details")
        projected = source.select(
            details.getField("nested").getField("added").alias("added"),
            details.getField("added_block").getField("note").alias("note"),
        )
        # Neither requested ID exists in the old file. One surviving leaf
        # supplies row/ancestor validity without reading every sibling.
        assert_pruned(projected, expected, leaves=1)


@pytest.mark.parametrize("parallelism", [1, 4])
@pytest.mark.parametrize("delete", [False, True])
def test_whole_struct_preserves_nulls_with_hidden_filter_and_equality_key(
    tmp_path: Path, parallelism: int, delete: bool
) -> None:
    store = NestedFixture(tmp_path)
    store.seed(delete=delete)
    ids = [i for i in range(4, 12) if not delete or i not in (5, 9)]
    expected = [{"details": expected_details(i)} for i in ids]
    schema = pa.schema([SCHEMA.field("details")])
    with Session(batch_size=2, parquet_parallelism=parallelism) as session:
        session.register_catalog("local", store.catalog)
        plan = session.read.plan_iceberg(TABLE, columns=["details"], predicate=F.col("id") >= 4)
        assert plan.output_columns == ("details",)
        assert plan.delete_files == int(delete)
        native_frame = session.read.iceberg(TABLE, reader="native", columns=["details"], predicate=F.col("id") >= 4)
        actual = native_frame.toArrow()
        assert actual.schema == schema
        assert actual.to_pylist() == expected
        assert native_frame.collect() == expected
        assert native_frame.count() == len(ids)
        null_parents = session.read.iceberg(TABLE, columns=["id"], predicate=F.col("details").isNull()).toArrow()
        assert null_parents.to_pydict() == {"id": [0, 4, 8]}
        # Sorting a primitive key must carry the nested payload and its validity.
        ordered = session.read.iceberg(TABLE, columns=["details", "id"]).orderBy("id").toArrow()
        all_ids = [i for i in range(12) if not delete or i not in (5, 9)]
        assert ordered.to_pylist() == [{"details": expected_details(i), "id": i} for i in all_ids]
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        spark_frame = spark.table(TABLE).filter(SF.col("id") >= 4).select("details", "id").orderBy("id")
        assert spark_frame.schema.simpleString() == "struct<details:struct<id:bigint,title:string>,id:bigint>"
        rows = spark_frame.collect()
        assert [row.asDict(recursive=True) for row in rows] == [{"details": expected_details(i), "id": i} for i in ids]
        assert rows[0].details is None
        present = next(row for row in rows if row.id == 6)
        assert present.details.id == 106 and present.details.title == "other"
        projected = spark_frame.select("details")
        assert projected.toArrow().schema == schema
        assert projected.toArrow().to_pylist() == expected
        null_rows = spark.table(TABLE).filter(SF.col("details").isNull()).select("id").orderBy("id").collect()
        assert [row.id for row in null_rows] == [0, 4, 8]


RECURSIVE_SCHEMA = pa.schema(
    [
        (
            "details",
            pa.struct(
                [
                    (
                        "account",
                        pa.struct(
                            [
                                ("active", pa.bool_()),
                                ("code", pa.int64()),
                                ("ratio", pa.float64()),
                                ("amount", pa.decimal128(10, 2)),
                                ("happened", pa.timestamp("us")),
                                ("day", pa.date32()),
                                ("blob", pa.binary()),
                            ]
                        ),
                    ),
                    ("title", pa.string()),
                    ("added", pa.string()),
                    ("new_block", pa.struct([("note", pa.string())])),
                ]
            ),
        ),
        ("id", pa.int64()),
    ]
)


@pytest.mark.parametrize("parallelism", [1, 4])
def test_recursive_struct_ids_optional_children_and_primitive_promotions(tmp_path: Path, parallelism: int) -> None:
    store = NestedFixture(tmp_path, RECURSIVE_SCHEMA)
    # IDs follow the native create_table depth-first allocation. Names and order
    # deliberately disagree at both levels, and optional IDs 11..13 are absent.
    account_fields = [
        field("old_blob", pa.binary(), 9),
        field("old_day", pa.date32(), 8),
        field("old_happened", pa.timestamp("us"), 7),
        field("old_amount", pa.decimal128(8, 2), 6),
        field("old_ratio", pa.float32(), 5),
        field("old_code", pa.int32(), 4),
        field("old_active", pa.bool_(), 3),
    ]
    physical = pa.schema(
        [
            field("old_id", pa.int64(), 14),
            field(
                "old_details",
                pa.struct([field("old_title", pa.string(), 10), field("old_account", pa.struct(account_fields), 2)]),
                1,
            ),
        ]
    )
    account = {
        "active": True,
        "code": -7,
        "ratio": 1.25,
        "amount": Decimal("-1.25"),
        "happened": datetime(2025, 2, 3, 4, 5, 6, 123456),
        "day": date(2025, 2, 3),
        "blob": b"\x00\xff",
    }
    null_account = dict.fromkeys(account)
    logical_details: list[dict[str, object] | None] = [
        None,
        {"account": None, "title": None, "added": None, "new_block": None},
        {"account": null_account, "title": None, "added": None, "new_block": None},
        {"account": account, "title": "α", "added": None, "new_block": None},
    ]
    physical_rows: list[dict[str, object]] = []
    for i in range(12):
        details = logical_details[i % 4]
        inner = None if details is None else details["account"]
        assert inner is None or isinstance(inner, dict)
        physical_rows.append(
            {
                "old_id": i,
                "old_details": None
                if details is None
                else {
                    "old_title": details["title"],
                    "old_account": None if inner is None else {f"old_{key}": value for key, value in inner.items()},
                },
            }
        )
    files = []
    for number in range(2):
        path = store.directory / f"recursive-{number}.parquet"
        pq.write_table(
            pa.Table.from_pylist(physical_rows[number * 6 : (number + 1) * 6], schema=physical), path, row_group_size=2
        )
        files.append(descriptor(path, 6))
    store.publish(files)
    expected = [{"details": logical_details[i % 4], "id": i} for i in range(12)]
    schema = pa.schema([RECURSIVE_SCHEMA.field("details"), RECURSIVE_SCHEMA.field("id")])
    with Session(batch_size=2, parquet_parallelism=parallelism) as session:
        session.register_catalog("local", store.catalog)
        actual = session.read.iceberg(TABLE, columns=["details", "id"]).orderBy("id").toArrow()
        assert actual.schema == schema
        assert actual.to_pylist() == expected
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        frame = spark.table(TABLE).select("details", "id").orderBy("id")
        assert frame.toArrow().schema == schema
        assert frame.toArrow().to_pylist() == expected
        assert [row.asDict(recursive=True) for row in frame.collect()] == expected
        row = frame.collect()[3]
        assert row.details.account.code == -7
        assert row.details.new_block is None
        child = SF.col("details").getField("account")
        code = child.getField("code")
        projected = frame.select(child.alias("account"), code.alias("code"), child.getField("blob").alias("bytes"))
        assert projected.toArrow().to_pydict() == {
            "account": [None, None, null_account, account] * 3,
            "code": [None, None, None, -7] * 3,
            "bytes": [None, None, None, b"\x00\xff"] * 3,
        }
        assert projected.collect()[3].account.code == -7
        assert frame.filter(code == -7).select("id").toArrow().to_pylist() == [{"id": i} for i in (3, 7, 11)]
        assert frame.filter(child.isNull()).count() == 6
        assert frame.filter(code.isNull()).count() == 9
        with pytest.raises(QueryError, match="Unknown struct field"):
            frame.select(child.getField("missing")).toArrow()
        with pytest.raises(QueryError, match="requires a struct"):
            frame.select(SF.col("id").getField("invalid")).toArrow()


def test_missing_optional_struct_root_is_null(tmp_path: Path) -> None:
    store = NestedFixture(tmp_path)
    path = store.directory / "no-details.parquet"
    pq.write_table(pa.Table.from_arrays([[1, 2, 3]], schema=pa.schema([field("old_id", pa.int64(), 6)])), path)
    store.publish([descriptor(path, 3)])
    schema = pa.schema([SCHEMA.field("details")])
    with Session(batch_size=2) as session:
        session.register_catalog("local", store.catalog)
        actual = session.read.iceberg(TABLE, columns=["details"]).toArrow()
        assert actual.schema == schema
        assert actual.to_pylist() == [{"details": None}] * 3
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        frame = spark.table(TABLE).select("details")
        assert frame.toArrow().schema == schema
        assert [row.asDict(recursive=True) for row in frame.collect()] == [{"details": None}] * 3


@pytest.mark.parametrize("kind", ["missing-id", "duplicate-id", "wrong-leaf-type", "wrong-root-type"])
def test_malformed_struct_field_ids_and_types_fail_closed(tmp_path: Path, kind: str) -> None:
    store = NestedFixture(tmp_path)
    if kind == "wrong-root-type":
        root = field("old_details", pa.int64(), 1)
        value: object = 42
    else:
        child = (
            pa.field("old_id", pa.int64())
            if kind == "missing-id"
            else field("old_id", pa.string() if kind == "wrong-leaf-type" else pa.int64(), 2)
        )
        root = field(
            "old_details", pa.struct([child, field("old_title", pa.string(), 2 if kind == "duplicate-id" else 3)]), 1
        )
        value = {"old_id": "42" if kind == "wrong-leaf-type" else 42, "old_title": "bad"}
    path = store.directory / "malformed.parquet"
    pq.write_table(pa.Table.from_pylist([{"old_details": value}], schema=pa.schema([root])), path)
    store.publish([descriptor(path, 1)])
    with Session() as session:
        session.register_catalog("local", store.catalog)
        with pytest.raises(QueryError):
            session.read.iceberg(TABLE, columns=["details"]).toArrow()


@pytest.mark.parametrize("dtype", [pa.list_(pa.string()), pa.map_(pa.string(), pa.int64())])
def test_empty_table_preserves_collection_child_schema(tmp_path: Path, dtype: pa.DataType) -> None:
    schema = pa.schema([("details", pa.struct([("items", dtype)])), ("id", pa.int64())])
    store = NestedFixture(tmp_path, schema)
    with Session() as session:
        session.register_catalog("local", store.catalog)
        actual = session.read.iceberg(TABLE, columns=["details"]).toArrow()
        assert actual.schema == pa.schema([schema.field("details")])
        assert actual.num_rows == 0


def test_child_id_moved_to_another_parent_fails_closed(tmp_path: Path) -> None:
    store = NestedFixture(tmp_path)
    physical = pa.schema(
        [
            field("old_details", pa.struct([field("old_title", pa.string(), 3)]), 1),
            field("unrelated", pa.struct([field("moved_id", pa.int64(), 2)]), 99),
        ]
    )
    path = store.directory / "reparented.parquet"
    pq.write_table(
        pa.Table.from_pylist([{"old_details": {"old_title": "x"}, "unrelated": {"moved_id": 42}}], schema=physical),
        path,
    )
    store.publish([descriptor(path, 1)])
    with Session() as session:
        session.register_catalog("local", store.catalog)
        with pytest.raises(QueryError):
            session.read.iceberg(TABLE, columns=["details"]).toArrow()


def test_missing_optional_struct_hides_required_descendants(tmp_path: Path) -> None:
    schema = pa.schema(
        [("details", pa.struct([pa.field("required_id", pa.int64(), nullable=False)])), ("id", pa.int64())]
    )
    store = NestedFixture(tmp_path, schema)
    path = store.directory / "missing-parent.parquet"
    pq.write_table(pa.Table.from_arrays([[1, 2]], schema=pa.schema([field("old_id", pa.int64(), 3)])), path)
    store.publish([descriptor(path, 2)])
    expected = [{"details": None}, {"details": None}]
    with Session(batch_size=1) as session:
        session.register_catalog("local", store.catalog)
        actual = session.read.iceberg(TABLE, columns=["details"]).toArrow()
        assert actual.schema == pa.schema([schema.field("details")])
        assert actual.to_pylist() == expected
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        assert [row.asDict(recursive=True) for row in spark.table(TABLE).select("details").collect()] == expected


@pytest.mark.parametrize("missing", [False, True])
def test_present_struct_rejects_missing_or_null_required_child(tmp_path: Path, missing: bool) -> None:
    schema = pa.schema(
        [
            (
                "details",
                pa.struct([pa.field("required_id", pa.int64(), nullable=False), pa.field("title", pa.string())]),
            ),
            ("id", pa.int64()),
        ]
    )
    store = NestedFixture(tmp_path, schema)
    children = [field("old_title", pa.string(), 3)]
    value: dict[str, object] = {"old_title": "present"}
    if not missing:
        children.append(field("old_required_id", pa.int64(), 2))
        value["old_required_id"] = None
    physical = pa.schema([field("old_details", pa.struct(children), 1)])
    path = store.directory / "required-child.parquet"
    pq.write_table(pa.Table.from_pylist([{"old_details": None}, {"old_details": value}], schema=physical), path)
    store.publish([descriptor(path, 2)])
    with Session(batch_size=1) as session:
        session.register_catalog("local", store.catalog)
        with pytest.raises(QueryError):
            session.read.iceberg(TABLE, columns=["details"]).toArrow()


@pytest.mark.parametrize("spill", [False, True])
def test_struct_payload_survives_top_k_and_external_sort(tmp_path: Path, spill: bool) -> None:
    store = NestedFixture(tmp_path / "catalog")
    store.seed()
    scratch = tmp_path / "spill"
    scratch.mkdir()
    with Session(
        batch_size=2,
        parquet_parallelism=4,
        max_state_rows=3 if spill else 12,
        spill_directory=scratch if spill else None,
    ) as session:
        session.register_catalog("local", store.catalog)
        frame = session.read.iceberg(TABLE, columns=["details", "id"])
        sorted_frame = frame.orderBy(F.col("id").desc())
        expected = [{"details": expected_details(i), "id": i} for i in reversed(range(12))]
        assert sorted_frame.limit(3).collect() == expected[:3]
        assert sorted_frame.collect() == expected
        assert sorted_frame.limit(0).toArrow().schema == pa.schema([SCHEMA.field("details"), SCHEMA.field("id")])
        if spill:
            assert sorted_frame.profile()["spillRuns"] > 1
    assert not list(scratch.iterdir())


def test_struct_scalar_and_key_operations_fail_at_binding(tmp_path: Path) -> None:
    store = NestedFixture(tmp_path)
    store.seed()
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        frame = spark.table(TABLE).select("id", "details")
        assert len(frame.orderBy("details").limit(1).collect()) == 1
        assert len(frame.groupBy("details").count().collect()) > 0
        assert len(frame.select("details").distinct().collect()) > 0
        assert len(frame.filter(SF.col("details") == SF.col("details")).collect()) > 0
        assert len(frame.agg(SF.min("details")).collect()) == 1
        cast_rows = frame.select(SF.col("details").cast("string").alias("s")).collect()
        assert len(cast_rows) > 0
        assert any(r.s is not None and r.s.startswith("{") and r.s.endswith("}") for r in cast_rows)
        with pytest.raises(QueryError, match="[Ss]truct|numeric|Cannot cast"):
            frame.agg(SF.sum("details")).collect()
