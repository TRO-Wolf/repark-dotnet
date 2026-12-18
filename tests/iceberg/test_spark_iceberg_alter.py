"""Bounded Spark ALTER TABLE binds native conditional schema evolution packets."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from qengine.iceberg import IcebergConflict, NativeCatalog, SchemaChange, SchemaReceipt
from qengine.iceberg._types import CommitId, TableIdentifier, TableInspection
from qengine.spark.sql import SparkSession

_TABLE = "lab.sales.orders"
_HEAD: TableInspection = {
    "uuid": "c2a116a6-13d6-4f12-9afb-11765ce55bde",
    "snapshot_id": None,
    "schema_id": 7,
    "spec_id": 0,
    "format_version": 2,
    "history": (),
    "refs": {},
}


@dataclass
class _Recorded:
    spark: SparkSession
    packets: list[dict[str, object]] = field(default_factory=list)
    inspections: list[tuple[str, ...]] = field(default_factory=list)


@pytest.fixture
def recorded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Recorded]:
    with SparkSession.builder.create() as spark:
        record = _Recorded(spark)
        spark.register_catalog("lab", NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"]))

        def inspect(self: NativeCatalog, identifier: TableIdentifier) -> TableInspection:
            record.inspections.append(tuple(identifier))
            return _HEAD.copy()

        def evolve(
            self: NativeCatalog,
            identifier: TableIdentifier,
            changes: Iterable[SchemaChange],
            *,
            expected_table_uuid: CommitId,
            expected_snapshot_id: int | None,
            expected_schema_id: int,
            commit_id: CommitId,
        ) -> SchemaReceipt:
            record.packets.append(
                {
                    "identifier": tuple(identifier),
                    "changes": list(changes),
                    "uuid": expected_table_uuid,
                    "snapshot_id": expected_snapshot_id,
                    "schema_id": expected_schema_id,
                    "commit_id": commit_id,
                }
            )
            return SchemaReceipt(str(expected_table_uuid), expected_snapshot_id, str(commit_id), 8, "committed")

        monkeypatch.setattr(NativeCatalog, "inspect", inspect)
        monkeypatch.setattr(NativeCatalog, "evolve_schema", evolve)
        yield record


@pytest.mark.parametrize(
    ("clause", "changes"),
    [
        ("ADD COLUMN extra INT", [{"op": "add", "column": "extra", "type": "int"}]),
        (
            "ADD COLUMNS (a BIGINT, b DECIMAL(20, 3))",
            [{"op": "add", "column": "a", "type": "long"}, {"op": "add", "column": "b", "type": "decimal(20,3)"}],
        ),
        ("ADD COLUMN (payload.extra STRING)", [{"op": "add", "column": "payload.extra", "type": "string"}]),
        (
            "ADD COLUMNS items.element.extra BOOLEAN",
            [{"op": "add", "column": "items.element.extra", "type": "boolean"}],
        ),
        (
            "ADD COLUMN attrs.value.`extra name` BINARY",
            [{"op": "add", "column": "attrs.value.extra name", "type": "binary"}],
        ),
        (
            "RENAME COLUMN `payload`.`old name` TO `new``name`",
            [{"op": "rename", "column": "payload.old name", "to": "new`name"}],
        ),
        ("DROP COLUMN payload.extra", [{"op": "drop", "column": "payload.extra"}]),
        ("ALTER COLUMN items.element.n TYPE LONG", [{"op": "promote", "column": "items.element.n", "type": "long"}]),
        ("ALTER COLUMN payload.n FIRST", [{"op": "move_first", "column": "payload.n"}]),
        (
            "ALTER COLUMN payload.n AFTER tag",
            [{"op": "move_after", "column": "payload.n", "relative_to": "payload.tag"}],
        ),
        (
            "ALTER COLUMN attrs.value.n AFTER attrs.value.tag",
            [{"op": "move_after", "column": "attrs.value.n", "relative_to": "attrs.value.tag"}],
        ),
    ],
)
def test_sql_alter_binds_exact_native_packets(recorded: _Recorded, clause: str, changes: list[SchemaChange]) -> None:
    recorded.spark.sql(f"ALTER TABLE {_TABLE} {clause}")
    packet = recorded.packets[0]
    assert packet["identifier"] == ("sales", "orders")
    assert packet["changes"] == changes
    assert (packet["uuid"], packet["snapshot_id"], packet["schema_id"]) == (_HEAD["uuid"], None, 7)
    assert isinstance(packet["commit_id"], UUID) and packet["commit_id"].version == 4
    assert recorded.inspections == [("sales", "orders")]


@pytest.mark.parametrize(
    ("spelling", "native"),
    [
        ("INTEGER", "int"),
        ("BIGINT", "long"),
        ("FLOAT", "float"),
        ("REAL", "float"),
        ("DOUBLE", "double"),
        ("BOOL", "boolean"),
        ("STRING", "string"),
        ("BINARY", "binary"),
        ("DATE", "date"),
        ("TIMESTAMP", "timestamptz"),
        ("TIMESTAMP_LTZ", "timestamptz"),
        ("TIMESTAMP_NTZ", "timestamp"),
        ("DECIMAL", "decimal(10,0)"),
        ("DEC(12)", "decimal(12,0)"),
        ("NUMERIC(38, 6)", "decimal(38,6)"),
    ],
)
def test_spark_primitive_type_spellings(recorded: _Recorded, spelling: str, native: str) -> None:
    recorded.spark.sql(f"ALTER TABLE {_TABLE} ADD COLUMN extra {spelling}")
    assert recorded.packets[0]["changes"] == [{"op": "add", "column": "extra", "type": native}]


def test_comments_quoted_segments_fresh_commits_and_empty_eager_result(recorded: _Recorded) -> None:
    for _ in range(2):
        result = recorded.spark.sql(
            "-- ALTER TABLE ignored\r\naLtEr /* table */ TABLE `lab`.`sales`.`orders` "
            "ADD COLUMN `payload`.`semi; -- /* name */` INT; /* tail */"
        )
        assert result.columns == [] and result.collect() == [] and result.count() == 0
    assert recorded.packets[0]["changes"] == [{"op": "add", "column": "payload.semi; -- /* name */", "type": "int"}]
    assert recorded.packets[0]["commit_id"] != recorded.packets[1]["commit_id"]


@pytest.mark.parametrize(
    "clause",
    [
        "ADD COLUMN x INT trailing",
        "ADD COLUMN x INT FIRST",
        "ADD COLUMN x INT AFTER id",
        "ADD COLUMN x INT NOT NULL",
        "ADD COLUMN x INT COMMENT 'text'",
        "ADD COLUMN x INT DEFAULT 0",
        "ADD COLUMN IF NOT EXISTS x INT",
        "ADD COLUMN x INT, y STRING",
        "ADD COLUMNS ()",
        "ADD COLUMNS (x INT,)",
        "ADD COLUMNS (x INT) extra",
        "ADD COLUMN x STRUCT<a:INT>",
        "ADD COLUMN x ARRAY<INT>",
        "ADD COLUMN x MAP<STRING,INT>",
        "ADD COLUMN x VARCHAR(20)",
        "ADD COLUMN x TINYINT",
        "ADD COLUMN x SMALLINT",
        "ADD COLUMN x INTERVAL",
        "ADD COLUMN x UUID",
        "ADD COLUMN x DOUBLE PRECISION",
        "ADD COLUMN x DECIMAL(39,0)",
        "ADD COLUMN x DECIMAL(2,3)",
        "ADD COLUMN x DECIMAL(-1,0)",
        "ADD COLUMN x DECIMAL(10.0,2)",
        "ADD COLUMN x DECIMAL(1e1,2)",
        "ADD COLUMN x DECIMAL(10BD,2)",
        "ADD COLUMN x DECIMAL(10,2,0)",
        "ADD COLUMN x DECIMAL()",
        "ADD COLUMN `payload.extra` INT",
        "ADD COLUMN payload.`` INT",
        "RENAME COLUMN payload.x TO payload.y",
        "RENAME COLUMN payload.x TO `literal.dot`",
        "RENAME COLUMN payload.x TO y extra",
        "DROP COLUMN x, y",
        "DROP COLUMNS (x, y)",
        "DROP COLUMN IF EXISTS x",
        "DROP COLUMN x CASCADE",
        "ALTER COLUMN x TYPE INT FIRST",
        "ALTER COLUMN x TYPE INT AFTER id",
        "ALTER COLUMN x TYPE INT USING x",
        "ALTER COLUMN x SET NOT NULL",
        "ALTER COLUMN x DROP NOT NULL",
        "ALTER COLUMN x COMMENT 'text'",
        "ALTER COLUMN x FIRST extra",
        "ALTER COLUMN x AFTER id extra",
        "ALTER COLUMN payload.x AFTER attrs.value.y",
        "ALTER COLUMN payload.x AFTER `payload.y`",
        "REPLACE COLUMNS (x INT)",
        "RENAME TO lab.sales.other",
        "SET TBLPROPERTIES ('x'='y')",
        "ADD COLUMN x INT; ALTER TABLE lab.sales.orders DROP COLUMN id",
        "ADD COLUMN x INT;;",
        "ADD COLUMN x INT /* unterminated",
        "ADD COLUMN x INT /* nested /* comment */ */",
        "ADD COLUMN x INT @",
        "ADD COLUMN `unterminated INT",
    ],
)
def test_unsupported_alter_fails_before_catalog_inspection(recorded: _Recorded, clause: str) -> None:
    with pytest.raises((ValueError, NotImplementedError)):
        recorded.spark.sql(f"ALTER TABLE {_TABLE} {clause}")
    assert recorded.inspections == [] and recorded.packets == []


def test_alter_requires_registered_local_authorized_catalog(recorded: _Recorded, tmp_path: Path) -> None:
    spark = recorded.spark
    spark.range(1).createOrReplaceTempView("temporary")
    spark.register_catalog("readonly", NativeCatalog.local(tmp_path, name="readonly"))
    spark.register_catalog(
        "remote", NativeCatalog(tmp_path, "remote", write_namespaces=frozenset({"sales"}), _remote_json="{}")
    )
    for target in ("temporary", "sales.orders", "unknown.sales.orders", "`lab.sales.orders`"):
        with pytest.raises(ValueError):
            spark.sql(f"ALTER TABLE {target} ADD COLUMN x INT")
    with pytest.raises(PermissionError):
        spark.sql("ALTER TABLE readonly.sales.orders ADD COLUMN x INT")
    with pytest.raises(PermissionError):
        spark.sql("ALTER TABLE lab.other.orders ADD COLUMN x INT")
    with pytest.raises(NotImplementedError, match="local"):
        spark.sql("ALTER TABLE remote.sales.orders ADD COLUMN x INT")
    assert recorded.inspections == [] and recorded.packets == []


def test_temporary_view_cannot_shadow_an_alter_target(recorded: _Recorded) -> None:
    recorded.spark.range(1).createOrReplaceTempView(_TABLE)
    with pytest.raises(NotImplementedError, match="temporary view"):
        recorded.spark.sql(f"ALTER TABLE {_TABLE} ADD COLUMN x INT")
    assert recorded.inspections == [] and recorded.packets == []


@pytest.fixture
def mounted(tmp_path: Path) -> Iterator[tuple[SparkSession, NativeCatalog]]:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    child = pa.struct([pa.field("n", pa.int32()), pa.field("tag", pa.string())])
    schema = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("payload", child),
            pa.field("items", pa.list_(child)),
            pa.field("attrs", pa.map_(pa.string(), child)),
        ]
    )
    table = pa.Table.from_pylist(
        [
            {
                "id": 1,
                "payload": {"n": 2, "tag": "p"},
                "items": [{"n": 3, "tag": "i"}],
                "attrs": [("k", {"n": 4, "tag": "m"})],
            }
        ],
        schema=schema,
    )
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame(table).writeTo(_TABLE).create()
        yield spark, catalog


def test_native_alter_keeps_data_files_snapshot_and_pinned_read(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    original = pinned.toArrow()
    before = catalog.inspect("sales.orders")
    files = catalog.files("sales.orders")
    for clause in (
        "ADD COLUMNS (extra STRING, amount DECIMAL(10,2))",
        "RENAME COLUMN extra TO label",
        "ALTER COLUMN id TYPE BIGINT",
        "ALTER COLUMN label FIRST",
        "ALTER COLUMN amount AFTER label",
        "DROP COLUMN label",
    ):
        assert spark.sql(f"ALTER TABLE {_TABLE} {clause}").collect() == []
    after = catalog.inspect("sales.orders")
    assert (after["uuid"], after["snapshot_id"], after["history"]) == (
        before["uuid"],
        before["snapshot_id"],
        before["history"],
    )
    assert after["schema_id"] == before["schema_id"] + 6
    assert catalog.files("sales.orders") == files
    current = spark.table(_TABLE).toArrow()
    assert current.schema.names == ["amount", "id", "payload", "items", "attrs"]
    assert current.column("id").type == pa.int64() and current.column("amount").to_pylist() == [None]
    assert pinned.toArrow().equals(original)


def test_native_nested_paths_add_rename_promote_reorder_and_drop(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    for clause in (
        "ADD COLUMN payload.extra STRING",
        "ADD COLUMN items.element.extra STRING",
        "RENAME COLUMN items.element.n TO quantity",
        "ALTER COLUMN items.element.quantity TYPE BIGINT",
        "ALTER COLUMN items.element.quantity AFTER tag",
        "ALTER COLUMN attrs.value.n TYPE BIGINT",
        "ALTER COLUMN attrs.value.tag FIRST",
        "DROP COLUMN payload.tag",
    ):
        spark.sql(f"ALTER TABLE {_TABLE} {clause}")
    row = spark.table(_TABLE).toArrow().to_pylist()[0]
    assert row["payload"] == {"n": 2, "extra": None}
    assert row["items"] == [{"tag": "i", "quantity": 3, "extra": None}]
    assert row["attrs"] == [("k", {"tag": "m", "n": 4})]
    assert catalog.inspect("sales.orders")["schema_id"] == 8


def test_native_collection_primitive_promotions(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    table = pa.Table.from_pylist(
        [{"ids": [1, None], "counts": [("k", 2)]}],
        schema=pa.schema([pa.field("ids", pa.list_(pa.int32())), pa.field("counts", pa.map_(pa.string(), pa.int32()))]),
    )
    target = "lab.sales.collections"
    spark.createDataFrame(table).writeTo(target).create()
    before = catalog.inspect("sales.collections")
    spark.sql(f"ALTER TABLE {target} ALTER COLUMN ids.element TYPE BIGINT")
    spark.sql(f"ALTER TABLE {target} ALTER COLUMN counts.value TYPE BIGINT")
    current = spark.table(target).toArrow()
    assert current.to_pylist() == table.to_pylist()
    assert current.column("ids").type.value_type == pa.int64()
    assert current.column("counts").type.item_type == pa.int64()
    after = catalog.inspect("sales.collections")
    assert after["snapshot_id"] == before["snapshot_id"] and after["schema_id"] == 2


@pytest.mark.parametrize(
    "clause",
    [
        "ALTER COLUMN attrs.key TYPE BIGINT",
        "DROP COLUMN attrs.key",
        "RENAME COLUMN attrs.key TO new_key",
        "DROP COLUMN items.element",
        "ADD COLUMN items.extra STRING",
        "ALTER COLUMN id TYPE INT",
        "ALTER COLUMN payload.n TYPE STRING",
        "RENAME COLUMN payload.n TO tag",
        "ADD COLUMNS (valid STRING, payload.n STRING)",
    ],
)
def test_native_invalid_changes_are_atomic(mounted: tuple[SparkSession, NativeCatalog], clause: str) -> None:
    spark, catalog = mounted
    if clause == "ALTER COLUMN id TYPE INT":
        spark.sql(f"ALTER TABLE {_TABLE} ALTER COLUMN id TYPE BIGINT")
    before = catalog.inspect("sales.orders")
    metadata = set(catalog.root.rglob("*.metadata.json"))
    with pytest.raises(ValueError):
        spark.sql(f"ALTER TABLE {_TABLE} {clause}")
    assert catalog.inspect("sales.orders") == before
    assert set(catalog.root.rglob("*.metadata.json")) == metadata


def test_native_stale_bound_alter_conflicts(
    mounted: tuple[SparkSession, NativeCatalog], monkeypatch: pytest.MonkeyPatch
) -> None:
    spark, catalog = mounted
    original = NativeCatalog.evolve_schema

    def race(
        self: NativeCatalog,
        identifier: TableIdentifier,
        changes: Iterable[SchemaChange],
        *,
        expected_table_uuid: CommitId,
        expected_snapshot_id: int | None,
        expected_schema_id: int,
        commit_id: CommitId,
    ) -> SchemaReceipt:
        original(
            self,
            identifier,
            [{"op": "add", "column": "concurrent", "type": "string"}],
            expected_table_uuid=expected_table_uuid,
            expected_snapshot_id=expected_snapshot_id,
            expected_schema_id=expected_schema_id,
            commit_id=uuid4(),
        )
        return original(
            self,
            identifier,
            changes,
            expected_table_uuid=expected_table_uuid,
            expected_snapshot_id=expected_snapshot_id,
            expected_schema_id=expected_schema_id,
            commit_id=commit_id,
        )

    monkeypatch.setattr(NativeCatalog, "evolve_schema", race)
    with pytest.raises(IcebergConflict):
        spark.sql(f"ALTER TABLE {_TABLE} ADD COLUMN requested STRING")
    assert spark.table(_TABLE).columns == ["id", "payload", "items", "attrs", "concurrent"]
    assert catalog.inspect("sales.orders")["schema_id"] == 1
