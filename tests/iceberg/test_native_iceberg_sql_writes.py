"""Local Spark SQL writes use native SELECT plans and atomic Iceberg publication."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from qengine import QueryError
from qengine.iceberg import IcebergConflict, NativeCatalog
from qengine.iceberg._types import SnapshotInspection, TableIdentifier
from qengine.spark.sql import SparkSession

_TABLE = "lab.sales.orders"


@pytest.fixture
def mounted(tmp_path: Path) -> Iterator[tuple[SparkSession, NativeCatalog]]:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1, "one"), (2, "two")], ["id", "value"]).createOrReplaceTempView("source")
        yield spark, catalog


def test_ctas_insert_positional_columns_and_eager_result(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    result = spark.sql(f"CREATE TABLE {_TABLE} USING iceberg AS SELECT id, value FROM source")
    assert result.columns == [] and result.collect() == [] and result.count() == 0
    before = spark.table(_TABLE)
    assert before.count() == 2
    assert len(catalog.inspect("sales.orders")["history"]) == 1

    # SQL INSERT follows SELECT position even when its aliases match the other
    # target fields. WriterV2's name binding must not leak into this SQL surface.
    spark.createDataFrame([(3, "three")], ["value", "id"]).createOrReplaceTempView("incoming")
    result = spark.sql(f"INSERT INTO TABLE {_TABLE} SELECT value, id FROM incoming")
    assert result.collect() == [] and result.count() == 0
    spark.sql(f"INSERT INTO {_TABLE} (value, id) SELECT id, value FROM incoming")
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == [
        (1, "one"),
        (2, "two"),
        (3, "three"),
        (3, "three"),
    ]
    assert before.count() == 2
    assert len(catalog.inspect("sales.orders")["history"]) == 3
    with pytest.raises(IcebergConflict):
        spark.sql(f"CREATE TABLE {_TABLE} USING iceberg AS SELECT id, value FROM source")
    assert len(catalog.inspect("sales.orders")["history"]) == 3


def test_insert_overwrite_is_one_snapshot_with_pinned_self_read(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.sql(f"CREATE TABLE {_TABLE} USING iceberg AS SELECT * FROM source")
    pinned = spark.table(_TABLE)
    result = spark.sql(f"INSERT OVERWRITE TABLE {_TABLE} SELECT id + 10 AS value, value AS id FROM {_TABLE}")
    assert result.collect() == []
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == [(11, "one"), (12, "two")]
    assert [tuple(row) for row in pinned.orderBy("id").collect()] == [(1, "one"), (2, "two")]
    assert len(catalog.inspect("sales.orders")["history"]) == 2


def test_column_list_omitted_nullable_fields_and_validation(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("value", pa.string())])
    spark.createDataFrame([(1, "one")], schema).writeTo(_TABLE).create()
    spark.sql(f"INSERT INTO {_TABLE} (id) SELECT id FROM source")
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id", "value").collect()] == [
        (1, None),
        (1, "one"),
        (2, None),
    ]
    before = catalog.inspect("sales.orders")
    for query in (
        f"INSERT INTO {_TABLE} SELECT id FROM source",
        f"INSERT INTO {_TABLE} (id) SELECT id, value FROM source",
        f"INSERT INTO {_TABLE} (id, id) SELECT id, id FROM source",
        f"INSERT INTO {_TABLE} (missing) SELECT id FROM source",
        f"INSERT INTO {_TABLE} (value) SELECT value FROM source",
    ):
        with pytest.raises(ValueError):
            spark.sql(query)
    with pytest.raises(QueryError):
        spark.sql(f"INSERT INTO {_TABLE} SELECT value, id FROM source")
    assert catalog.inspect("sales.orders") == before


def test_sql_lexer_preserves_quoted_tokens_and_comments(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, _ = mounted
    spark.sql(
        "/* CREATE TABLE blocked */ cReAtE TABLE `lab`.`sales`.`orders` USING iCeBeRg AS "
        "SELECT id, 'semi; INSERT /* literal */ ''quoted'' -- text' AS value FROM source; -- tail"
    )
    result = spark.sql(
        "-- INSERT INTO denied\r\nINSERT /* envelope */ INTO `lab`.`sales`.`orders` (`value`, `id`) "
        "SELECT /* source */ 'second', id FROM source; /* tail */"
    )
    assert result.count() == 0
    assert sorted(row.value for row in spark.table(_TABLE).collect()) == [
        "second",
        "second",
        "semi; INSERT /* literal */ 'quoted' -- text",
        "semi; INSERT /* literal */ 'quoted' -- text",
    ]


@pytest.mark.parametrize(
    "query",
    [
        f"INSERT INTO {_TABLE} SELECT * FROM source; INSERT INTO {_TABLE} SELECT * FROM source",
        f"INSERT INTO {_TABLE} SELECT * FROM source;;",
        f"INSERT OVERWRITE TABLE {_TABLE} PARTITION (id=1) SELECT * FROM source",
        f"INSERT INTO {_TABLE} BY NAME (id, value) SELECT * FROM source",
        f"INSERT INTO {_TABLE} VALUES (1, 'one')",
        f"INSERT INTO {_TABLE} SELECT * FROM source /* unterminated",
        f"INSERT INTO {_TABLE} SELECT * FROM source /* outer /* nested */ */",
        f"INSERT INTO {_TABLE} SELECT * FROM source @",
        f"INSERT INTO {_TABLE} SELECT * FROM source 'unterminated",
        "CREATE TABLE lab.sales.other USING parquet AS SELECT * FROM source",
        "CREATE TABLE lab.sales.other (id LONG) USING iceberg AS SELECT id FROM source",
        "CREATE TABLE lab.sales.other USING iceberg PARTITIONED BY (id + 1) AS SELECT * FROM source",
        "CREATE TABLE lab.sales.other USING iceberg TBLPROPERTIES ('format-version'='4') AS SELECT * FROM source",
        "INSERT INTO `lab.sales.orders` SELECT * FROM source",
    ],
)
def test_unsupported_sql_never_publishes(mounted: tuple[SparkSession, NativeCatalog], query: str) -> None:
    spark, catalog = mounted
    spark.sql(f"CREATE TABLE {_TABLE} USING iceberg AS SELECT * FROM source")
    before = catalog.inspect("sales.orders")
    files = set(catalog.root.rglob("*.parquet"))
    with pytest.raises((ValueError, NotImplementedError, QueryError)):
        spark.sql(query)
    assert catalog.inspect("sales.orders") == before
    assert set(catalog.root.rglob("*.parquet")) == files
    assert not catalog.table_exists("sales.other")


def test_unauthorized_write_fails_before_source_planning(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.sql(f"CREATE TABLE {_TABLE} USING iceberg AS SELECT * FROM source")
    with SparkSession.builder.create() as readonly:
        readonly.register_catalog("lab", NativeCatalog.local(catalog.root, name="lab"))
        for query in (
            f"INSERT INTO {_TABLE} SELECT * FROM nonexistent",
            f"INSERT OVERWRITE {_TABLE} SELECT * FROM nonexistent",
            "CREATE TABLE lab.sales.denied USING iceberg AS SELECT * FROM nonexistent",
        ):
            with pytest.raises(PermissionError):
                readonly.sql(query)
    with pytest.raises(PermissionError):
        spark.sql("CREATE TABLE lab.other.denied USING iceberg AS SELECT * FROM nonexistent")
    assert len(catalog.inspect("sales.orders")["history"]) == 1


def test_source_execution_failure_leaves_insert_and_ctas_unpublished(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    spark.sql(f"CREATE TABLE {_TABLE} USING iceberg AS SELECT * FROM source")
    spark.createDataFrame([("1",), ("bad",)], ["text"]).createOrReplaceTempView("invalid")
    before = catalog.inspect("sales.orders")
    files = set(catalog.root.rglob("*.parquet"))
    for prefix in (f"INSERT OVERWRITE {_TABLE}", "CREATE TABLE lab.sales.failed USING iceberg AS"):
        with pytest.raises(QueryError):
            spark.sql(f"{prefix} SELECT CAST(text AS BIGINT) AS id, text AS value FROM invalid")
    assert catalog.inspect("sales.orders") == before
    assert set(catalog.root.rglob("*.parquet")) == files
    assert not catalog.table_exists("sales.failed")


@pytest.mark.parametrize("change", ["schema", "spec", "snapshot"])
def test_concurrent_target_change_cannot_publish_a_bound_insert(
    mounted: tuple[SparkSession, NativeCatalog], monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    spark, catalog = mounted
    spark.sql(f"CREATE TABLE {_TABLE} USING iceberg AS SELECT * FROM source")
    before = catalog.inspect("sales.orders")
    original = NativeCatalog.inspect_snapshot
    mutated = False

    def inspect_and_change(
        self: NativeCatalog,
        identifier: TableIdentifier,
        *,
        snapshot_id: int | None = None,
        ref: str | None = None,
        as_of_ms: int | None = None,
    ) -> SnapshotInspection:
        nonlocal mutated
        result = original(self, identifier, snapshot_id=snapshot_id, ref=ref, as_of_ms=as_of_ms)
        if self == catalog and not mutated:
            mutated = True
            if change == "schema":
                catalog.evolve_schema(
                    "sales.orders",
                    [{"op": "move_first", "column": "value"}],
                    expected_table_uuid=before["uuid"],
                    expected_snapshot_id=before["snapshot_id"],
                    expected_schema_id=before["schema_id"],
                    commit_id=uuid4(),
                )
            elif change == "spec":
                catalog.evolve_partition(
                    "sales.orders",
                    [{"op": "add", "name": "id", "source_column": "id", "transform": "identity"}],
                    expected_table_uuid=before["uuid"],
                    expected_snapshot_id=before["snapshot_id"],
                    expected_schema_id=before["schema_id"],
                    expected_spec_id=before["spec_id"],
                    commit_id=uuid4(),
                )
            else:
                spark.table("source").writeTo(_TABLE).append()
        return result

    monkeypatch.setattr(NativeCatalog, "inspect_snapshot", inspect_and_change)
    with pytest.raises(IcebergConflict):
        spark.sql(f"INSERT INTO {_TABLE} SELECT * FROM source")
    assert mutated
    after = catalog.inspect("sales.orders")
    assert len(after["history"]) == len(before["history"]) + (change == "snapshot")
    assert spark.table(_TABLE).count() == (4 if change == "snapshot" else 2)


def test_dynamic_partition_overwrite_and_empty_input(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.createDataFrame([(1, "west"), (2, "east"), (3, "west")], ["id", "region"]).writeTo(_TABLE).partitionedBy(
        "region"
    ).create()
    spark.createDataFrame([(9, "west")], ["id", "region"]).createOrReplaceTempView("replacement")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "DYNAMIC")
    assert spark.conf.get("spark.sql.sources.partitionOverwriteMode") == "dynamic"
    spark.sql(f"INSERT OVERWRITE {_TABLE} SELECT * FROM replacement")
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == [(2, "east"), (9, "west")]
    before = catalog.inspect("sales.orders")
    spark.sql(f"INSERT OVERWRITE {_TABLE} SELECT * FROM replacement WHERE id < 0")
    assert catalog.inspect("sales.orders") == before
    spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
    spark.sql(f"INSERT OVERWRITE {_TABLE} SELECT * FROM replacement")
    assert [tuple(row) for row in spark.table(_TABLE).collect()] == [(9, "west")]
    assert len(catalog.inspect("sales.orders")["history"]) == 3
    with pytest.raises(ValueError):
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "typo")


def test_sql_bindings_cannot_bypass_write_validation(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    query = f"CREATE TABLE {_TABLE} USING iceberg AS SELECT * FROM source"
    with pytest.raises(NotImplementedError, match="parameter"):
        spark.sql(query, args={})
    with pytest.raises(NotImplementedError, match="parameter"):
        spark.sql(query, untrusted="value")
    assert not catalog.table_exists("sales.orders")


def test_sql_write_size_limit_applies_to_utf8_bytes_before_catalog_access() -> None:
    with SparkSession.builder.create() as spark:
        prefix = "INSERT INTO lab.sales.orders SELECT id FROM source "
        with pytest.raises(ValueError, match="1 MiB"):
            spark.sql(prefix + "/*" + "界" * 350_000 + "*/")
        with pytest.raises(ValueError, match="4096-token"):
            spark.sql(prefix + "WHERE " + "1 + " * 2_050 + "1 = 0")


def test_sql_ctas_replace_properties_and_partition_alter(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.sql(
        f"CREATE OR REPLACE TABLE {_TABLE} USING iceberg TBLPROPERTIES ('format-version'='3', 'owner'='qa') "
        "AS SELECT * FROM source"
    )
    first = catalog.inspect("sales.orders")
    assert first["format_version"] == 3
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == [(1, "one"), (2, "two")]

    spark.createDataFrame([(10, "ten")], ["id", "value"]).createOrReplaceTempView("updated_source")
    spark.sql(
        f"CREATE OR REPLACE TABLE {_TABLE} USING iceberg TBLPROPERTIES ('owner'='qa2') AS SELECT * FROM updated_source"
    )
    second = catalog.inspect("sales.orders")
    assert second["uuid"] == first["uuid"]
    assert len(second["history"]) == 2
    assert [tuple(row) for row in spark.table(_TABLE).collect()] == [(10, "ten")]

    spark.sql(f"ALTER TABLE {_TABLE} ADD PARTITION FIELD bucket(4, id) AS id_bkt")
    assert catalog.inspect("sales.orders")["spec_id"] == 1
    spark.sql(f"ALTER TABLE {_TABLE} DROP PARTITION FIELD id_bkt")
    assert catalog.inspect("sales.orders")["spec_id"] == 0

    spark.sql(f"ALTER TABLE {_TABLE} SET TBLPROPERTIES ('tier'='gold')")
    spark.sql(f"ALTER TABLE {_TABLE} UNSET TBLPROPERTIES ('tier')")

    # Upgrade v2 -> v3 through SQL ALTER TABLE SET TBLPROPERTIES
    spark.sql("CREATE TABLE lab.sales.v2_tbl USING iceberg AS SELECT * FROM source")
    assert catalog.inspect("sales.v2_tbl")["format_version"] == 2
    spark.sql("ALTER TABLE lab.sales.v2_tbl SET TBLPROPERTIES ('format-version'='3')")
    assert catalog.inspect("sales.v2_tbl")["format_version"] == 3
