#!/usr/bin/env python3
"""Verify Spark and QEngine against the same disposable Iceberg v2 JDBC catalog."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import asdict
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import _legacy_mapping as legacy
import _nested_evolution as evolution
import pyarrow as pa
import pyarrow.parquet as pq
from _composite_merge import verify_composite_merge
from _merge_spec_evolution import verify_merge_spec_evolution
from _merge_transforms import verify_merge_transforms
from _partition_skew import verify_partition_skew
from _row_mutations import verify_row_mutations
from _selective_mutations import verify_selective_mutations
from _sql_merge import verify_sql_merge
from _updates import verify_updates
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from qengine import Session
from qengine import functions as QF
from qengine.iceberg import NativeCatalog
from qengine.spark.bridge import map_sql
from qengine.spark.sql import SparkSession as NativeSparkSession
from qengine.spark.sql import Window
from qengine.spark.sql import functions as NF

TABLE = "lab.ns.orders"
SCHEMA = pa.schema([("customer_id", pa.int64()), ("amount", pa.int64())])
DDL = "customer_id BIGINT, amount BIGINT"
FIRST: list[tuple[int | None, int | None]] = [(1, 2), (1, 2), (1, -4), (2, 5), (None, 8), (3, None)]
ADDED: list[tuple[int | None, int | None]] = [(1, 10), (2, 7), (4, 12)]
SURVIVORS = [row for row in FIRST + ADDED if row != (2, 5)]


@contextmanager
def classic(root: Path, jars: Sequence[Path]) -> Iterator[SparkSession]:
    shared = root / "catalog"
    settings = {
        "spark.ui.enabled": "false",
        "spark.driver.host": "127.0.0.1",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.memory": "1g",
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.pyspark.python": sys.executable,
        "spark.jars": ",".join(map(str, jars)),
        "spark.driver.extraClassPath": os.pathsep.join(map(str, jars)),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lab": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lab.catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
        "spark.sql.catalog.lab.uri": f"jdbc:sqlite:{shared / 'catalog.db'}",
        "spark.sql.catalog.lab.jdbc.driver": "org.sqlite.JDBC",
        "spark.sql.catalog.lab.jdbc.schema-version": "V1",
        "spark.sql.catalog.lab.warehouse": (shared / "warehouse").as_uri(),
        "spark.sql.catalog.lab.cache-enabled": "false",
        "spark.eventLog.enabled": "true",
        "spark.eventLog.compress": "false",
        "spark.eventLog.dir": (root / "events").as_uri(),
        "spark.sql.warehouse.dir": (root / "spark-warehouse").as_uri(),
    }
    builder = SparkSession.builder.master("local[2]").appName("qengine-iceberg-jdbc-oracle")
    for key, value in settings.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        assert spark.version == "4.1.4"
        assert spark._jvm is not None
        assert spark._jvm.System.getProperty("java.version").split(".")[0] == "21"
        assert spark._jvm.scala.util.Properties.versionNumberString().startswith("2.13.")
        yield spark
    finally:
        spark.stop()


def assert_rows(expected: Iterable[tuple[object, ...]], rows: Iterable[Iterable[object]]) -> None:
    assert Counter(tuple(row) for row in rows) == Counter(expected)


def current_snapshot_id(spark: SparkSession, name: str) -> int:
    """Read the independent Java catalog head, without a second Python planner."""
    assert spark._jvm is not None
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    snapshot = table.currentSnapshot()
    assert snapshot is not None
    return int(snapshot.snapshotId())


def verify_retention(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Compare one native revision with three file sets observed independently by Spark."""
    name = "lab.ns.retained"
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg TBLPROPERTIES ('format-version'='2')")

    def inventory() -> dict[str, int]:
        rows = spark.sql(f"SELECT file_path, file_size_in_bytes FROM {name}.files").collect()
        return {str(row.file_path): int(row.file_size_in_bytes) for row in rows}

    spark.sql(f"INSERT INTO {name} VALUES (1)")
    first = current_snapshot_id(spark, name)
    tagged = inventory()
    spark.sql(f"INSERT INTO {name} SELECT id FROM range(100, 356)")
    second = current_snapshot_id(spark, name)
    both = inventory()
    spark.sql(f"INSERT OVERWRITE {name} SELECT id FROM range(1000, 2024)")
    head = current_snapshot_id(spark, name)
    current = inventory()
    assert tagged and tagged.keys() < both.keys() and current and not current.keys() & both.keys()
    # Distinct totals expose a mix-up between two valid buckets.
    history = {path: size for path, size in both.items() if path not in tagged}
    assert len({sum(bucket.values()) for bucket in (current, tagged, history)}) == 3
    assert spark._jvm is not None
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.manageSnapshots().createTag("audit", first).commit()
    assert current_snapshot_id(spark, name) == head
    result = catalog.retention_inventory("ns.retained")
    assert result["snapshot_id"] == head and result["snapshot_count"] == 3
    assert result["file_visits"] == len(tagged) + len(both) + len(current)
    for bucket, paths in (
        (result["current"], current),
        (result["other_heads"], tagged),
        (result["history_only"], history),
    ):
        assert bucket["data_files"] == len(paths) and bucket["data_bytes"] == sum(paths.values())
        assert bucket["delete_files"] == bucket["delete_bytes"] == 0
    assert_rows([(1,)], spark.sql(f"SELECT id FROM {name} VERSION AS OF 'audit'").collect())
    assert_rows(((i,) for i in range(1000, 2024)), spark.table(name).collect())
    metadata = catalog.metadata_inventory("ns.retained", expected_metadata_sha256=result["metadata_sha256"])
    table.refresh()
    revision = table.operations().current()
    active = local_table_directory(catalog, revision.metadataFileLocation())
    previous = [local_table_directory(catalog, entry.file()) for entry in revision.previousFiles()]
    assert len(previous) == metadata["previous_metadata_files"] == 4
    assert metadata["metadata_sha256"] == sha256(active.read_bytes()).hexdigest()
    assert metadata["current_metadata_bytes"] == active.stat().st_size
    assert metadata["previous_metadata_bytes"] == sum(path.stat().st_size for path in previous)

    # The Java reader enumerates the physical manifests, including those carrying deleted entries.
    seen: set[Path] = set()
    visits = 0
    for snapshot_id, usage in (
        (head, metadata["current"]),
        (first, metadata["other_heads"]),
        (second, metadata["history_only"]),
    ):
        snapshot = table.snapshot(snapshot_id)
        manifest_list = local_table_directory(catalog, snapshot.manifestListLocation())
        assert usage["manifest_lists"] == 1 and usage["manifest_list_bytes"] == manifest_list.stat().st_size
        sizes: list[int] = []
        for manifest in snapshot.allManifests(table.io()):
            visits += 1
            path = local_table_directory(catalog, manifest.path())
            assert manifest.content().name() == "DATA" and path.stat().st_size == manifest.length()
            if path not in seen:
                sizes.append(path.stat().st_size)
                seen.add(path)
        assert usage["data_manifests"] == len(sizes) and usage["data_manifest_bytes"] == sum(sizes)
        assert usage["delete_manifests"] == usage["delete_manifest_bytes"] == 0
    assert metadata["snapshot_count"] == 3 and metadata["manifest_visits"] == visits > len(seen)
    assert not any(metadata["pinned"].values()) and not any(metadata["previous_only"].values())
    pinned = catalog.metadata_inventory("ns.retained", pinned_snapshot_ids=[second])
    assert pinned["pinned"] == metadata["history_only"] and not any(pinned["history_only"].values())
    table.manageSnapshots().createBranch("review", second).commit()
    branched = catalog.metadata_inventory("ns.retained", pinned_snapshot_ids=[second])
    assert branched["snapshot_id"] == head and branched["metadata_sha256"] != metadata["metadata_sha256"]
    assert branched["current"] == metadata["current"]
    assert not any(branched["pinned"].values()) and not any(branched["history_only"].values())
    combined = Counter(dict(metadata["other_heads"]))
    combined.update(dict(metadata["history_only"]))
    assert branched["other_heads"] == dict(combined)
    return {**result, "metadata": metadata, "with_branch": branched}


def verify_statistics_inventory(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Compare two versions of the same snapshot's Spark-written statistics."""
    identifier = "ns.statistics_inventory"
    name = "lab." + identifier
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, segment INT) USING iceberg "
        "PARTITIONED BY (segment) TBLPROPERTIES ('format-version'='2')"
    )
    spark.sql(f"INSERT INTO {name} VALUES (1, 1), (2, 2), (2, 2)")
    assert spark._jvm is not None
    iceberg = spark._jvm.org.apache.iceberg
    table = iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    actions = iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
    head = int(table.currentSnapshot().snapshotId())
    actions.computePartitionStats(table).execute()
    table.refresh()
    (partition,) = table.partitionStatisticsFiles()
    partition_bytes = local_table_directory(catalog, partition.path()).stat().st_size
    assert partition_bytes == partition.fileSizeInBytes() > 0
    paths: list[Path] = []
    for _ in range(2):
        actions.computeTableStats(table).execute()
        table.refresh()
        (stats,) = table.statisticsFiles()
        assert stats.snapshotId() == head and stats.fileFooterSizeInBytes() > 0
        path = local_table_directory(catalog, stats.path())
        assert path not in paths and path.stat().st_size == stats.fileSizeInBytes() > 0
        paths.append(path)
    usage = catalog.metadata_inventory(identifier, pinned_snapshot_ids=[head])
    assert usage["snapshot_id"] == head and usage["snapshot_count"] == 1
    assert usage["statistics_visits"] == 5
    assert usage["current_statistics"] == {
        "files": 1,
        "bytes": paths[1].stat().st_size,
        "partition_files": 1,
        "partition_bytes": partition_bytes,
    }
    assert usage["previous_only_statistics"] == {
        "files": 1,
        "bytes": paths[0].stat().st_size,
        "partition_files": 0,
        "partition_bytes": 0,
    }
    assert_rows([(1, 1), (2, 2), (2, 2)], spark.table(name).collect())
    return dict(usage)


def verify_repeated_compaction(catalog: NativeCatalog, engine: Session, spark: SparkSession) -> dict[str, object]:
    """Use the Java reader to check every replacement and its original deletion records."""
    name = "ns.repeated_compaction"
    table = "lab." + name
    created = catalog.create_table(name, schema=pa.schema([("id", pa.int64())]))
    schema = catalog.inspect(name)["schema_id"]
    head: int | None = None
    versions: list[int] = []
    for cycle in range(3):
        for batch in range(2):
            value = cycle * 2 + batch
            receipt = engine.createDataFrame({"id": [value, value]}).write.iceberg(
                table, mode="append", expected_snapshot_id=head, commit_id=uuid4()
            )
            head = receipt.snapshot_id
            assert head is not None
        replaced = catalog.compact(
            name,
            expected_table_uuid=created.table_uuid,
            expected_snapshot_id=head,
            expected_schema_id=schema,
            commit_id=uuid4(),
            small_file_bytes=8 << 20,
        )
        assert replaced.input_files == (2 if cycle == 0 else 3) and replaced.output_files == 1
        head = replaced.snapshot_id
        assert head is not None
        versions.append(head)
    # A pooled JDBC reader may still hold a SQLite snapshot from before native creation.
    spark = spark.newSession()
    assert spark._jvm is not None
    java = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    counts: list[int] = []
    for cycle, version in enumerate(versions):
        snapshot = java.snapshot(version)
        assert snapshot.operation() == "replace"
        manifests = list(snapshot.allManifests(java.io()))
        counts.append(len(manifests))
        assert all(manifest.snapshotId() == version for manifest in manifests)
        assert sum(manifest.deletedFilesCount() for manifest in manifests) == (2 if cycle == 0 else 3)
        assert sum(manifest.addedFilesCount() for manifest in manifests) == 1
        expected = [(value,) for value in range(2 * (cycle + 1))] * 2
        assert_rows(expected, spark.sql(f"SELECT id FROM {table} VERSION AS OF {version}").collect())
    assert counts == [3, 4, 4]
    assert current_snapshot_id(spark, table) == versions[-1]
    return {"versions": versions, "manifest_counts": counts}


def local_table_directory(catalog: NativeCatalog, location: str) -> Path:
    parsed = urlsplit(location)
    assert parsed.scheme == "file" and not parsed.netloc and not parsed.query and not parsed.fragment
    path = Path(unquote(parsed.path)).resolve()
    assert path.is_relative_to((catalog.root / "warehouse").resolve())
    return path


def verify_native(
    engine: Session,
    spark: SparkSession,
    snapshot_id: int,
    expected: Iterable[tuple[int | None, int | None]],
    evidence: dict[str, dict[str, object]],
    *,
    table: str = TABLE,
) -> SparkDataFrame:
    expected_view = spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot_id}")
    assert expected_view.schema.simpleString() == "struct<customer_id:bigint,amount:bigint>"
    assert all(field.nullable for field in expected_view.schema)
    assert_rows(expected, expected_view.collect())
    for reader in ("arrow", "native"):
        read = engine.read.iceberg(table, snapshot_id=snapshot_id, reader=reader, max_stage_bytes=2 << 20)
        result = read.toArrow()
        assert result.schema == SCHEMA
        assert_rows(expected, (row.values() for row in result.to_pylist()))
        evidence[f"{snapshot_id}/{reader}"] = read.profile()
    historical = engine.sql(f"SELECT customer_id, amount FROM {table} VERSION AS OF {snapshot_id}").toArrow()
    assert historical.schema == SCHEMA
    assert_rows(expected, (row.values() for row in historical.to_pylist()))
    return expected_view


def verify_same_commit(
    engine: Session, catalog: NativeCatalog, spark: SparkSession, evidence: dict[str, dict[str, object]]
) -> int:
    """Use Iceberg's Java RowDelta to publish both file kinds at one sequence."""
    name = "lab.ns.same_sequence"
    spark.sql(f"CREATE TABLE {name} ({DDL}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = ice.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    directory = local_table_directory(catalog, table.location()) / "data"
    directory.mkdir()
    data_path, delete_path = directory / "data.parquet", directory / "deletes.parquet"
    data_schema = pa.schema([field.with_metadata({"PARQUET:field_id": str(i)}) for i, field in enumerate(SCHEMA, 1)])
    rows = [(i, i * 2) for i in range(12)]
    pq.write_table(
        pa.Table.from_pylist([dict(zip(SCHEMA.names, row)) for row in rows], schema=data_schema),
        data_path,
        row_group_size=4,
    )
    delete_schema = pa.schema(
        [
            pa.field("file_path", pa.string(), nullable=False, metadata={"PARQUET:field_id": "2147483546"}),
            pa.field("pos", pa.int64(), nullable=False, metadata={"PARQUET:field_id": "2147483545"}),
        ]
    )
    positions = (4, 7, 11)
    pq.write_table(
        pa.Table.from_pylist(
            [{"file_path": data_path.as_uri(), "pos": pos} for pos in positions], schema=delete_schema
        ),
        delete_path,
    )
    data = (
        ice.DataFiles.builder(table.spec())
        .withPath(data_path.as_uri())
        .withFormat("parquet")
        .withRecordCount(len(rows))
        .withFileSizeInBytes(data_path.stat().st_size)
        .build()
    )
    deletes = (
        ice.FileMetadata.deleteFileBuilder(table.spec())
        .ofPositionDeletes()
        .withPath(delete_path.as_uri())
        .withFormat("parquet")
        .withRecordCount(len(positions))
        .withFileSizeInBytes(delete_path.stat().st_size)
        .build()
    )
    table.newRowDelta().addRows(data).addDeletes(deletes).commit()
    table.refresh()
    snapshot = table.currentSnapshot()
    assert snapshot is not None
    snapshot_id = int(snapshot.snapshotId())
    entries = spark.sql(f"SELECT status, sequence_number, data_file.content FROM {name}.entries").collect()
    assert len(entries) == 2 and {entry.sequence_number for entry in entries} == {int(snapshot.sequenceNumber())}
    assert {entry.content for entry in entries} == {0, 1} and all(entry.status == 1 for entry in entries)
    expected = [row for i, row in enumerate(rows) if i not in positions]
    verify_native(engine, spark, snapshot_id, expected, evidence, table=name)
    filtered = engine.read.iceberg(name, reader="native", predicate=QF.col("customer_id") >= 4, columns=["amount"])
    assert_rows(
        [(amount,) for customer, amount in expected if customer >= 4], (row.values() for row in filtered.collect())
    )
    evidence[f"{snapshot_id}/native_projected"] = filtered.profile()
    assert evidence[f"{snapshot_id}/native_projected"]["parquetRowGroupsSkipped"] == 1
    return snapshot_id


def verify_equality_deletes(
    engine: Session, catalog: NativeCatalog, spark: SparkSession, evidence: dict[str, dict[str, object]]
) -> int:
    """Commit equality and data files together. Only strictly older rows disappear."""
    name = "lab.ns.equalities"
    spark.sql(f"CREATE TABLE {name} ({DDL}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    spark.createDataFrame(FIRST, DDL).coalesce(2).writeTo(name).append()
    before = current_snapshot_id(spark, name)
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = ice.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    directory = local_table_directory(catalog, table.location()) / "data"
    data_path, delete_path = directory / "new.parquet", directory / "eq.parquet"
    schema = pa.schema([field.with_metadata({"PARQUET:field_id": str(i)}) for i, field in enumerate(SCHEMA, 1)])
    new_rows = [(1, 11), (None, 12)]
    pq.write_table(pa.table({"customer_id": [1, None], "amount": [11, 12]}, schema=schema), data_path)
    pq.write_table(pa.table({"customer_id": [1, None]}, schema=pa.schema([schema[0]])), delete_path)
    assert spark.sparkContext._gateway is not None
    ids = spark.sparkContext._gateway.new_array(spark._jvm.int, 1)
    ids[0] = 1
    data = (
        ice.DataFiles.builder(table.spec())
        .withPath(data_path.as_uri())
        .withFormat("parquet")
        .withRecordCount(2)
        .withFileSizeInBytes(data_path.stat().st_size)
        .build()
    )
    deletes = (
        ice.FileMetadata.deleteFileBuilder(table.spec())
        .ofEqualityDeletes(ids)
        .withPath(delete_path.as_uri())
        .withFormat("parquet")
        .withRecordCount(2)
        .withFileSizeInBytes(delete_path.stat().st_size)
        .build()
    )
    table.newRowDelta().addRows(data).addDeletes(deletes).commit()
    pin = current_snapshot_id(spark, name)
    expected = [(2, 5), (3, None), *new_rows]
    assert_rows(expected, spark.sql(f"SELECT * FROM {name} VERSION AS OF {pin}").collect())
    historical = engine.read.iceberg(name, snapshot_id=before, reader="native")
    assert_rows(FIRST, (row.values() for row in historical.collect()))
    native = engine.read.iceberg(name, snapshot_id=pin, reader="native")
    assert_rows(expected, (row.values() for row in native.collect()))
    assert native.count() == 4
    filtered = engine.read.iceberg(
        name, snapshot_id=pin, reader="native", columns=["amount"], predicate=QF.col("amount") >= 0
    )
    assert_rows([(5,), (11,), (12,)], (row.values() for row in filtered.collect()))
    evidence[f"{pin}/native_equality"] = filtered.profile()
    return pin


def verify_writer_v2(
    engine: Session,
    catalog: NativeCatalog,
    spark: SparkSession,
    evidence: dict[str, dict[str, object]],
) -> dict[str, object]:
    """Create three native snapshots, read each in Spark, then consume a Spark append natively."""
    name = "lab.ns.native_writer_v2"
    replacement = [(9, 90), (9, 90), (None, None)]
    spark_added: list[tuple[int | None, int | None]] = [(10, 100), (None, 101)]
    operations = [str(uuid4()) for _ in range(3)]
    with NativeSparkSession.builder.appName("iceberg-native-writer-v2").create() as native:
        native.register_catalog("lab", catalog)
        (
            native.createDataFrame(FIRST, DDL)
            .writeTo(name)
            .using("iceberg")
            .tableProperty("format-version", "2")
            .option("qengine.commit-id", operations[0])
            .create()
        )
        (native.createDataFrame(ADDED, DDL).writeTo(name).option("qengine.commit-id", operations[1]).append())
        pinned_append = native.table(name)
        (
            native.createDataFrame(replacement, DDL)
            .writeTo(name)
            .option("qengine.commit-id", operations[2])
            .overwrite(NF.lit(True))
        )
        assert_rows(FIRST + ADDED, pinned_append.collect())
        spark = spark.newSession()
        snapshots = spark.sql(f"SELECT snapshot_id, operation FROM {name}.snapshots").collect()
        assert spark._jvm is not None
        java_table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
        sequences = {row.snapshot_id: int(java_table.snapshot(row.snapshot_id).sequenceNumber()) for row in snapshots}
        snapshots.sort(key=lambda row: sequences[row.snapshot_id])
        assert len(snapshots) == 3
        assert [sequences[row.snapshot_id] for row in snapshots] == [1, 2, 3]
        assert [row.operation for row in snapshots] == ["append", "append", "overwrite"]
        for snapshot, expected in zip(snapshots, [FIRST, FIRST + ADDED, replacement], strict=True):
            verify_native(engine, spark, snapshot.snapshot_id, expected, evidence, table=name)
        pinned_overwrite = native.table(name)
        spark.createDataFrame(spark_added, DDL).coalesce(1).writeTo(name).append()
        spark_id = current_snapshot_id(spark, name)
        assert spark_id not in {snapshot.snapshot_id for snapshot in snapshots}
        assert_rows(replacement, pinned_overwrite.collect())
        assert_rows(replacement + spark_added, native.table(name).collect())
        verify_native(engine, spark, spark_id, replacement + spark_added, evidence, table=name)
        return {
            "table": name,
            "operation_ids": operations,
            "native_snapshot_ids": [row.snapshot_id for row in snapshots],
            "native_snapshot_sequences": [sequences[row.snapshot_id] for row in snapshots],
            "native_snapshot_operations": [row.operation for row in snapshots],
            "spark_append_snapshot_id": spark_id,
            "expected_rows": {
                "native_create": FIRST,
                "native_append": FIRST + ADDED,
                "native_overwrite": replacement,
                "spark_append": replacement + spark_added,
            },
        }


def verify_nested_struct_projection(
    engine: Session,
    catalog: NativeCatalog,
    spark: SparkSession,
    evidence: dict[str, dict[str, object]],
) -> dict[str, object]:
    """Read Spark-written nullable structs created by the native local catalog."""
    name = "lab.ns.native_nested_struct"
    schema = pa.schema(
        [
            (
                "details",
                pa.struct(
                    [("count", pa.int64()), ("nested", pa.struct([("active", pa.bool_()), ("title", pa.string())]))]
                ),
            ),
            ("id", pa.int64()),
        ]
    )
    receipt = catalog.create_table("ns.native_nested_struct", schema=schema)
    assert receipt.snapshot_id is None and receipt.rows == 0
    spark = spark.newSession()
    assert spark.table(name).count() == 0
    assert spark.table(name).schema.simpleString() == (
        "struct<details:struct<count:bigint,nested:struct<active:boolean,title:string>>,id:bigint>"
    )
    spark.sql(f"""
        INSERT INTO {name}
        SELECT CASE
            WHEN id % 4 = 0 THEN CAST(NULL AS STRUCT<count: BIGINT, nested: STRUCT<active: BOOLEAN, title: STRING>>)
            WHEN id % 4 = 1 THEN named_struct(
                'count', CAST(NULL AS BIGINT),
                'nested', CAST(NULL AS STRUCT<active: BOOLEAN, title: STRING>))
            ELSE named_struct(
                'count', CASE WHEN id % 4 = 2 THEN CAST(NULL AS BIGINT) ELSE id + 100 END,
                'nested', named_struct(
                    'active', CASE WHEN id % 4 = 2 THEN CAST(NULL AS BOOLEAN) ELSE true END,
                    'title', CASE WHEN id % 4 = 2 THEN CAST(NULL AS STRING) ELSE concat('row-', CAST(id AS STRING)) END))
            END, id
        FROM range(0, 12)
    """)
    snapshot_id = current_snapshot_id(spark, name)
    before = [row.asDict(recursive=True) for row in spark.table(name).orderBy("id").collect()]
    native = engine.read.iceberg(name, columns=["details", "id"]).orderBy("id").toArrow()
    assert native.schema == schema and native.to_pylist() == before
    # Evolution changes the logical names and order while the existing Parquet
    # keeps the original physical child names and field IDs.
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN details.count TO total")
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN details.nested.title TO caption")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN details.nested FIRST")
    expected = [row.asDict(recursive=True) for row in spark.table(name).orderBy("id").collect()]
    assert len(expected) == 12
    assert expected[0]["details"] is None
    assert expected[1]["details"] == {"nested": None, "total": None}
    assert expected[2]["details"] == {"nested": {"active": None, "caption": None}, "total": None}
    evolved = pa.schema(
        [
            (
                "details",
                pa.struct(
                    [("nested", pa.struct([("active", pa.bool_()), ("caption", pa.string())])), ("total", pa.int64())]
                ),
            ),
            ("id", pa.int64()),
        ]
    )
    actual = engine.read.iceberg(name, columns=["details", "id"]).orderBy("id").toArrow()
    assert actual.schema == evolved and actual.to_pylist() == expected
    projected = engine.read.iceberg(name, columns=["details"], predicate=QF.col("id") >= 4)
    root = projected.toArrow()
    assert root.schema == pa.schema([evolved.field("details")])
    expected_roots = [{"details": row["details"]} for row in expected[4:]]
    assert Counter(json.dumps(row, sort_keys=True) for row in root.to_pylist()) == Counter(
        json.dumps(row, sort_keys=True) for row in expected_roots
    )
    evidence[f"{snapshot_id}/native_nested_struct"] = projected.profile()
    with NativeSparkSession.builder.create() as native_spark:
        native_spark.register_catalog("lab", catalog)
        frame = native_spark.table(name).select("details", "id").orderBy("id")
        assert frame.schema.simpleString() == (
            "struct<details:struct<nested:struct<active:boolean,caption:string>,total:bigint>,id:bigint>"
        )
        assert frame.toArrow().schema == evolved
        assert frame.toArrow().to_pylist() == expected
        rows = frame.collect()
        assert [row.asDict(recursive=True) for row in rows] == expected
        assert rows[3].details.nested.caption == "row-3"
        caption = NF.col("details").getField("nested").getField("caption").alias("caption")
        # Project directly from the table: pruning through an intervening sort
        # is outside this contract. Compare independently of physical file order.
        captions = native_spark.table(name).select("id", caption)
        values = captions.collect()
        expected_values = spark.table(name).select("id", "details.nested.caption").collect()
        assert_rows((tuple(row) for row in expected_values), values)
        profile = captions._frame.profile()
        assert profile["parquetRowGroupsRead"] > 0
        assert profile["parquetColumnChunksRead"] == 2 * profile["parquetRowGroupsRead"]
        evidence[f"{snapshot_id}/native_nested_caption"] = profile

    caption_only = engine.read.iceberg(name, columns=["details"]).select(
        QF.col("details").getField("nested").getField("caption").alias("caption")
    )
    assert_rows(((row[1],) for row in expected_values), (row.values() for row in caption_only.collect()))
    caption_profile = caption_only.profile()
    assert caption_profile["parquetRowGroupsRead"] > 0
    assert caption_profile["parquetColumnChunksRead"] == caption_profile["parquetRowGroupsRead"]
    evidence[f"{snapshot_id}/native_nested_caption_only"] = caption_profile

    return {
        "table": name,
        "snapshot_id": snapshot_id,
        "rows": len(expected),
        "filtered_rows": len(expected_roots),
        "renamed_children": ["details.total", "details.nested.caption"],
        "reordered_child": "details.nested",
    }


def verify_collection_projection(
    engine: Session,
    catalog: NativeCatalog,
    spark: SparkSession,
    evidence: dict[str, dict[str, object]],
) -> dict[str, object]:
    """Compare both Python surfaces with Spark after evolving nested collection fields."""
    name = "lab.ns.native_collections"
    items = pa.list_(pa.struct([("qty", pa.int32()), ("note", pa.string())]))
    lookup = pa.map_(pa.string(), pa.struct([("text", pa.string()), ("nums", pa.list_(pa.int64()))]))
    schema = pa.schema([("id", pa.int64()), ("items", items), ("lookup", lookup)])
    assert catalog.create_table("ns.native_collections", schema=schema).snapshot_id is None
    spark = spark.newSession()
    spark.sql(f"""
        INSERT INTO {name}
        SELECT id,
            CASE id % 4 WHEN 0 THEN NULL WHEN 1 THEN array()
                ELSE array(named_struct('qty', CAST(id AS INT), 'note', concat('row-', CAST(id AS STRING))), NULL)
            END,
            CASE id % 4 WHEN 0 THEN NULL WHEN 1 THEN map()
                ELSE map('absent', NULL, 'present',
                    named_struct('text', concat('v-', CAST(id AS STRING)), 'nums',
                        CASE WHEN id % 4 = 2 THEN array() ELSE array(id, NULL, id + 1) END))
            END
        FROM range(0, 12)
    """)
    snapshot_id = current_snapshot_id(spark, name)
    initial = spark.table(name).orderBy("id")
    before = [row.asDict(recursive=True) for row in initial.collect()]
    assert before[0] == {"id": 0, "items": None, "lookup": None}
    assert before[1] == {"id": 1, "items": [], "lookup": {}}
    assert before[2]["items"] == [{"qty": 2, "note": "row-2"}, None]
    assert before[3]["lookup"] == {"absent": None, "present": {"text": "v-3", "nums": [3, None, 4]}}
    pinned = engine.read.iceberg(name).orderBy("id")
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN items.element.qty TO quantity")
    spark.sql(f"ALTER TABLE {name} ALTER COLUMN items.element.quantity TYPE BIGINT")
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN lookup.value.text TO label")
    spark.sql(f"ALTER TABLE {name} ADD COLUMN items.element.extra STRING")
    evolved = spark.table(name).orderBy("id")
    expected = [row.asDict(recursive=True) for row in evolved.collect()]
    assert expected[2]["items"] == [{"quantity": 2, "note": "row-2", "extra": None}, None]
    assert expected[2]["lookup"]["present"] == {"label": "v-2", "nums": []}
    old = pinned.toArrow()
    old.validate(full=True)
    assert old.schema == schema and old.to_pylist(maps_as_pydicts="strict") == before
    native = engine.read.iceberg(name).orderBy("id").toArrow()
    native.validate(full=True)
    assert native.to_pylist(maps_as_pydicts="strict") == expected
    assert native.schema.field("items").type.value_type.field("quantity").type == pa.int64()
    with NativeSparkSession.builder.create() as facade:
        facade.register_catalog("lab", catalog)
        frame = facade.table(name).orderBy("id")
        assert frame.schema.simpleString() == evolved.schema.simpleString()
        rows = frame.collect()
        assert [row.asDict(recursive=True) for row in rows] == expected
        assert rows[3]["items"][0].quantity == 3 and rows[3]["lookup"]["present"].nums == [3, None, 4]
    projected = engine.read.iceberg(name, columns=["lookup"])
    profile = projected.profile()
    assert profile["parquetRowGroupsRead"] > 0
    assert profile["parquetColumnChunksRead"] == 3 * profile["parquetRowGroupsRead"]
    evidence[f"{snapshot_id}/native_collections"] = profile
    return {"snapshot_id": snapshot_id, "rows": len(expected), "schema": evolved.schema.simpleString()}


def verify_collection_lookups(catalog: NativeCatalog, spark: SparkSession) -> dict[str, int]:
    """Compare native lookups with JVM Spark SQL on the evolved collection fixture."""
    name = "lab.ns.native_collections"
    reader = spark.newSession()
    expected = reader.sql(f"""
        SELECT id, get(items, 0) AS first_item, get(items, 0).quantity AS quantity,
            try_element_at(items, -2).note AS note, get(items, -1) AS negative,
            try_element_at(items, 999) AS past_end,
            lookup['present'].label AS label, element_at(lookup, 'missing') AS missing,
            try_element_at(lookup['present'].nums, -1) AS last_num,
            get(lookup['present'].nums, CAST(id - 3 AS INT)) AS dynamic_num
        FROM {name} ORDER BY id
    """)
    rows = [r.asDict(recursive=True) for r in expected.collect()]
    assert len(rows) == 12 and rows[2]["quantity"] == 2 and rows[3]["last_num"] == 4
    assert rows[3]["dynamic_num"] == 3 and rows[7]["dynamic_num"] is None
    assert all(r["past_end"] is None and r["missing"] is None and r["negative"] is None for r in rows)
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        source = native.table(name)
        first = NF.get("items", 0)
        nums = NF.col("lookup")["present"].getField("nums")
        actual = source.select(
            "id",
            first.alias("first_item"),
            first.getField("quantity").alias("quantity"),
            NF.try_element_at("items", NF.lit(-2)).getField("note").alias("note"),
            NF.get("items", -1).alias("negative"),
            NF.try_element_at("items", NF.lit(999)).alias("past_end"),
            NF.col("lookup")["present"]["label"].alias("label"),
            NF.element_at("lookup", "missing").alias("missing"),
            NF.try_element_at(nums, NF.lit(-1)).alias("last_num"),
            NF.get(nums, NF.col("id") - 3).alias("dynamic_num"),
        ).orderBy("id")
        assert actual.schema.simpleString() == expected.schema.simpleString()
        assert [r.asDict(recursive=True) for r in actual.collect()] == rows

        strict = (
            source.filter(first.isNotNull())
            .select(
                "id",
                NF.col("items")[0]["quantity"].alias("quantity"),
                NF.element_at("items", -2).getField("note").alias("note"),
            )
            .orderBy("id")
        )
        control = reader.sql(f"""
            SELECT id, items[0].quantity AS quantity, element_at(items, -2).note AS note
            FROM {name} WHERE get(items, 0) IS NOT NULL ORDER BY id
        """)
        filtered = control.collect()
        assert len(filtered) == 6 and [tuple(r) for r in strict.collect()] == [tuple(r) for r in filtered]
    return {"rows": len(rows), "columns": len(expected.columns), "filtered": len(filtered)}


def verify_collection_expansion(catalog: NativeCatalog, spark: SparkSession) -> dict[str, int]:
    """Compare typed helper results and generated rows with Spark on evolved JVM data."""
    name = "lab.ns.native_collections"
    reader = spark.newSession()
    reader.conf.set("spark.sql.ansi.enabled", "true")
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        source = native.table(name)
        projected = source.select(
            "id",
            NF.size("items").alias("n"),
            NF.array_size("items").alias("length"),
            NF.cardinality("lookup").alias("entries"),
            NF.map_keys("lookup").alias("names"),
            NF.map_values("lookup").alias("contents"),
        ).orderBy("id")
        expected = reader.sql(f"""
            SELECT id, size(items) AS n, array_size(items) AS length, cardinality(lookup) AS entries,
                   map_keys(lookup) AS names, map_values(lookup) AS contents
            FROM {name} ORDER BY id
        """)
        assert projected.schema.simpleString() == expected.schema.simpleString()
        assert [r.asDict(recursive=True) for r in projected.collect()] == [
            r.asDict(recursive=True) for r in expected.collect()
        ]
        counts = {"rows": 12}
        for fn, op, count in ((NF.explode, "explode", 12), (NF.explode_outer, "explode_outer", 18)):
            for column, names in (("items", ("item",)), ("lookup", ("k", "v"))):
                alias = names[0] if len(names) == 1 else "(k, v)"
                control = reader.sql(f"SELECT id, {op}({column}) AS {alias} FROM {name}")
                result = source.select("id", fn(column).alias(*names))
                assert result.schema.simpleString() == control.schema.simpleString()
                # Spark does not promise a global order. Compare complete rows
                # as multisets so nulls and repeated rows both remain visible.
                actual = Counter(json.dumps(r.asDict(recursive=True), sort_keys=True) for r in result.collect())
                reference = Counter(json.dumps(r.asDict(recursive=True), sort_keys=True) for r in control.collect())
                assert actual == reference and sum(actual.values()) == count
                counts[f"{column}_{op}"] = count
    return counts


def verify_position_expansion(catalog: NativeCatalog, spark: SparkSession) -> dict[str, int]:
    """Check evolved child names, ordinal values, nullability and post-expansion ranking."""
    name = "lab.ns.native_collections"
    counts: dict[str, int] = {}
    # Open a fresh JDBC reader after native creation and JVM schema changes.
    reader = spark.newSession()
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        source = native.table(name)
        rank = NF.rank().over(Window.orderBy("id")).alias("r")
        for key, expression, sql, count in (
            ("items", NF.posexplode("items"), "posexplode(items)", 12),
            ("items_outer", NF.posexplode_outer("items"), "posexplode_outer(items)", 18),
            ("lookup", NF.posexplode("lookup"), "posexplode(lookup)", 12),
            ("lookup_outer", NF.posexplode_outer("lookup"), "posexplode_outer(lookup)", 18),
            ("inline", NF.inline("items"), "inline(items)", 12),
            ("inline_outer", NF.inline_outer("items"), "inline_outer(items)", 18),
        ):
            # Rank depends on the number of preceding expanded rows but is
            # deterministic for ties, even if the reader reorders partitions.
            result = source.select("id", rank, expression)
            control = reader.sql(f"SELECT id, rank() OVER (ORDER BY id) AS r, {sql} FROM {name}")
            assert result.schema.simpleString() == control.schema.simpleString()
            assert [f.nullable for f in result.schema.fields] == [f.nullable for f in control.schema.fields]
            actual = Counter(json.dumps(r.asDict(recursive=True), sort_keys=True) for r in result.collect())
            expected = Counter(json.dumps(r.asDict(recursive=True), sort_keys=True) for r in control.collect())
            assert actual == expected and sum(actual.values()) == count
            counts[key] = count
    return counts


def verify_projection_chains(catalog: NativeCatalog, spark: SparkSession) -> dict[str, int]:
    """Compare narrowed aliases and generated structs over the JVM's evolved collection files."""
    name = "lab.ns.native_collections"
    reader = spark.newSession()
    counts = {}
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        source = native.table(name)
        strings = source.select("id", NF.col("lookup").alias("rates"))
        items = source.select("id", NF.posexplode_outer("items").alias("pos", "entry"))
        for label, query, sql, count in (
            (
                "ordered_lookup",
                strings.orderBy(NF.col("id").desc()).select(
                    "id", NF.col("rates")["present"].getField("label").alias("label")
                ),
                f"SELECT id, lookup['present'].label AS label FROM {name} ORDER BY id DESC",
                12,
            ),
            (
                "ordered_sum",
                source.select("id", NF.col("items").alias("basket"))
                .orderBy(NF.col("id").desc())
                .agg(NF.sum(NF.get("basket", 0).getField("quantity")).alias("total")),
                f"SELECT sum(get(items, 0).quantity) AS total FROM (SELECT items FROM {name} ORDER BY id DESC)",
                1,
            ),
            (
                "ranked_position",
                source.select(
                    "id",
                    NF.posexplode_outer("items").alias("p", "entry"),
                    NF.row_number().over(Window.partitionBy("id").orderBy("p")).alias("n"),
                )
                .where(NF.col("n") == 1)
                .select("id", "p", "n", NF.col("entry.quantity").alias("qty")),
                f"SELECT id, p, n, entry.quantity AS qty FROM "
                f"(SELECT id, p, entry, row_number() OVER (PARTITION BY id ORDER BY p) AS n "
                f"FROM {name} LATERAL VIEW OUTER posexplode(items) t AS p, entry) WHERE n = 1",
                12,
            ),
            (
                "ranked_inline",
                source.select(
                    "id",
                    NF.inline_outer("items").alias("qty", "comment", "opt"),
                    NF.rank().over(Window.partitionBy("id").orderBy("qty")).alias("r"),
                ).select("id", "r", "qty"),
                f"SELECT id, rank() OVER (PARTITION BY id ORDER BY qty) AS r, qty "
                f"FROM {name} LATERAL VIEW OUTER inline(items) t AS qty, comment, opt",
                18,
            ),
            (
                "filtered_window",
                source.select("items", NF.row_number().over(Window.orderBy("id")).alias("n"))
                .where(NF.col("n") >= 3)
                .select("n", NF.get("items", 0).getField("quantity").alias("qty")),
                f"SELECT n, get(items, 0).quantity AS qty FROM "
                f"(SELECT items, row_number() OVER (ORDER BY id) AS n FROM {name}) WHERE n >= 3",
                10,
            ),
            (
                "window_over_alias",
                strings.select(
                    NF.rank().over(Window.orderBy("id")).alias("r"),
                    NF.col("rates")["present"].getField("label").alias("label"),
                ),
                f"SELECT rank() OVER (ORDER BY id) AS r, rates['present'].label AS label FROM "
                f"(SELECT id, lookup AS rates FROM {name})",
                12,
            ),
            (
                "inline_quantity",
                source.select("id", NF.inline("items")).select("id", "quantity"),
                f"SELECT id, quantity FROM (SELECT id, inline(items) FROM {name})",
                12,
            ),
            (
                "inline_outer_alias",
                source.select("id", NF.inline_outer("items").alias("qty", "comment", "opt")).select("id", "qty", "opt"),
                f"SELECT id, qty, opt FROM {name} LATERAL VIEW OUTER inline(items) t AS qty, comment, opt",
                18,
            ),
            (
                "aliased_map",
                strings.select("id", NF.col("rates")["present"].getField("label").alias("label")),
                f"SELECT id, rates['present'].label AS label FROM (SELECT id, lookup AS rates FROM {name})",
                12,
            ),
            (
                "expanded_array",
                items.select("id", "pos", NF.col("entry.quantity").alias("quantity")),
                f"SELECT id, pos, entry.quantity AS quantity FROM {name} LATERAL VIEW OUTER posexplode(items) t AS pos, entry",
                18,
            ),
        ):
            expected = reader.sql(sql)
            assert query.schema.simpleString() == expected.schema.simpleString()
            assert [f.nullable for f in query.schema.fields] == [f.nullable for f in expected.schema.fields]
            actual_rows = [tuple(row) for row in query.collect()]
            expected_rows = [tuple(row) for row in expected.collect()]
            assert len(actual_rows) == count
            if label == "ordered_lookup":
                assert actual_rows == expected_rows
            else:
                assert Counter(actual_rows) == Counter(expected_rows)
            counts[label] = count
    return counts


def verify_complex_addition(catalog: NativeCatalog, spark: SparkSession) -> dict[str, int]:
    """Read historical nulls and append complex values from Spark after native schema edits."""
    name, identifier = "lab.ns.complex_addition", "ns.complex_addition"
    original = pa.table({"id": [1]}, schema=pa.schema([pa.field("id", pa.int64(), nullable=False)]))
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        native.createDataFrame(original).writeTo(name).using("iceberg").create()
        base = catalog.inspect(identifier)
        pin = base["snapshot_id"]
        assert pin is not None
        receipt = catalog.evolve_schema(
            identifier,
            [
                {"op": "make_optional", "column": "id"},
                {
                    "op": "add",
                    "column": "events",
                    "type": {
                        "type": "list",
                        "element": {
                            "type": "struct",
                            "fields": [{"name": "labels", "type": {"type": "map", "key": "string", "value": "long"}}],
                        },
                    },
                },
            ],
            expected_table_uuid=base["uuid"],
            expected_snapshot_id=pin,
            expected_schema_id=base["schema_id"],
            commit_id=uuid4(),
        )
        assert receipt.snapshot_id == pin and len(catalog.snapshots(identifier)) == 1
        reader = spark.newSession()
        table = reader.table(name)
        assert table.schema["id"].nullable and table.schema["events"].nullable
        assert [tuple(r) for r in table.collect()] == [(1, None)]
        reader.sql(f"""
            INSERT INTO {name} SELECT CAST(NULL AS BIGINT),
                array(named_struct('labels', map('a', CAST(9 AS BIGINT))))
        """)
        current = native.table(name)
        assert current.count() == 2
        labels = NF.get("events", 0).getField("labels")
        assert [tuple(r) for r in current.select("id", NF.explode(labels)).collect()] == [(None, "a", 9)]
        assert native.read.option("snapshot-id", str(pin)).table(name).toArrow().equals(original)
        assert len(catalog.snapshots(identifier)) == 2
    return {"pinned_rows": 1, "final_rows": 2, "snapshots": 2}


def verify_nested_evolution(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Publish a native schema, write under both revisions and exchange DDL with the JVM."""
    name, identifier = evolution.TABLE, evolution.NAME
    reader = spark.newSession()
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        original = evolution.batch(0, 12, evolved=False)
        native.createDataFrame(original).writeTo(name).using("iceberg").create()
        base = catalog.inspect(identifier)
        pin = base["snapshot_id"]
        assert pin is not None
        files = catalog.files(identifier)
        old = reader.table(name).orderBy("id")
        assert [row.asDict(recursive=True) for row in old.collect()] == original.to_pylist(maps_as_pydicts="strict")
        result = catalog.evolve_schema(
            identifier,
            evolution.CHANGES,
            expected_table_uuid=base["uuid"],
            expected_snapshot_id=pin,
            expected_schema_id=base["schema_id"],
            commit_id=uuid4(),
        )
        assert result.snapshot_id == pin and result.schema_id == base["schema_id"] + 1
        assert catalog.files(identifier) == files and len(catalog.snapshots(identifier)) == 1
        # A reused SQLite JDBC session can retain the earlier pointer after external commits.
        reader = spark.newSession()
        evolved = reader.table(name).orderBy("id")
        expected = evolution.batch(0, 12, evolved=True).to_pylist(maps_as_pydicts="strict")
        assert [row.asDict(recursive=True) for row in evolved.collect()] == expected
        assert native.table(name).schema.simpleString() == evolved.schema.simpleString()
        native.createDataFrame(evolution.batch(12, 16, evolved=True)).writeTo(name).append()
        reader = spark.newSession()
        expected = evolution.batch(0, 16, evolved=True).to_pylist(maps_as_pydicts="strict")
        assert [r.asDict(recursive=True) for r in reader.table(name).orderBy("id").collect()] == expected
        historical = reader.sql(f"SELECT * FROM {name} VERSION AS OF {pin} ORDER BY id")
        assert [r.asDict(recursive=True) for r in historical.collect()] == original.to_pylist(maps_as_pydicts="strict")

        reader.sql(f"ALTER TABLE {name} RENAME COLUMN lookup.value.title TO caption")
        reader.sql(f"ALTER TABLE {name} ADD COLUMN items.element.tag STRING")
        latest = reader.table(name).orderBy("id")
        expected = [r.asDict(recursive=True) for r in latest.collect()]
        assert expected[-1]["lookup"]["k"]["caption"] == "α-15"
        assert expected[-1]["items"][1]["tag"] is None
        current = native.table(name).orderBy("id")
        assert current.schema.simpleString() == latest.schema.simpleString()
        assert [r.asDict(recursive=True) for r in current.collect()] == expected
        native.table(name).where(NF.col("id") == 15).writeTo(name).append()
        reader = spark.newSession()
        assert [r.asDict(recursive=True) for r in reader.table(name).orderBy("id").collect()] == [
            *expected,
            expected[-1],
        ]
        pinned = native.read.option("snapshot-id", str(pin)).table(name)
        assert pinned.orderBy("id").toArrow().equals(original)
        assert len(catalog.snapshots(identifier)) == 3
    return {"changes": len(evolution.CHANGES), "pinned_rows": 12, "final_rows": 17, "snapshots": 3}


def import_unmapped_files(spark: SparkSession, name: str, files: Sequence[Path]) -> None:
    """Register external Parquet using Iceberg Java without assigning IDs or rewriting rows."""
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = ice.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    append = table.newAppend()
    for path in files:
        parquet = pq.ParquetFile(path)
        # Check physical leaves, including collections, rather than assuming writer settings worked.
        assert all(
            "field_id=-1" in line
            for line in str(parquet.schema).splitlines()
            if "optional" in line or "required" in line
        )
        append.appendFile(
            ice.DataFiles.builder(table.spec())
            .withPath(path.as_uri())
            .withFormat("parquet")
            .withRecordCount(parquet.metadata.num_rows)
            .withFileSizeInBytes(path.stat().st_size)
            .build()
        )
    append.commit()


def verify_legacy_name_mapping(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Import real Spark Parquet without IDs, evolve mapped names, and exchange complex writes."""
    name, identifier = legacy.TABLE, legacy.NAME
    spark = spark.newSession()
    spark.sql(f"CREATE TABLE {name} ({legacy.DDL}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = ice.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    mapping = ice.mapping.NameMappingParser.toJson(ice.mapping.MappingUtil.create(table.schema()))
    table.updateProperties().set("schema.name-mapping.default", mapping).commit()
    directory = local_table_directory(catalog, table.location()) / "data" / "legacy"
    original = evolution.batch(0, 12, evolved=False)
    source = spark.createDataFrame(original.to_pylist(maps_as_pydicts="strict"), legacy.DDL)
    source.coalesce(2).write.option("parquet.field.id.write.enabled", "false").parquet(str(directory))
    files = sorted(directory.glob("*.parquet"))
    assert files
    import_unmapped_files(spark, name, files)
    reader = spark.newSession()
    assert [r.asDict(recursive=True) for r in reader.table(name).orderBy("id").collect()] == original.to_pylist(
        maps_as_pydicts="strict"
    )
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        base = catalog.inspect(identifier)
        pin = base["snapshot_id"]
        assert pin is not None
        assert native.table(name).orderBy("id").toArrow().to_pylist(maps_as_pydicts="strict") == original.to_pylist(
            maps_as_pydicts="strict"
        )
        old_files = catalog.files(identifier)
        receipt = catalog.evolve_schema(
            identifier,
            legacy.CHANGES,
            expected_table_uuid=base["uuid"],
            expected_snapshot_id=pin,
            expected_schema_id=base["schema_id"],
            commit_id=uuid4(),
        )
        assert receipt.snapshot_id == pin and catalog.files(identifier) == old_files
        expected = legacy.batch(0, 12).to_pylist(maps_as_pydicts="strict")
        reader = spark.newSession()
        view = reader.table(name).orderBy("id")
        assert [r.asDict(recursive=True) for r in view.collect()] == expected
        assert native.table(name).schema.simpleString() == view.schema.simpleString()
        assert [r.asDict(recursive=True) for r in native.table(name).orderBy("id").collect()] == expected
        # A second producer knows only the renamed schema. Its files have no IDs.
        # Both generations of physical names must resolve in the same snapshot.
        external = directory / "arrow-renamed.parquet"
        pq.write_table(legacy.batch(12, 16), external, row_group_size=2)
        import_unmapped_files(reader, name, [external])
        mapped_pin = catalog.inspect(identifier)["snapshot_id"]
        assert mapped_pin is not None and mapped_pin != pin
        mapped = legacy.batch(0, 16).to_pylist(maps_as_pydicts="strict")
        assert native.table(name).orderBy("id").toArrow().to_pylist(maps_as_pydicts="strict") == mapped
        assert [r.asDict(recursive=True) for r in spark.newSession().table(name).orderBy("id").collect()] == mapped
        native.createDataFrame(legacy.batch(16, 20)).writeTo(name).append()
        reader = spark.newSession()
        expected = legacy.batch(0, 20).to_pylist(maps_as_pydicts="strict")
        assert [r.asDict(recursive=True) for r in reader.table(name).orderBy("id").collect()] == expected
        reader.sql(f"ALTER TABLE {name} RENAME COLUMN items.element.extra.labels TO attributes")
        reader.sql(f"ALTER TABLE {name} ADD COLUMN lookup.value.history.element.tag STRING")
        reader = spark.newSession()
        expected = [r.asDict(recursive=True) for r in reader.table(name).orderBy("id").collect()]
        assert expected[-1]["items"][1]["extra"]["attributes"]["雪"] == 2**34 + 19
        assert expected[-1]["lookup"]["k"]["history"][1]["tag"] is None
        actual = native.table(name).orderBy("id")
        assert actual.schema.simpleString() == reader.table(name).schema.simpleString()
        assert [r.asDict(recursive=True) for r in actual.collect()] == expected
        native.table(name).where(NF.col("id") == 19).writeTo(name).append()
        reader = spark.newSession()
        assert [r.asDict(recursive=True) for r in reader.table(name).orderBy("id").collect()] == [
            *expected,
            expected[-1],
        ]
        assert native.read.option("snapshot-id", str(pin)).table(name).orderBy("id").toArrow().to_pylist(
            maps_as_pydicts="strict"
        ) == original.to_pylist(maps_as_pydicts="strict")
        assert [
            r.asDict(recursive=True)
            for r in reader.sql(f"SELECT * FROM {name} VERSION AS OF {pin} ORDER BY id").collect()
        ] == original.to_pylist(maps_as_pydicts="strict")
        assert (
            native.read.option("snapshot-id", str(mapped_pin))
            .table(name)
            .orderBy("id")
            .toArrow()
            .to_pylist(maps_as_pydicts="strict")
            == mapped
        )
        assert [
            r.asDict(recursive=True)
            for r in reader.sql(f"SELECT * FROM {name} VERSION AS OF {mapped_pin} ORDER BY id").collect()
        ] == mapped
        assert len(catalog.snapshots(identifier)) == 4
    return {
        "legacy_files": len(files),
        "legacy_rows": 12,
        "arrow_rows": 4,
        "native_changes": len(legacy.CHANGES),
        "spark_changes": 2,
        "final_rows": 21,
        "snapshots": 4,
        "parquet_field_ids": False,
    }


def verify_nested_writer(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Read native nested files and metrics in the JVM, then append with Spark."""
    name = "lab.ns.native_nested_writer"
    identifier = "ns.native_nested_writer"
    details = pa.struct([pa.field("code", pa.int64(), nullable=False), ("label", pa.string())])
    item = pa.struct([("qty", pa.int64()), ("note", pa.string())])
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("region", pa.string()),
            ("details", details),
            ("items", pa.list_(item)),
            ("lookup", pa.map_(pa.string(), pa.list_(pa.int64()))),
        ]
    )
    rows = [
        {
            "id": i,
            "region": "east" if i % 2 else "west",
            "details": None if i % 4 == 0 else {"code": i, "label": None if i % 3 else f"雪-{i}"},
            "items": None if i % 4 == 0 else [] if i % 4 == 1 else [None, {"qty": i, "note": "café"}],
            "lookup": None if i % 4 == 1 else {} if i % 4 == 2 else {"z": None, "x": [], "a": [i, None]},
        }
        for i in range(16)
    ]
    data = pa.Table.from_pylist(rows, schema=schema)
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        native.createDataFrame(data.slice(0, 12)).writeTo(name).using("iceberg").partitionedBy("region").create()
        pin = catalog.inspect(identifier)["snapshot_id"]
        assert pin is not None
        commit = str(uuid4())
        for width in (3, 1):
            part = native.createDataFrame(pa.Table.from_batches(data.slice(12).to_batches(max_chunksize=width)))
            part.writeTo(name).option("qengine.commit-id", commit).append()
        assert len(catalog.snapshots(identifier)) == 2

    reader = spark.newSession()
    history = reader.read.option("versionAsOf", str(pin)).table(name)
    assert [r.asDict(recursive=True) for r in history.orderBy("id").collect()] == rows[:12]
    assert [r.asDict(recursive=True) for r in reader.table(name).orderBy("id").collect()] == rows
    files = (
        reader.table(f"{name}.files")
        .select("record_count", "column_sizes", "value_counts", "null_value_counts", "lower_bounds", "upper_bounds")
        .collect()
    )
    assert sum(f.record_count for f in files) == len(rows)
    for file in files:
        assert set(file.column_sizes) == {1, 2, 4, 5, 8, 9, 11, 13}
        assert file.value_counts == dict.fromkeys([1, 2, 4, 5], file.record_count)
        assert set(file.null_value_counts) == {1, 2, 4, 5}
        assert set(file.lower_bounds) == set(file.upper_bounds) <= {1, 2, 4, 5}
    assert sum(f.null_value_counts[4] for f in files) == 4
    assert sum(f.null_value_counts[5] for f in files) == 12

    reader.table(name).where("id = 3").withColumn("id", F.lit(100).cast("long")).writeTo(name).append()
    with Session() as engine:
        engine.register_catalog("lab", catalog)
        current = engine.read.iceberg(name).orderBy("id").toArrow()
        assert current.to_pylist(maps_as_pydicts="strict") == [*rows, dict(rows[3], id=100)]
        pinned = engine.read.iceberg(name, snapshot_id=pin).orderBy("id").toArrow()
        assert pinned.equals(data.slice(0, 12))
    assert len(catalog.snapshots(identifier)) == 3
    return {"native_rows": len(rows), "files": len(files), "pinned_rows": 12, "after_spark": current.num_rows}


def verify_partitioned_writer(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Let Java Iceberg prune native buckets and add files under the native writer spec."""
    name = "lab.ns.native_partitioned"
    spark = spark.newSession()
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        native.createDataFrame(FIRST, DDL).writeTo(name).using("iceberg").partitionedBy(
            NF.bucket(16, "customer_id")
        ).create()
        before = native.table(name)
        initial = current_snapshot_id(spark, name)
        assert_rows(FIRST, spark.table(name).collect())
        for predicate, key in (("customer_id = 1", 1), ("customer_id IS NULL", None)):
            assert_rows((row for row in FIRST if row[0] == key), spark.table(name).where(predicate).collect())
        spark.createDataFrame(ADDED, DDL).coalesce(1).writeTo(name).append()
        after = current_snapshot_id(spark, name)
        assert initial != after
        assert_rows(FIRST, before.collect())
        assert_rows(FIRST + ADDED, native.table(name).collect())
        assert_rows(
            (row for row in FIRST + ADDED if row[0] == 1),
            native.table(name).filter(NF.col("customer_id") == 1).collect(),
        )
        sql = verify_sql_writes(spark, native, name)
        dynamic = verify_dynamic_overwrite(spark.newSession(), native, name, after)
        decimal_snapshot = verify_decimal_partitions(spark, native)
        return {
            "table": name,
            "native_snapshot_id": initial,
            "spark_append_snapshot_id": after,
            "rows": len(FIRST + ADDED),
            "dynamic_overwrite": dynamic,
            "sql_snapshots": sql["native_snapshot_ids"],
            "sql_writes": sql,
            "decimal_snapshot": decimal_snapshot,
        }


def verify_decimal_partitions(spark: SparkSession, native: NativeSparkSession) -> int:
    """Check signed decimal Avro partition values with Java filtering and replacement."""
    name = "lab.ns.decimal_partitions"
    ddl = "price DECIMAL(12, 2), id BIGINT"
    debit, credit = Decimal("-0.01"), Decimal("1.28")
    native.createDataFrame([(debit, 1), (credit, 2), (None, 3)], ddl).writeTo(name).partitionedBy("price").create()
    native.createDataFrame([(debit, 4)], ddl).writeTo(name).overwritePartitions()
    reader = spark.newSession()
    assert_rows([(debit, 4)], reader.table(name).where("price = -0.01").collect())
    assert_rows([(credit, 2)], reader.table(name).where("price = 1.28").collect())
    reader.createDataFrame([(credit, 5)], ddl).writeTo(name).overwritePartitions()
    expected = [(debit, 4), (credit, 5), (None, 3)]
    assert_rows(expected, native.table(name).collect())
    assert_rows(expected, reader.table(name).collect())
    return current_snapshot_id(reader, name)


def sql_partition_inventory(
    spark: SparkSession,
    name: str,
    *,
    column: str = "customer_id",
    partition_field: str = "customer_id_bucket",
    transform: str = "bucket[16]",
) -> tuple[Counter[tuple[object, ...]], int]:
    """Associate Spark-read physical rows with each manifest's declared partition."""
    assert spark._jvm is not None
    java = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    java.refresh()
    assert java.operations().current().formatVersion() == 2
    source_id = java.schema().findField(column).fieldId()
    assert source_id == (1 if column == "customer_id" else 2)
    spec = java.spec()
    assert spec.specId() == 0 and spec.fields().size() == 1
    field = spec.fields().get(0)
    assert (field.sourceId(), field.fieldId(), field.name(), str(field.transform())) == (
        source_id,
        1000,
        partition_field,
        transform,
    )
    files = spark.sql(f"SELECT content, spec_id, file_path, record_count, partition FROM {name}.files").collect()
    assert files and all(file.content == 0 and file.spec_id == 0 for file in files)
    partitions = {file.file_path: file.partition[partition_field] for file in files}
    if transform == "bucket[16]":
        assert all(bucket is None or 0 <= bucket < 16 for bucket in partitions.values())
    rows = spark.sql(f"SELECT customer_id, amount, _file FROM {name}").collect()
    assert Counter(row[2] for row in rows) == Counter({file.file_path: file.record_count for file in files})
    return Counter((partitions[row[2]], row.customer_id, row.amount) for row in rows), len(files)


def verify_sql_truncate(spark: SparkSession, native: NativeSparkSession, source: str) -> dict[str, object]:
    """Compare numeric truncation, including its negative floor, with Spark SQL CTAS."""
    target, control = "lab.ns.native_sql_truncate", "lab.ns.spark_sql_truncate_control"
    statement = f"CREATE TABLE {{target}} USING iceberg PARTITIONED BY (truncate(10, amount)) AS SELECT * FROM {source}"
    native.sql(statement.format(target=target))
    reader = spark.newSession()
    reader.sql(statement.format(target=control))
    inventories = {}
    counts = {}
    ids = {}
    for name in (target, control):
        ids[name] = current_snapshot_id(reader, name)
        assert_rows(FIRST + ADDED, reader.table(name).collect())
        inventories[name], counts[name] = sql_partition_inventory(
            reader, name, column="amount", partition_field="amount_trunc", transform="truncate[10]"
        )
    assert inventories[target] == inventories[control]
    assert {row[0] for row in inventories[target]} == {None, -10, 0, 10}
    assert_rows(FIRST + ADDED, native.table(target).collect())
    return {
        "table": target,
        "spark_control": control,
        "partition_transform": "truncate[10]",
        "partition_field": "amount_trunc",
        "partition_values": [None, -10, 0, 10],
        "native_snapshot_id": ids[target],
        "spark_snapshot_id": ids[control],
        "rows": len(FIRST + ADDED),
        "files": counts,
    }


def verify_sql_by_name_omission(
    spark: SparkSession, native: NativeSparkSession, source: str, target: str, control: str
) -> dict[str, object]:
    """Spark 4 fills an omitted nullable BY NAME field with NULL. QEngine still rejects it before publication."""
    statement = f"INSERT INTO {{target}} BY NAME SELECT customer_id FROM {source}"
    for name in (target, control):
        assert spark.table(name).schema["amount"].nullable
    before = current_snapshot_id(spark, target), len(spark.table(f"{target}.snapshots").collect())
    try:
        native.sql(statement.format(target=target))
    except ValueError as exc:
        assert str(exc) == "INSERT BY NAME SELECT omits a target column"
    else:
        raise AssertionError("Native BY NAME must reject an omitted nullable target field")
    assert (current_snapshot_id(spark, target), len(spark.table(f"{target}.snapshots").collect())) == before

    head = current_snapshot_id(spark, control)
    previous = [tuple(row) for row in spark.table(control).select("customer_id", "amount").collect()]
    spark.sql(statement.format(target=control))
    appended = current_snapshot_id(spark, control)
    summary = spark.sql(f"SELECT parent_id, operation FROM {control}.snapshots WHERE snapshot_id = {appended}")
    assert [tuple(row) for row in summary.collect()] == [(head, "append")]
    added = [(row.customer_id, None) for row in spark.table(source).select("customer_id").collect()]
    assert added
    assert_rows(previous + added, spark.table(control).select("customer_id", "amount").collect())
    return {
        "nullable_column": "amount",
        "spark": "appended NULL",
        "spark_snapshot_id": appended,
        "native": "rejected",
        "native_snapshot_unchanged": True,
    }


def verify_sql_writes(spark: SparkSession, native: NativeSparkSession, source: str) -> dict[str, object]:
    """Run identical SQL in native and JVM Spark, including reordered BY NAME fields."""
    target, control = "lab.ns.native_sql", "lab.ns.spark_sql_control"
    revisions: list[tuple[str, str, set[int | None]]] = [
        (
            "CREATE TABLE {target} USING iceberg PARTITIONED BY (bucket(16, customer_id)) "
            f"AS SELECT * FROM {source} WHERE customer_id = 1",
            "append",
            {1},
        ),
        (
            "INSERT INTO {target} (amount, customer_id) "
            f"SELECT amount, customer_id FROM {source} WHERE customer_id = 2",
            "append",
            {1, 2},
        ),
        (
            f"INSERT INTO {{target}} BY NAME SELECT amount, customer_id FROM {source} WHERE customer_id = 4",
            "append",
            {1, 2, 4},
        ),
        (
            f"INSERT INTO TABLE {{target}} BY NAME SELECT amount, customer_id FROM {source} WHERE customer_id = 3",
            "append",
            {1, 2, 3, 4},
        ),
        (
            f"INSERT OVERWRITE {{target}} BY NAME SELECT amount, customer_id FROM {source} WHERE customer_id IS NULL",
            "overwrite",
            {None},
        ),
    ]
    ids: dict[str, list[int]] = {target: [], control: []}
    pins = []
    expected_revisions = []
    files: list[dict[str, int]] = []
    reader = spark.newSession()
    for statement, _, keys in revisions:
        native.sql(statement.format(target=target))
        # Release JDBC read state before inspecting a foreign native commit.
        reader = reader.newSession()
        reader.sql(statement.format(target=control))
        expected = [item for item in FIRST + ADDED if item[0] in keys]
        expected_revisions.append(expected)
        pins.append(native.table(target))
        assert_rows(expected, pins[-1].collect())
        inventories = {}
        counts = {}
        for name in (target, control):
            ids[name].append(current_snapshot_id(reader, name))
            assert_rows(expected, reader.table(name).collect())
            inventories[name], counts[name] = sql_partition_inventory(reader, name)
        # Spark's own bucket writer is the reference for nulls, signed values,
        # duplicate rows and the physical partition assigned to each row.
        assert inventories[target] == inventories[control]
        files.append(counts)
    for pin, expected in zip(pins, expected_revisions, strict=True):
        assert_rows(expected, pin.collect())
    for name in (target, control):
        history = reader.sql(f"SELECT snapshot_id, parent_id, operation FROM {name}.snapshots").collect()
        assert len(history) == len(revisions)
        by_id = {row.snapshot_id: row for row in history}
        assert reader._jvm is not None
        java = reader._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(reader._jsparkSession, name)
        for index, ((_, operation, _), snapshot_id, expected) in enumerate(
            zip(revisions, ids[name], expected_revisions, strict=True)
        ):
            row = by_id[snapshot_id]
            assert row.parent_id == (ids[name][index - 1] if index else None)
            assert row.operation == operation
            assert java.snapshot(snapshot_id).sequenceNumber() == index + 1
            historical = reader.read.option("versionAsOf", str(snapshot_id)).table(name)
            assert historical.schema.simpleString() == "struct<customer_id:bigint,amount:bigint>"
            assert_rows(expected, historical.collect())
        assert current_snapshot_id(reader, name) == ids[name][-1]
        assert {row.snapshot_id for row in reader.table(f"{name}.history").collect()} == set(ids[name])
    return {
        "table": target,
        "spark_control": control,
        "partition_transform": "bucket[16]",
        "native_snapshot_ids": ids[target],
        "spark_snapshot_ids": ids[control],
        "operations": [operation for _, operation, _ in revisions],
        "rows": [len(expected) for expected in expected_revisions],
        "files": files,
        "spark_by_name_sql": True,
        "missing_nullable_by_name": verify_sql_by_name_omission(reader, native, source, target, control),
        "truncate": verify_sql_truncate(reader, native, source),
    }


def verify_dynamic_overwrite(
    spark: SparkSession, native: NativeSparkSession, name: str, base: int
) -> dict[str, object]:
    """Compare native touched buckets with a separately partitioned Java Iceberg control."""
    control = "lab.ns.spark_dynamic_control"
    spark.sql(
        f"CREATE TABLE {control} USING iceberg PARTITIONED BY (bucket(16, customer_id)) "
        f"TBLPROPERTIES ('format-version'='2') AS SELECT * FROM {name}"
    )
    pinned = native.table(name)
    changes = [(1, 71), (1, 71), (None, 73)]
    spark.createDataFrame(changes, DDL).writeTo(control).overwritePartitions()
    expected = [tuple(row) for row in spark.table(control).collect()]
    assert len(expected) > len(changes)
    op = str(uuid4())
    writer = native.createDataFrame(changes, DDL).writeTo(name).option("qengine.commit-id", op)
    writer.overwritePartitions()
    # Discard the JDBC client that opened a read transaction before the native commit.
    spark = spark.newSession()
    head = current_snapshot_id(spark, name)
    assert base != head
    assert_rows(expected, spark.table(name).collect())
    assert_rows(expected, native.table(name).collect())
    assert_rows(FIRST + ADDED, pinned.collect())
    assert_rows(FIRST + ADDED, spark.read.option("versionAsOf", str(base)).table(name).collect())
    summary = spark.sql(f"SELECT parent_id, operation FROM {name}.snapshots WHERE snapshot_id = {head}").collect()
    assert [tuple(row) for row in summary] == [(base, "overwrite")]
    writer.overwritePartitions()
    native.table(name).limit(0).writeTo(name).overwritePartitions()
    spark = spark.newSession()
    assert current_snapshot_id(spark, name) == head
    # A subsequent Spark rewrite must see the same retained and superseded files.
    next_batch = spark.createDataFrame([(1, 81)], DDL)
    next_batch.writeTo(name).overwritePartitions()
    next_batch.writeTo(control).overwritePartitions()
    final = current_snapshot_id(spark, name)
    assert final not in (base, head)
    assert_rows((tuple(row) for row in spark.table(control).collect()), native.table(name).collect())
    return {"base": base, "native": head, "spark": final, "rows": len(expected), "commit_id": op}


def round_trip(root: Path, jars: Sequence[Path]) -> None:
    catalog = NativeCatalog.local(root / "catalog", name="lab", write_namespaces=["ns"])
    catalog.create_namespace("ns")
    # SQLite's default journal blocks the native commit behind JDBC readers
    # retained in Spark's connection pool. WAL permits those readers to finish.
    with closing(sqlite3.connect(root / "catalog" / "catalog.db", autocommit=True)) as conn:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    profiles: dict[str, dict[str, object]] = {}
    with classic(root, jars) as spark, Session(batch_size=2) as engine:
        engine.register_catalog("lab", catalog)
        # Start the independent tag writer before other sessions advance SQLite's WAL.
        # A pooled JDBC reader from a prior native commit cannot upgrade its stale snapshot.
        retention = verify_retention(catalog, spark.newSession())
        statistics_inventory = verify_statistics_inventory(catalog, spark.newSession())
        assert "ns" in {row.namespace for row in spark.sql("SHOW NAMESPACES IN lab").collect()}
        spark.sql(f"""
            CREATE TABLE {TABLE} ({DDL}) USING iceberg
            TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read',
                           'write.distribution-mode'='none')
        """)
        spark.createDataFrame(FIRST, DDL).coalesce(2).writeTo(TABLE).append()
        assert spark._jvm is not None
        before = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, TABLE)
        assert before.operations().current().formatVersion() == 2
        first_id = current_snapshot_id(spark, TABLE)
        pinned = engine.read.iceberg(TABLE, reader="arrow", max_stage_bytes=2 << 20)
        first_view = verify_native(engine, spark, first_id, FIRST, profiles)
        mapped = map_sql(
            first_view.repartition(2),
            "SELECT customer_id, amount FROM input WHERE amount > 0",
            output_schema=DDL,
            max_stage_bytes=2 << 20,
            evidence_dir=root / "bridge-attempts",
        )
        actual = mapped.groupBy("customer_id").sum("amount")
        expected = first_view.where(F.col("amount") > 0).groupBy("customer_id").sum("amount")
        assert actual.schema == expected.schema
        assert_rows([(1, 4), (2, 5), (None, 8)], actual.collect())
        assert_rows([(1, 4), (2, 5), (None, 8)], expected.collect())
        bridge_plan = actual._jdf.queryExecution().executedPlan().toString()
        assert "MapInArrow" in bridge_plan and "Exchange hashpartitioning" in bridge_plan

        commit_id = uuid4()
        data = pa.Table.from_pylist([dict(zip(SCHEMA.names, row)) for row in ADDED], schema=SCHEMA)
        written = engine.createDataFrame(data).write.iceberg(
            TABLE,
            mode="append",
            expected_snapshot_id=first_id,
            commit_id=commit_id,
        )
        # Start a fresh catalog client after the foreign commit to release JDBC read state.
        spark = spark.newSession()
        added_id = current_snapshot_id(spark, TABLE)
        assert added_id != first_id and written.snapshot_id == added_id, (first_id, added_id, written)
        verify_native(engine, spark, added_id, FIRST + ADDED, profiles)
        assert_rows(FIRST + ADDED, spark.table(TABLE).collect())

        spark.sql(f"DELETE FROM {TABLE} WHERE customer_id = 2 AND amount = 5")
        deleted_id = current_snapshot_id(spark, TABLE)
        assert deleted_id not in (first_id, added_id)
        deletes = {
            row.file_path
            for row in spark.sql(f"SELECT file_path FROM {TABLE}.delete_files WHERE content = 1").collect()
        }
        assert deletes, "Spark must publish actual position-delete files"
        deleted_view = verify_native(engine, spark, deleted_id, SURVIVORS, profiles)
        projected = engine.read.iceberg(
            TABLE, snapshot_id=deleted_id, reader="native", columns=["amount"], predicate=QF.col("customer_id") == 2
        )
        expected = deleted_view.where(F.col("customer_id") == 2).select("amount")
        assert_rows([(7,)], expected.collect())
        assert_rows([(7,)], (row.values() for row in projected.toArrow().to_pylist()))
        assert engine.read.iceberg(TABLE, snapshot_id=deleted_id, reader="native").count() == len(SURVIVORS)
        profiles[f"{deleted_id}/native_projected"] = projected.profile()
        assert_rows(FIRST, (row.values() for row in pinned.toArrow().to_pylist()))
        verify_native(engine, spark, first_id, FIRST, profiles)
        verify_native(engine, spark, added_id, FIRST + ADDED, profiles)
        same_commit_id = verify_same_commit(engine, catalog, spark, profiles)
        equality_id = verify_equality_deletes(engine, catalog, spark, profiles)
        writer_v2 = verify_writer_v2(engine, catalog, spark, profiles)
        nested_struct = verify_nested_struct_projection(engine, catalog, spark, profiles)
        collections = verify_collection_projection(engine, catalog, spark, profiles)
        assert spark._jvm is not None
        report = {
            "spark": spark.version,
            "application_id": spark.sparkContext.applicationId,
            "java": spark._jvm.System.getProperty("java.version"),
            "catalog": "lab",
            "jars_sha256": {jar.name: sha256(jar.read_bytes()).hexdigest() for jar in jars},
            "commit_id": str(commit_id),
            "write_receipt": asdict(written),
            "snapshot_ids": [first_id, added_id, deleted_id],
            "same_commit_delete_snapshot_id": same_commit_id,
            "equality_delete_snapshot_id": equality_id,
            "retention_inventory": retention,
            "statistics_inventory": statistics_inventory,
            "native_writer_v2": writer_v2,
            "row_mutations": verify_row_mutations(catalog, spark),
            "selective_mutations": verify_selective_mutations(catalog, spark),
            "updates": verify_updates(catalog, spark),
            "sql_merge": verify_sql_merge(catalog, spark),
            "composite_merge": verify_composite_merge(catalog, spark),
            "merge_spec_evolution": verify_merge_spec_evolution(catalog, spark),
            "merge_transforms": verify_merge_transforms(catalog, spark),
            "native_nested_struct": nested_struct,
            "native_collections": collections,
            "native_collection_lookups": verify_collection_lookups(catalog, spark),
            "native_expansion": verify_collection_expansion(catalog, spark),
            "native_position_expansion": verify_position_expansion(catalog, spark),
            "native_projection_chains": verify_projection_chains(catalog, spark),
            "native_complex_addition": verify_complex_addition(catalog, spark),
            "native_nested_evolution": verify_nested_evolution(catalog, spark),
            "legacy_name_mapping": verify_legacy_name_mapping(catalog, spark),
            "native_partition_skew": verify_partition_skew(catalog, spark),
            "native_nested_writer": verify_nested_writer(catalog, spark),
            "partitioned_writer_v2": verify_partitioned_writer(catalog, spark),
            "repeated_compaction": verify_repeated_compaction(catalog, engine, spark),
            "history": [
                row.snapshot_id
                for row in spark.sql(f"SELECT snapshot_id FROM {TABLE}.history ORDER BY made_current_at").collect()
            ],
            "position_delete_files": sorted(deletes),
            "bridge_plan": bridge_plan,
            "qengine_profiles": profiles,
            "expected_rows": {"spark_append": FIRST, "qengine_append": FIRST + ADDED, "spark_delete": SURVIVORS},
        }
    (root / "verification.json").write_text(json.dumps(report, indent=2, default=str) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="New directory for the catalog and evidence")
    parser.add_argument("--iceberg-jar", required=True, type=Path)
    parser.add_argument("--sqlite-jar", required=True, type=Path)
    args = parser.parse_args()
    root = args.output.resolve()
    jars = [args.iceberg_jar.resolve(strict=True), args.sqlite_jar.resolve(strict=True)]
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    root.mkdir(parents=True)
    (root / "events").mkdir()
    round_trip(root, jars)
    print(root / "verification.json")


if __name__ == "__main__":
    main()
