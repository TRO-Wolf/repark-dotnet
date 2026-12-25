"""Native Iceberg publication, replay and append ranges through the public Python APIs."""

from __future__ import annotations

import sys
from pathlib import Path
from uuid import uuid4

import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, SchemaReceipt, WriteReceipt
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F

_TABLE = "lab.sales.orders"


def test_native_writer_v2_and_historical_recovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        initial = spark.createDataFrame([(1, "one"), (2, "two")], ["id", "value"])
        initial.writeTo(_TABLE).using("iceberg").tableProperty("format-version", "2").create()
        before = spark.table(_TABLE)
        extra = spark.createDataFrame([("three", 3)], ["value", "id"])
        operation = uuid4()
        extra.writeTo(_TABLE).option("repark.commit-id", str(operation)).append()
        after = spark.table(_TABLE)
        assert before.count() == 2
        assert [list(r) for r in after.orderBy("id").collect()] == [[1, "one"], [2, "two"], [3, "three"]]
        proof = catalog.reconcile("sales.orders", operation)
        assert isinstance(proof, WriteReceipt) and proof.rows == 1
        initial.writeTo(_TABLE).overwrite(F.lit(True))
        extra.writeTo(_TABLE).option("repark.commit-id", str(operation)).append()
        assert spark.table(_TABLE).count() == 2
        assert after.count() == 3
        with pytest.raises(IcebergConflict):
            initial.writeTo(_TABLE).option("repark.commit-id", str(operation)).append()
        with pytest.raises(IcebergConflict):
            initial.writeTo(_TABLE).create()
        initial.filter(F.col("id") > 1).writeTo(_TABLE).overwrite(F.col("id") > 1)
        assert [list(r) for r in spark.table(_TABLE).orderBy("id").collect()] == [[1, "one"], [2, "two"]]
        with pytest.raises(PermissionError):
            initial.writeTo("lab.other.orders").create()


def test_native_receipts_and_append_range(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales", if_not_exists=True)
    with Session() as engine:
        engine.register_catalog("lab", catalog)
        first = engine.createDataFrame({"id": [1, 2]})
        start = first.write.iceberg(_TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4())
        assert start.status == "committed" and start.snapshot_id is not None
        new_rows = engine.createDataFrame({"id": [4, 4, 5]})
        op = uuid4()
        finish = new_rows.write.iceberg(_TABLE, mode="append", expected_snapshot_id=start.snapshot_id, commit_id=op)
        assert finish.snapshot_id is not None and finish.rows == 3
        replay = new_rows.write.iceberg(_TABLE, mode="append", expected_snapshot_id=start.snapshot_id, commit_id=op)
        assert replay.status == "replayed" and replay.snapshot_id == finish.snapshot_id
        result = engine.read.iceberg_appends(
            _TABLE,
            table_uuid=start.table_uuid,
            after_snapshot_id=start.snapshot_id,
            through_snapshot_id=finish.snapshot_id,
        )
        assert result.collect() == [{"id": 4}, {"id": 4}, {"id": 5}]
        assert (
            engine.read.iceberg_appends(
                _TABLE,
                table_uuid=start.table_uuid,
                after_snapshot_id=finish.snapshot_id,
                through_snapshot_id=finish.snapshot_id,
            ).count()
            == 0
        )
        with pytest.raises(IcebergConflict):
            first.write.iceberg(_TABLE, mode="append", expected_snapshot_id=start.snapshot_id, commit_id=uuid4())
        with pytest.raises(CommitUnknown):
            catalog.reconcile("sales.orders", uuid4())
        with pytest.raises(QueryError):
            first.write.iceberg(
                _TABLE, mode="append", expected_snapshot_id=finish.snapshot_id, commit_id=uuid4(), max_stage_bytes=1
            )
        assert engine.table(_TABLE).count() == 5


def test_builder_grants_are_explicit(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.config(
        map={
            "spark.sql.catalog.lab.type": "sqlite",
            "spark.sql.catalog.lab.warehouse": str(tmp_path / "warehouse"),
            "spark.sql.catalog.lab.write-namespaces": "sales",
        }
    ).create() as spark:
        spark.range(4).writeTo(_TABLE).create()
        assert spark.table(_TABLE).count() == 4
    with SparkSession.builder.create() as readonly:
        readonly.register_catalog("lab", NativeCatalog.local(tmp_path, name="lab"))
        with pytest.raises(PermissionError):
            readonly.range(1).writeTo(_TABLE).append()
        assert readonly.table(_TABLE).count() == 4


def test_native_schema_only_commit_preserves_ids_and_replays(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1, "a"), (2, "b")], ["id", "value"]).writeTo(_TABLE).create()
        pinned = spark.table(_TABLE)
        before = catalog.inspect("sales.orders")
        files = set(tmp_path.rglob("*.parquet"))
        op = uuid4()

        def evolve() -> SchemaReceipt:
            return catalog.evolve_schema(
                "sales.orders",
                [
                    {"op": "rename", "column": "value", "to": "note"},
                    {"op": "add", "column": "status", "type": "string"},
                    {"op": "move_after", "column": "status", "relative_to": "id"},
                ],
                expected_table_uuid=before["uuid"],
                expected_snapshot_id=before["snapshot_id"],
                expected_schema_id=before["schema_id"],
                commit_id=op,
            )

        proof = evolve()
        assert proof.status == "committed" and proof.schema_id != before["schema_id"]
        assert proof.snapshot_id == before["snapshot_id"]
        assert catalog.inspect("sales.orders")["history"] == before["history"]
        assert files == set(tmp_path.rglob("*.parquet"))
        assert pinned.columns == ["id", "value"]
        assert [list(r) for r in spark.table(_TABLE).orderBy("id").collect()] == [[1, None, "a"], [2, None, "b"]]
        current = catalog.inspect_snapshot("sales.orders")
        assert [f["field_id"] for f in current["schema"]["fields"]] == [1, 3, 2]
        old = catalog.inspect_snapshot("sales.orders", snapshot_id=proof.snapshot_id)
        assert [f["name"] for f in old["schema"]["fields"]] == ["id", "value"]
        assert evolve().status == "replayed"
        recovered = catalog.reconcile("sales.orders", op)
        assert isinstance(recovered, SchemaReceipt) and recovered.schema_id == proof.schema_id
        with pytest.raises(IcebergConflict):
            catalog.evolve_schema(
                "sales.orders",
                [{"op": "drop", "column": "note"}],
                expected_table_uuid=before["uuid"],
                expected_snapshot_id=proof.snapshot_id,
                expected_schema_id=before["schema_id"],
                commit_id=uuid4(),
            )
        noop = catalog.evolve_schema(
            "sales.orders",
            [{"op": "move_first", "column": "id"}],
            expected_table_uuid=before["uuid"],
            expected_snapshot_id=proof.snapshot_id,
            expected_schema_id=proof.schema_id,
            commit_id=uuid4(),
        )
        assert noop.status == "unchanged" and catalog.reconcile("sales.orders", noop.commit_id) == noop


def test_partitioned_writer_v2_creates_one_atomic_revision(tmp_path: Path) -> None:
    from datetime import date

    from repark_dotnet.iceberg import Catalog

    catalog = Catalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        operation = str(uuid4())
        rows = [(1, "west", date(2024, 1, 1)), (2, "west", date(2024, 1, 2)), (3, "east", None)]
        frame = spark.createDataFrame(rows, "id LONG, region STRING, sold DATE")
        writer = frame.writeTo(_TABLE).using("iceberg").option("repark.commit-id", operation)
        writer.partitionedBy("region", F.days("sold"), F.bucket(16, F.col("id"))).create()
        writer.create()
        initial = catalog.inspect("sales.orders")
        assert initial["spec_id"] == 0 and len(initial["history"]) == 1
        assert len(catalog.files("sales.orders")) == 3
        assert [tuple(r) for r in spark.table(_TABLE).orderBy("id").collect()] == rows
        with pytest.raises(IcebergConflict):
            frame.writeTo(_TABLE).option("repark.commit-id", operation).partitionedBy("region").create()
        frame.writeTo(_TABLE).append()
        assert spark.table(_TABLE).count() == 6
        frame.writeTo(_TABLE).overwrite(F.lit(True))
        assert spark.table(_TABLE).count() == 3
        assert spark.read.option("snapshot-id", str(initial["snapshot_id"])).table(_TABLE).count() == 3
        assert len(catalog.inspect("sales.orders")["history"]) == 3


def test_invalid_partition_declarations_do_not_create_tables(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        frame = spark.createDataFrame([(1,)], ["id"])
        with pytest.raises(ValueError, match="bucket"):
            F.bucket(0, "id")
        with pytest.raises(ValueError, match="named input"):
            F.days(F.col("id") + 1)
        with pytest.raises(ValueError, match="Duplicate"):
            frame.writeTo(_TABLE).partitionedBy("id", F.col("id"))
        with pytest.raises(ValueError, match="table creation"):
            frame.writeTo(_TABLE).partitionedBy("id").append()
        with pytest.raises(QueryError):
            frame.writeTo(_TABLE).partitionedBy(F.years("missing")).create()
        assert not catalog.table_exists("sales.orders")


def test_writer_v2_truncate_replay_and_dynamic_overwrite(tmp_path: Path) -> None:
    from repark_dotnet.spark.sql.functions import partitioning

    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        initial = [(-2, "é😀a"), (-1, "é😀b"), (1, "é😀c"), (2, None)]
        frame = spark.createDataFrame(initial, "id LONG, label STRING")
        operation = str(uuid4())
        writer = frame.writeTo(_TABLE).option("repark.commit-id", operation)
        writer.partitionedBy(partitioning.truncate(10, F.col("id")), F.truncate(2, "label")).create()
        pinned = spark.table(_TABLE)
        assert len(catalog.files("sales.orders")) == 3
        spark.createDataFrame([("é😀d", -5)], ["label", "id"]).writeTo(_TABLE).overwritePartitions()
        head = catalog.inspect("sales.orders")
        writer.create()
        with pytest.raises(IcebergConflict):
            writer.partitionedBy(F.truncate(5, "id"), F.truncate(2, "label")).create()
        assert catalog.inspect("sales.orders") == head
        assert [tuple(row) for row in pinned.orderBy("id").collect()] == initial
        assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == [
            (-5, "é😀d"),
            (1, "é😀c"),
            (2, None),
        ]


def test_writer_v2_partition_validation_before_publication(tmp_path: Path) -> None:
    from datetime import date

    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        frame = spark.createDataFrame([(date(2024, 1, 1), 1)], "sold DATE, id LONG")
        writer = frame.writeTo(_TABLE)
        for width in (0, -1, 2**31, True):
            with pytest.raises(ValueError, match="width"):
                F.truncate(width, "id")
        with pytest.raises(ValueError, match="Duplicate"):
            writer.partitionedBy(F.truncate(2, "id"), "id_trunc")
        with pytest.raises(ValueError, match="named input"):
            F.truncate(2, F.col("id") + 1)
        with pytest.raises(QueryError, match="time partition"):
            writer.partitionedBy(F.partitioning.years("sold"), F.months("sold")).create()
        with pytest.raises(QueryError, match="time partition"):
            frame.createOrReplaceTempView("source")
            spark.sql(
                f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY (months(sold), days(sold)) AS SELECT * FROM source"
            )
        assert not catalog.table_exists("sales.orders")
        assert not list(tmp_path.rglob("*.parquet"))
