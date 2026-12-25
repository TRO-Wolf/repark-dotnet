"""End-to-end Spark WriterV2 partition replacement and native write preconditions."""

from __future__ import annotations

from collections import Counter
from datetime import date
from pathlib import Path
from uuid import uuid4

import pytest
from repark_dotnet.iceberg import Catalog, IcebergConflict, WriteReceipt
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F

_TABLE = "shop.sales.orders"
_NAME = "sales.orders"


def _catalog(tmp_path: Path) -> Catalog:
    catalog = Catalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    return catalog


def test_dynamic_overwrite_preserves_untouched_files_and_retry_after_later_commit(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    day = date(2025, 7, 1)
    later = date(2025, 7, 2)
    initial = [(1, "a", day), (2, "a", day), (3, "a", later), (4, "b", day), (5, "a", None)]
    ddl = "id BIGINT, region STRING, sold DATE"
    with SparkSession.builder.create() as spark:
        spark.register_catalog("shop", catalog)
        spark.createDataFrame(initial, ddl).writeTo(_TABLE).partitionedBy("region", F.days("sold")).create()
        pinned = spark.table(_TABLE)
        old_files = {f["file_path"] for f in catalog.files(_NAME)}
        op = uuid4()
        replacement = spark.createDataFrame(
            [(day, "a", 7), (day, "a", 7), (None, "a", 8), (day, "c", 9)], "sold DATE, region STRING, id BIGINT"
        )
        writer = replacement.writeTo(_TABLE).option("repark.commit-id", op)
        writer.overwritePartitions()
        expected = [initial[2], initial[3], (7, "a", day), (7, "a", day), (8, "a", None), (9, "c", day)]
        assert Counter(map(tuple, spark.table(_TABLE).collect())) == Counter(expected)
        assert Counter(map(tuple, pinned.collect())) == Counter(initial)
        assert len(old_files & {f["file_path"] for f in catalog.files(_NAME)}) == 2
        receipt = catalog.reconcile(_NAME, op)
        assert isinstance(receipt, WriteReceipt)
        assert receipt.rows == 4 and receipt.snapshot_id == catalog.inspect(_NAME)["snapshot_id"]
        spark.createDataFrame([(10, "a", day)], ddl).writeTo(_TABLE).append()
        after = catalog.inspect(_NAME)
        writer.overwritePartitions()
        assert catalog.inspect(_NAME) == after
        assert Counter(map(tuple, spark.table(_TABLE).collect())) == Counter([*expected, (10, "a", day)])
        with pytest.raises(IcebergConflict):
            replacement.writeTo(_TABLE).option("repark.commit-id", op).append()
        with pytest.raises(ValueError, match="creation"):
            replacement.writeTo(_TABLE).partitionedBy("id").overwritePartitions()


def test_empty_dynamic_overwrite_preserves_unpartitioned_table(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("shop", catalog)
        spark.range(4).writeTo(_TABLE).create()
        before = catalog.inspect(_NAME)
        op = uuid4()
        spark.range(0).writeTo(_TABLE).option("repark.commit-id", op).overwritePartitions()
        assert catalog.inspect(_NAME) == before
        assert catalog.reconcile(_NAME, op).status == "unchanged"
        spark.range(7, 9).writeTo(_TABLE).overwritePartitions()
        assert [r.id for r in spark.table(_TABLE).orderBy("id").collect()] == [7, 8]


def test_conditional_write_rejects_stale_schema_and_spec_and_mixed_dynamic_rewrite(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("shop", catalog)
        spark.range(3).writeTo(_TABLE).create()
        base = catalog.inspect(_NAME)
        batch = spark.range(5, 7)
        operation = uuid4()

        def append(schema: int, spec: int) -> None:
            batch.write.iceberg(
                _TABLE,
                mode="append",
                commit_id=operation,
                expected_table_uuid=base["uuid"],
                expected_snapshot_id=base["snapshot_id"],
                expected_schema_id=schema,
                expected_spec_id=spec,
            )

        with pytest.raises(ValueError, match="expected_schema_id"):
            append(-1, 0)
        with pytest.raises(ValueError, match="expected_spec_id"):
            append(0, 2**31)
        with pytest.raises(IcebergConflict):
            append(base["schema_id"] + 1, base["spec_id"])
        changed = catalog.evolve_partition(
            _NAME,
            [{"op": "add", "source_column": "id", "transform": "bucket[8]", "name": "id_bucket"}],
            expected_table_uuid=base["uuid"],
            expected_snapshot_id=base["snapshot_id"],
            expected_schema_id=base["schema_id"],
            expected_spec_id=base["spec_id"],
            commit_id=uuid4(),
        )
        with pytest.raises(IcebergConflict):
            append(base["schema_id"], base["spec_id"])
        append(base["schema_id"], changed.spec_id)
        append(base["schema_id"], changed.spec_id)
        with pytest.raises(IcebergConflict):
            append(base["schema_id"], base["spec_id"])
        before = catalog.inspect(_NAME)
        batch.writeTo(_TABLE).overwritePartitions()
        after = catalog.inspect(_NAME)
        assert after["snapshot_id"] != before["snapshot_id"]
        assert sorted(r.id for r in spark.table(_TABLE).collect()) == [0, 1, 2, 5, 6]
