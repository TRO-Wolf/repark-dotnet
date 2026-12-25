"""Local-catalog checks for manifest estimates and projected Iceberg filtering."""

from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet.iceberg import IcebergScanPlan, NativeCatalog

TABLE = "lab.test.history"


@pytest.mark.parametrize("reader", ["native", "arrow"])
def test_manifest_estimates_and_historical_pruning(tmp_path: Path, reader: str) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["test"])
    catalog.create_namespace("test")
    with Session() as session:
        session.register_catalog("lab", catalog)
        first = session.createDataFrame({"id": [1, 2], "tag": ["abc", "abd"]}).write.iceberg(
            TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        last = session.createDataFrame({"id": [7, 9], "tag": ["猫", "猫a"]}).write.iceberg(
            TABLE, mode="append", expected_snapshot_id=first.snapshot_id, commit_id=uuid4()
        )
        before = len(session._sources)
        plan = session.read.plan_iceberg(TABLE, reader=reader, columns=["tag"], predicate=F.col("id").between(4, 10))
        assert isinstance(plan, IcebergScanPlan)
        assert len(session._sources) == before
        assert plan.snapshot_id == last.snapshot_id
        assert plan.output_columns == ("tag",)
        assert plan.data_files == 1 and plan.data_bytes > 0 and plan.record_count == 2
        assert plan.delete_bytes == plan.delete_files == 0
        full = session.read.plan_iceberg(TABLE, reader=reader)
        assert full.data_files == 2 and full.record_count == 4 and full.data_bytes > plan.data_bytes
        historical = session.read.plan_iceberg(TABLE, snapshot_id=first.snapshot_id, reader=reader)
        assert historical.snapshot_id == first.snapshot_id
        assert historical.data_bytes + plan.data_bytes == full.data_bytes
        assert historical.table_uuid == full.table_uuid
        for predicate, expected in [
            (F.col("id").isin(7, 7, None), ["猫"]),
            (F.col("id").between(2, 7), ["abd", "猫"]),
            (F.col("tag").startswith("猫"), ["猫", "猫a"]),
            (F.col("id").isin(None), []),
            (F.col("id").isin(), []),
            (F.col("id").isin(1, 2) | F.col("tag").startswith("猫a"), ["abc", "abd", "猫a"]),
        ]:
            result = session.read.iceberg(TABLE, columns=["tag"], reader=reader, predicate=predicate).toArrow()
            assert result.schema.names == ["tag"]
            assert sorted(result.column(0).to_pylist()) == sorted(expected)
        missing = session.read.plan_iceberg(TABLE, predicate=F.col("id").isin(500), reader=reader)
        assert missing.data_files == missing.record_count == missing.data_bytes == 0
        with pytest.raises(ValueError, match="same type"):
            session.read.plan_iceberg(TABLE, predicate=F.col("id").isin(1, "1"), reader=reader)
        with pytest.raises(ValueError, match="literals"):
            session.read.plan_iceberg(TABLE, predicate=F.col("id").isin(F.col("id")), reader=reader)


def test_manifest_estimate_empty_table_and_schema_only_change(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["test"])
    catalog.create_namespace("test")
    catalog.create_table("test.history", schema=pa.schema([("id", pa.int64())]))
    with Session() as session:
        session.register_catalog("lab", catalog)
        empty = session.read.plan_iceberg(TABLE)
        assert empty.snapshot_id is None and empty.data_files == 0 and empty.output_columns == ("id",)
        session.createDataFrame({"id": [1, 2]}).write.iceberg(
            TABLE, mode="append", expected_snapshot_id=None, commit_id=uuid4()
        )
        initial = session.read.plan_iceberg(TABLE)
        catalog.evolve_schema(
            "test.history",
            [{"op": "rename", "column": "id", "to": "identifier"}],
            expected_table_uuid=initial.table_uuid,
            expected_snapshot_id=initial.snapshot_id,
            expected_schema_id=initial.schema_id,
            commit_id=uuid4(),
        )
        latest = session.read.plan_iceberg(TABLE)
        pinned = session.read.plan_iceberg(TABLE, snapshot_id=initial.snapshot_id)
        assert latest.snapshot_id == pinned.snapshot_id
        assert latest.schema_id != pinned.schema_id
        assert latest.output_columns == ("identifier",)
        assert pinned.output_columns == ("id",)
