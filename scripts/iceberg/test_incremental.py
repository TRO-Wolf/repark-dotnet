from __future__ import annotations

from pathlib import Path
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet.dataframe import DataFrame
from repark_dotnet.iceberg import NativeCatalog


def test_bounded_appends_require_complete_ancestry(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    table = catalog.create_table("lab.events", schema=pa.schema([("id", pa.int64())]))
    with Session() as session:
        session.register_catalog("local", catalog)

        def read(start: int, end: int, identity: UUID = UUID(table.table_uuid)) -> DataFrame:
            return session.read.iceberg_appends(
                "local.lab.events", table_uuid=identity, after_snapshot_id=start, through_snapshot_id=end
            )

        def append(values: list[int]) -> int:
            snapshot = (
                session.createDataFrame({"id": values})
                .write.iceberg(
                    "local.lab.events",
                    mode="append",
                    expected_snapshot_id=catalog.inspect("lab.events")["snapshot_id"],
                    commit_id=uuid4(),
                )
                .snapshot_id
            )
            assert snapshot is not None
            return snapshot

        first = append([1])
        second = append([2, 2])
        third = append([3])
        pinned = read(first, third)
        append([4])
        assert pinned.orderBy("id").collect() == [{"id": 2}, {"id": 2}, {"id": 3}]
        assert read(second, second).toArrow().schema.types == [pa.int64()]
        assert read(second, second).count() == 0
        with pytest.raises(ValueError, match="ancestry"):
            read(third, first)
        with pytest.raises(ValueError, match="ancestry"):
            read(first, 2**63 - 1)
        with pytest.raises(ValueError, match="identity"):
            read(first, third, uuid4())
        session.createDataFrame({"id": [5]}).write.iceberg(
            "local.lab.events",
            mode="overwrite",
            expected_snapshot_id=catalog.inspect("lab.events")["snapshot_id"],
            commit_id=uuid4(),
        )
        latest = append([6])
        with pytest.raises(ValueError, match="full refresh"):
            read(first, latest)
