"""Public controls, accounting and isolation of parallel Parquet requests."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from qengine import Session


@pytest.mark.parametrize("value", [True, 1.25, 0, -1, 9, "2", None])
def test_parquet_reader_limit_validation(value: object) -> None:
    with pytest.raises(ValueError, match="parquet_parallelism"):
        Session(parquet_parallelism=value)  # type: ignore[arg-type]


@pytest.mark.parametrize("readers", [1, 2, 4, 8])
def test_parquet_reader_limit_and_profile_reset(tmp_path: Path, readers: int) -> None:
    table = pa.table({"id": range(257), "amount": [None if i % 3 == 0 else i for i in range(257)]})
    path = tmp_path / "facts.parquet"
    pq.write_table(table, path, row_group_size=19)
    with Session(parquet_parallelism=readers, batch_size=7) as s:
        data = s.read.parquet(path)
        assert data.toArrow().equals(table)
        assert (f"maxReaders={readers}" in data.explain()) == (readers > 1)
        stats = data.profile()
        assert stats["maxParquetReadersPerScan"] == readers
        assert stats["parquetRowGroupsRead"] == 14 and stats["parquetColumnChunksRead"] == 28
        data.createOrReplaceTempView("facts")
        assert s.sql("SELECT SUM(amount) AS total FROM facts").collect() == [
            {"total": sum(i for i in range(257) if i % 3)}
        ]
        assert s.sql("SELECT COUNT(*) AS n FROM facts").profile()["maxParquetReadersPerScan"] == 0
        arrow = s.createDataFrame(table).profile()
        assert arrow["workerPid"] == stats["workerPid"] and arrow["maxParquetReadersPerScan"] == 0
        # A partial stream must be safe to abandon while native producers are blocked.
        with data.iter_batches() as batches:
            first = next(batches)
            assert first.num_rows <= 7
        assert first.column(0).to_pylist() == list(range(first.num_rows))
        assert data.filter(data["id"] >= 250).toArrow().equals(table.slice(250))
