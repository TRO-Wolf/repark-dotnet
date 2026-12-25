"""Public controls, accounting and isolation of parallel Parquet requests."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session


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


@pytest.mark.parametrize("readers,memory", [(1, 256), (4, 64), (4, 256)])
def test_filtered_parquet_mixed_width_batches(tmp_path: Path, readers: int, memory: int) -> None:
    batch = 4096
    count = batch * 20 + 37
    # Alternate narrow and oversized UTF-8 batches within each row group.
    labels = ["a", None, "東京", "b"]
    values = [labels[i % 4] if i // batch % 4 != 2 else "東" * 64 for i in range(count)]
    table = pa.table({"id": range(count), "label": values, "keep": [i % 5 for i in range(count)]})
    path = tmp_path / "mixed.parquet"
    pq.write_table(table, path, row_group_size=batch * 5)
    expected = table.select(["id", "label"]).filter(pa.array([i % 5 >= 3 for i in range(count)]))
    with Session(batch_size=batch, parquet_parallelism=readers, max_memory_bytes=memory << 20) as s:
        s.read.parquet(path).createOrReplaceTempView("mixed")
        result = s.sql("SELECT id, label FROM mixed WHERE keep >= 3")
        with result.iter_batches() as stream:
            first = next(stream)
        assert first.column(0).to_pylist() == expected["id"].slice(0, first.num_rows).to_pylist()
        assert result.toArrow().equals(expected)
        profile = result.profile()
        assert profile["maxParquetReadersPerScan"] == readers
        assert profile["parquetRowGroupsRead"] == 5
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
