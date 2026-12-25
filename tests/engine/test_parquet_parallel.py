from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


@pytest.mark.parametrize("parallelism", [1, 2, 4, 8])
def test_parallel_scan_projection_pruning_order_and_batch_size(tmp_path: Path, parallelism: int) -> None:
    path = tmp_path / "many.parquet"
    ids = list(range(25))
    table = pa.table(
        {"id": ids, "unselected": [[i] for i in ids], "text": [None if i % 3 == 0 else str(i) for i in ids]}
    )
    pq.write_table(table, path, row_group_size=3)
    with Session(batch_size=2, parquet_parallelism=parallelism) as session:
        df = session.read.parquet(path)
        query = df.filter((df["id"] >= 4) & (df["id"] < 17)).select("text")
        with query.iter_batches() as reader:
            batches = list(reader)
        assert all(1 <= batch.num_rows <= 2 for batch in batches)
        assert pa.Table.from_batches(batches).equals(table.slice(4, 13).select(["text"]))
        metrics = query.profile()
        assert metrics["parquetRowGroupsRead"] == 5
        assert metrics["parquetDecodeRuns"] == metrics["parquetDecodeGroups"] == 0
        assert metrics["parquetRowGroupsSkipped"] == 4
        assert metrics["parquetColumnChunksRead"] == 10
        assert metrics["maxParquetReadersPerScan"] == min(5, parallelism)

        count = df.agg(F.count().alias("n"))
        assert count.collect() == [{"n": 25}]
        metrics = count.profile()
        assert metrics["parquetRowGroupsRead"] == 9
        assert metrics["parquetColumnChunksRead"] == 0
        assert metrics["maxParquetReadersPerScan"] == 0


@pytest.mark.parametrize("parallelism", [1, 4])
def test_full_scan_aggregate_crosses_native_reader_runs(tmp_path: Path, parallelism: int) -> None:
    path = tmp_path / "aggregates.parquet"
    pq.write_table(
        pa.table({"id": range(103), "value": [None if i % 2 else i for i in range(103)]}), path, row_group_size=3
    )
    with Session(batch_size=2, parquet_parallelism=parallelism) as session:
        df = session.read.parquet(path)
        totals = df.agg(F.count().alias("n"), F.sum("id").alias("ids"), F.sum("value").alias("total"))
        assert totals.collect() == [{"n": 103, "ids": sum(range(103)), "total": sum(range(0, 103, 2))}]
        metrics = totals.profile()
        assert metrics["parquetDecodeRuns"] == (2 if parallelism == 1 else 5)
        assert metrics["parquetDecodeGroups"] == 35
        assert metrics["parquetRowGroupsRead"] == 35
        assert metrics["parquetColumnChunksRead"] == 70
        assert metrics["maxParquetReadersPerScan"] == parallelism


def test_parallel_corrupt_group_failure_is_not_hidden_or_cached(tmp_path: Path) -> None:
    path = tmp_path / "corrupt.parquet"
    table = pa.table({"id": range(90)})
    pq.write_table(table, path, row_group_size=10, use_dictionary=False)
    chunk = pq.read_metadata(path).row_group(4).column(0)
    with path.open("r+b") as stream:
        stream.seek(chunk.data_page_offset)
        stream.write(b"\0" * chunk.total_compressed_size)
    with Session(batch_size=3, parquet_parallelism=4, reuse_worker=True) as session:
        df = session.read.parquet(path)
        with pytest.raises(QueryError):
            df.collect()
        # A subsequent execution opens the repaired file again.
        pq.write_table(table, path, row_group_size=10, use_dictionary=False)
        assert df.toArrow().equals(table)
