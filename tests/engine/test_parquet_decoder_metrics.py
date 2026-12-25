"""Native Parquet pull counters survive transport and reset per action."""

from __future__ import annotations

from math import isfinite
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from qengine import Session


@pytest.mark.parametrize("readers", [1, 3])
def test_decoder_profile_counts_physical_pulls_and_resets(tmp_path: Path, readers: int) -> None:
    table = pa.table(
        {
            "id": pa.array(range(35), pa.int32()),
            "value": pa.array([None if i % 7 == 0 else i * 10 for i in range(35)], pa.int64()),
        }
    )
    path = tmp_path / "decoder.parquet"
    pq.write_table(table, path, row_group_size=13)
    fields = (
        "parquetDecoderCalls",
        "parquetDecoderBatches",
        "parquetDecoderRows",
        "maxParquetDecoderBatchRows",
        "parquetDecoderMilliseconds",
        "parquetReaderWaitMilliseconds",
    )
    with Session(batch_size=5, parquet_parallelism=readers, reuse_worker=True) as session:
        scan = session.read.parquet(path)
        assert scan.toArrow().equals(table)
        scan.createOrReplaceTempView("facts")
        # Group lengths 13/13/9 produce 3/3/2 batches and one EOF per group.
        first = scan.profile()
        for stats in (first, scan.profile()):
            assert stats["parquetDecoderCalls"] == 11
            assert stats["parquetDecoderBatches"] == stats["outputBatches"] == 8
            assert stats["parquetDecoderRows"] == stats["outputRows"] == 35
            assert stats["maxParquetDecoderBatchRows"] == 5
            assert stats["parquetRowGroupsRead"] == 3
            assert stats["maxParquetReadersPerScan"] == readers
            for name in fields[-2:]:
                assert isfinite(stats[name]) and stats[name] >= 0
            if readers == 1:
                assert stats["parquetReaderWaitMilliseconds"] == 0
            assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        # Neither footer-only counting nor Arrow IPC reads are native decoding.
        for stats in (
            session.sql("SELECT COUNT(*) AS n FROM facts").profile(),
            session.createDataFrame(table).profile(),
        ):
            assert stats["workerPid"] == first["workerPid"]
            assert all(stats[name] == 0 for name in fields)
            assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
