"""Native Parquet pull counters survive transport and reset per action."""

from __future__ import annotations

from math import isfinite
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session

INPUT_FIELDS = (
    "parquetInputProfiledReaders",
    "parquetInputReadCalls",
    "parquetInputReadBytes",
    "maxParquetInputReadRequestBytes",
    "maxParquetInputReadBytes",
    "parquetReaderPoolAllocations",
    "parquetReaderPoolAllocatedBytes",
    "peakParquetReaderPoolBytes",
    "parquetSlicedParents",
    "peakParquetSlicedParents",
    "peakParquetSlicedParentBytes",
)
QUEUE_FIELDS = (
    "parquetQueuedBatches",
    "parquetQueuedBytes",
    "peakParquetQueuedBatches",
    "peakParquetQueuedBytes",
    "currentParquetQueuedBatches",
    "currentParquetQueuedBytes",
)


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
        "maxParquetInputBufferBytes",
        *INPUT_FIELDS,
        *QUEUE_FIELDS,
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
            assert stats["maxParquetInputBufferBytes"] == 0
            assert all(stats[name] == 0 for name in INPUT_FIELDS)
            if readers > 1:
                assert stats["parquetQueuedBatches"] == stats["parquetDecoderBatches"]
                assert 1 <= stats["peakParquetQueuedBatches"] <= readers
                assert stats["parquetQueuedBytes"] >= stats["peakParquetQueuedBytes"] > 0
            else:
                assert all(stats[name] == 0 for name in QUEUE_FIELDS)
            assert stats["currentParquetQueuedBatches"] == stats["currentParquetQueuedBytes"] == 0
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


def test_pinned_input_buffer_is_opt_in_and_resets(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="buffer_parquet_input"):
        Session(buffer_parquet_input=1)  # type: ignore[arg-type]
    rows = 4 * 32769 + 11
    table = pa.table(
        {
            "id": pa.array([i % 13 for i in range(rows)], pa.int32()),
            "quantity": pa.array([i % 99 for i in range(rows)], pa.int64()),
            "price": pa.array([i % 87 for i in range(rows)], pa.int64()),
        }
    )
    path = tmp_path / "lines.parquet"
    pq.write_table(table, path, row_group_size=32769)
    results = []
    for enabled in (False, True):
        with Session(
            batch_size=8192,
            parquet_parallelism=2,
            max_state_rows=64,
            buffer_parquet_input=enabled,
            reuse_worker=True,
            spill_directory=tmp_path,
        ) as session:
            assert session._options.get("bufferParquetInput") is (True if enabled else None)
            session.read.parquet(path).createOrReplaceTempView("lines")
            query = session.sql(
                "SELECT id, SUM(quantity) AS total, COUNT(quantity) AS items FROM lines GROUP BY id "
                "UNION ALL SELECT id, SUM(price) AS total, COUNT(quantity) AS items FROM lines GROUP BY id"
            )
            results.append(query.toArrow().sort_by([("id", "ascending"), ("total", "ascending")]))
            stats = query.profile()
            assert stats["maxParquetDecoderBatchRows"] > 8192
            assert stats["maxParquetInputBufferBytes"] == (65536 if enabled else 0)
            assert all(stats[name] > 0 for name in INPUT_FIELDS)
            assert stats["maxParquetInputReadRequestBytes"] >= stats["maxParquetInputReadBytes"]
            assert stats["parquetInputReadBytes"] >= stats["maxParquetInputReadBytes"]
            assert stats["parquetReaderPoolAllocatedBytes"] >= stats["peakParquetReaderPoolBytes"]
            assert 0 < stats["parquetQueuedBatches"] <= stats["parquetDecoderBatches"]
            assert 1 <= stats["peakParquetQueuedBatches"] <= 2
            assert stats["parquetQueuedBytes"] >= stats["peakParquetQueuedBytes"] > 0
            assert stats["currentParquetQueuedBatches"] == stats["currentParquetQueuedBytes"] == 0
            assert stats["currentParquetReaderPoolBytes"] == stats["currentParquetSlicedParentBytes"] == 0
            reset = session.createDataFrame(table.slice(0, 1)).profile()
            assert reset["maxParquetInputBufferBytes"] == 0
            assert all(reset[name] == 0 for name in INPUT_FIELDS)
            assert all(reset[name] == 0 for name in QUEUE_FIELDS)
    assert results[0].equals(results[1])
