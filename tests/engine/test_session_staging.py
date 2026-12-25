"""Owned IPC follows lazy plans and active streams rather than the whole session."""

from __future__ import annotations

import gc
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession


def _files(session: Session) -> list[Path]:
    return list(Path(session._temp.name).glob("*.arrows"))


def test_replaced_and_dropped_views_release_only_unreferenced_plans() -> None:
    with SparkSession.builder.create() as spark:
        session = spark._session
        original = spark.range(7)
        original.createOrReplaceTempView("current")
        captured = spark.sql("SELECT id FROM current WHERE id < 3")
        for end in range(20, 40):
            spark.range(end).createOrReplaceTempView("current")
            gc.collect()
            assert session.staging_metrics["files"] == len(_files(session)) == 2
        assert spark.catalog.dropTempView("current")
        assert session.staging_metrics["files"] == 1
        assert original.collect() == [(i,) for i in range(7)]
        del original
        gc.collect()
        assert captured.collect() == [(0,), (1,), (2,)]
        assert session.staging_metrics["files"] == 1
        del captured
        gc.collect()
        metrics = session.staging_metrics
        assert metrics["files"] == metrics["bytes"] == 0
        assert not session._sources and not _files(session)
        assert metrics["peak_files"] == 3
        assert metrics["peak_bytes"] is not None and metrics["peak_bytes"] > 0


@pytest.mark.parametrize("cancel", [False, True])
@pytest.mark.parametrize("reuse_worker", [False, True])
def test_stream_pins_source_until_eof_or_cancel(cancel: bool, reuse_worker: bool) -> None:
    with Session(batch_size=2, reuse_worker=reuse_worker) as session:
        frame = session.createDataFrame({"x": list(range(10))})
        path = _files(session)[0]
        stream = frame.iter_batches()
        del frame
        gc.collect()
        assert path.is_file() and session.staging_metrics["files"] == 1
        assert next(stream).column(0).to_pylist() == [0, 1]
        if cancel:
            stream.close()
        else:
            assert sum(batch.num_rows for batch in stream) == 8
        assert not path.exists() and session.staging_metrics["files"] == 0
        stream.close()


def test_worker_retries_keep_a_live_frame_and_release_dead_inputs() -> None:
    with Session(reuse_worker=True) as session:
        frame = session.createDataFrame({"x": [1, 2]})
        with pytest.raises(QueryError):
            frame.select("missing").collect()
        assert frame.collect() == [{"x": 1}, {"x": 2}]
        assert session.createDataFrame({"y": [3]}).collect() == [{"y": 3}]
        assert session.staging_metrics["files"] == 1
        del frame
        gc.collect()
        assert session.staging_metrics["files"] == 0


def test_empty_dml_results_release_their_staged_source(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1,)], "id LONG").writeTo("lab.sales.orders").create()
        assert spark._session.staging_metrics["files"] == 0
        for _ in range(6):
            result = spark.sql("DELETE FROM lab.sales.orders WHERE id < 0")
            assert result.columns == [] and result.collect() == [] and result.count() == 0
            assert spark._session.staging_metrics["files"] == 1
            del result
            gc.collect()
            assert spark._session.staging_metrics["files"] == 0
            assert not _files(spark._session)
        assert spark.table("lab.sales.orders").collect() == [(1,)]


def test_external_sources_are_unregistered_without_unlinking(tmp_path: Path) -> None:
    table = pa.table({"x": [4, 5]})
    indexed, streamed, parquet = (tmp_path / name for name in ("indexed.arrow", "stream.arrows", "data.parquet"))
    with indexed.open("wb") as sink, pa.ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    with streamed.open("wb") as sink, pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    pq.write_table(table, parquet)
    with Session() as session:
        for path, read in (
            (indexed, session.read.arrow),
            (streamed, session.read.arrow),
            (parquet, session.read.parquet),
        ):
            frame = read(path)
            assert frame.collect() == [{"x": 4}, {"x": 5}]
            del frame
            gc.collect()
            assert not session._sources and not _files(session)
            assert session.staging_metrics["files"] == 0
            assert path.is_file()
    assert all(path.is_file() for path in (indexed, streamed, parquet))


def test_session_budget_rejects_partial_stages_and_reuses_released_capacity() -> None:
    table = pa.table({"x": list(range(30))})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    size = sink.getvalue().size
    with Session(max_staged_bytes=2 * size) as session:
        first = session.createDataFrame(table)
        second = session.createDataFrame(table)
        assert session.staging_metrics["bytes"] == 2 * size
        with pytest.raises(QueryError) as error:
            session.createDataFrame(table)
        assert error.value.code == "resource_limit"
        assert session.staging_metrics["files"] == len(_files(session)) == 2
        del first
        third = session.createDataFrame(table)
        assert second.count() == third.count() == 30
        del second, third
        gc.collect()
        assert session.staging_metrics["bytes"] == 0
        assert session.staging_metrics["peak_bytes"] == 2 * size
    with Session(max_staged_bytes=size - 1) as session:
        with pytest.raises(QueryError) as error:
            session.createDataFrame(table)
        assert error.value.code == "resource_limit"
        assert session.staging_metrics["files"] == session.staging_metrics["bytes"] == 0
        assert not _files(session)


@pytest.mark.parametrize("value", [0, -1, True, 1.5, 2**63])
def test_session_budget_rejects_invalid_limits(value: object) -> None:
    with pytest.raises(ValueError, match="max_staged_bytes"):
        Session(max_staged_bytes=value)  # type: ignore[arg-type]


def test_failed_and_cancelled_reader_stages_are_removed() -> None:
    schema = pa.schema([("x", pa.int64())])

    def interrupted() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch([[1, 2]], schema=schema)
        raise KeyboardInterrupt("cancel reader")

    with Session() as session:
        with pytest.raises(KeyboardInterrupt, match="cancel reader"):
            session.createDataFrame(pa.RecordBatchReader.from_batches(schema, interrupted()))
        assert session.staging_metrics["files"] == session.staging_metrics["bytes"] == 0
        assert not session._sources and not _files(session)


def test_close_waits_for_active_staging_and_removes_retained_inputs() -> None:
    session = Session()
    schema = pa.schema([("x", pa.int64())])
    entered, release, closing = Event(), Event(), Event()

    def batches() -> Iterator[pa.RecordBatch]:
        entered.set()
        assert release.wait(5)
        yield pa.record_batch([[1, 2]], schema=schema)

    def close() -> None:
        closing.set()
        session.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        staging = pool.submit(session._stage, schema, batches())
        assert entered.wait(5)
        stopping = pool.submit(close)
        assert closing.wait(5)
        release.set()
        frame = staging.result(timeout=5)
        stopping.result(timeout=5)
    assert session.staging_metrics["files"] == session.staging_metrics["bytes"] == 0
    assert not Path(session._temp.name).exists()
    with pytest.raises(RuntimeError, match="closed"):
        frame.collect()
    session.close()


def test_spark_session_stage_budget_is_local_and_inherited_by_new_sessions() -> None:
    with SparkSession.builder.config("repark.maxStagedBytes", 2048).create() as spark:
        first = spark.range(150)
        assert spark.staging_metrics["files"] == 1
        with pytest.raises(QueryError) as error:
            spark.range(150)
        assert error.value.code == "resource_limit"
        with spark.newSession() as other:
            assert other.staging_metrics["max_bytes"] == 2048
            assert other.range(150).count() == 150
        assert first.count() == 150
        del first
        gc.collect()
        assert spark.staging_metrics["bytes"] == 0
