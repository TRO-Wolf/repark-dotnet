from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql import types as T


def _ts(seconds: int) -> datetime:
    return datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc) + timedelta(seconds=seconds)


def _ts_row(seconds: int) -> datetime:
    return datetime(2026, 1, 1, 0, 0, 0) + timedelta(seconds=seconds)


def _write_events(directory: Path, name: str, rows: list[tuple[str | None, int, int]]) -> None:
    tbl = pa.table(
        {
            "k": pa.array([r[0] for r in rows], type=pa.string()),
            "ts": pa.array([_ts(r[1]) for r in rows], type=pa.timestamp("us", tz="UTC")),
            "v": pa.array([r[2] for r in rows], type=pa.int64()),
        }
    )
    pq.write_table(tbl, directory / name)


def test_time_window_tumbling_and_sliding_batch() -> None:
    with SparkSession.builder.create() as spark:
        schema = T.StructType(
            [
                T.StructField("k", T.StringType(), False),
                T.StructField("ts", T.TimestampType(), True),
                T.StructField("v", T.LongType(), False),
            ]
        )
        df = spark.createDataFrame(
            [("a", _ts(10), 10), ("a", _ts(12), 20), ("a", _ts(25), 5), ("a", None, 99)],
            schema=schema,
        )
        tumbled = (
            df.groupBy(F.window("ts", "10 seconds"), "k")
            .agg(F.sum("v").alias("total"))
            .filter(F.col("window").isNotNull())
            .orderBy(F.col("window"))
            .collect()
        )
        assert [(r.window.start, r.window.end, r.total) for r in tumbled] == [
            (_ts_row(10), _ts_row(20), 30),
            (_ts_row(20), _ts_row(30), 5),
        ]

        slid = (
            df.groupBy(F.window("ts", "10 seconds", "5 seconds").alias("w"), "k")
            .agg(F.sum("v").alias("total"))
            .orderBy(F.col("w"))
            .collect()
        )
        assert [(r.w.start, r.w.end, r.total) for r in slid] == [
            (_ts_row(5), _ts_row(15), 30),
            (_ts_row(10), _ts_row(20), 30),
            (_ts_row(20), _ts_row(30), 5),
            (_ts_row(25), _ts_row(35), 5),
        ]


def test_streaming_update_mode_watermark_eviction_and_late_drop(tmp_path: Path) -> None:
    src_dir = tmp_path / "src"
    ckpt_dir = tmp_path / "ckpt"
    src_dir.mkdir()
    schema = pa.schema(
        [
            pa.field("k", pa.string(), True),
            pa.field("ts", pa.timestamp("us", tz="UTC"), True),
            pa.field("v", pa.int64(), False),
        ]
    )

    emitted_batches: list[tuple[int, list[tuple[str | None, datetime, datetime, int, int, float]]]] = []

    def run_once(spark: SparkSession) -> None:
        stream = (
            spark.readStream.format("parquet")
            .schema(schema)
            .load(src_dir)
            .withWatermark("ts", "10 seconds")
            .groupBy(F.window("ts", "10 seconds"), "k")
            .agg(F.count("*").alias("cnt"), F.sum("v").alias("total"), F.avg("v").alias("avg_v"))
        )

        def capture(batch_df: object, batch_id: int) -> None:
            rows = batch_df.orderBy("window", "k").collect()  # type: ignore[attr-defined]
            emitted_batches.append(
                (
                    batch_id,
                    [(r.k, r.window.start, r.window.end, r.cnt, r.total, r.avg_v) for r in rows],
                )
            )

        q = (
            stream.writeStream.outputMode("update")
            .option("checkpointLocation", str(ckpt_dir))
            .foreachBatch(capture)
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()
        assert q.lastProgress is not None
        assert "eventTime" in q.lastProgress

    with SparkSession.builder.create() as spark:
        # Batch 0: max_ts = 25s -> next watermark = 15s -> [0,10) is evicted after emitting update!
        _write_events(src_dir, "b0.parquet", [("a", 5, 10), ("a", 25, 20), (None, 25, 4)])
        run_once(spark)
        assert len(emitted_batches) == 1
        assert emitted_batches[0] == (
            0,
            [
                ("a", _ts_row(0), _ts_row(10), 1, 10, 10.0),
                (None, _ts_row(20), _ts_row(30), 1, 4, 4.0),
                ("a", _ts_row(20), _ts_row(30), 1, 20, 20.0),
            ],
        )
        # Verify state_00000000000000000000.arrows evicted [0,10) and retained only the 2 open [20,30) keys!
        state_files = sorted((ckpt_dir / "state").glob("state_*.arrows"))
        assert len(state_files) == 1
        with pa.ipc.open_stream(state_files[0]) as reader:
            assert reader.read_all().num_rows == 2

        # Batch 1: event at t=8s is late (<= 15s) and DROPPED; event at t=26s updates ONLY ("a", [20,30))!
        # Notice (None, [20,30)) was NOT touched in batch 1, so update mode does NOT re-emit it!
        _write_events(src_dir, "b1.parquet", [("a", 8, 999), ("a", 26, 30)])
        run_once(spark)
        assert len(emitted_batches) == 2
        assert emitted_batches[1] == (
            1,
            [("a", _ts_row(20), _ts_row(30), 2, 50, 25.0)],
        )
        # Old state_0 file was cleaned up ONLY after commit 1 succeeded; only state_1 remains.
        state_files_after = sorted((ckpt_dir / "state").glob("state_*.arrows"))
        assert [p.name for p in state_files_after] == ["state_00000000000000000001.arrows"]


def test_streaming_watermarked_append_finalizes_closed_windows_only(tmp_path: Path) -> None:
    src_dir = tmp_path / "src"
    ckpt_dir = tmp_path / "ckpt"
    out_dir = tmp_path / "out"
    src_dir.mkdir()
    schema = pa.schema(
        [
            pa.field("k", pa.string(), False),
            pa.field("ts", pa.timestamp("us", tz="UTC"), False),
            pa.field("v", pa.int64(), False),
        ]
    )

    with SparkSession.builder.create() as spark:
        # Un-watermarked aggregated append must be rejected cleanly.
        bad = spark.readStream.format("parquet").schema(schema).load(src_dir).groupBy("k").agg(F.sum("v").alias("s"))
        with pytest.raises(ValueError, match="Append output mode"):
            bad.writeStream.outputMode("append").option("checkpointLocation", str(tmp_path / "bad_ckpt")).start(out_dir)

        def run_append() -> None:
            stream = (
                spark.readStream.format("parquet")
                .schema(schema)
                .load(src_dir)
                .withWatermark("ts", "10 seconds")
                .groupBy(F.window("ts", "10 seconds"), "k")
                .agg(F.sum("v").alias("total"))
            )
            q = (
                stream.writeStream.format("parquet")
                .outputMode("append")
                .option("checkpointLocation", str(ckpt_dir))
                .trigger(availableNow=True)
                .start(out_dir)
            )
            q.awaitTermination()

        # Batch 0: events in [0,10) and [10,20); max_ts = 15s -> watermark = 5s -> neither window closed yet!
        _write_events(src_dir, "b0.parquet", [("a", 2, 10), ("a", 15, 20)])
        run_append()
        rows_b0 = spark.read.parquet(out_dir).collect()
        assert rows_b0 == []

        # Batch 1: event at 25s -> watermark = 15s -> [0,10) closes (end 10s <= 15s) and emits ONCE!
        # [10,20) stays open in state because end 20s > 15s.
        _write_events(src_dir, "b1.parquet", [("a", 6, 5), ("a", 25, 40)])
        run_append()
        rows_b1 = spark.read.parquet(out_dir).orderBy("window").collect()
        assert [(r.k, r.window.start, r.window.end, r.total) for r in rows_b1] == [
            ("a", _ts_row(0), _ts_row(10), 15),
        ]

        # Batch 2: event at 45s -> watermark = 35s -> [10,20) and [20,30) close and emit!
        _write_events(src_dir, "b2.parquet", [("a", 45, 1)])
        run_append()
        rows_b2 = spark.read.parquet(out_dir).orderBy("window").collect()
        assert [(r.k, r.window.start, r.window.end, r.total) for r in rows_b2] == [
            ("a", _ts_row(0), _ts_row(10), 15),
            ("a", _ts_row(10), _ts_row(20), 20),
            ("a", _ts_row(20), _ts_row(30), 40),
        ]


def test_streaming_iceberg_merge_upsert_and_crash_recovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    src_dir = tmp_path / "src"
    ckpt_dir = tmp_path / "ckpt"
    warehouse = tmp_path / "warehouse"
    src_dir.mkdir()

    catalog = NativeCatalog.local(warehouse, name="lab", write_namespaces=["stream"])
    catalog.create_namespace("stream")

    schema = pa.schema(
        [
            pa.field("k", pa.string(), False),
            pa.field("amt", pa.decimal128(10, 2), False),
        ]
    )

    def write_dec(name: str, rows: list[tuple[str, str]]) -> None:
        tbl = pa.table(
            {
                "k": pa.array([r[0] for r in rows], type=pa.string()),
                "amt": pa.array([Decimal(r[1]) for r in rows], type=pa.decimal128(10, 2)),
            }
        )
        pq.write_table(tbl, src_dir / name)

    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)

        def run_merge_stream() -> None:
            stream = (
                spark.readStream.format("parquet")
                .schema(schema)
                .load(src_dir)
                .groupBy("k")
                .agg(F.sum("amt").alias("total_amt"), F.count("*").alias("cnt"))
            )
            q = (
                stream.writeStream.format("iceberg")
                .outputMode("update")
                .option("checkpointLocation", str(ckpt_dir))
                .option("mergeKeys", "k")
                .option("format-version", "3")
                .trigger(availableNow=True)
                .toTable("lab.stream.totals")
            )
            q.awaitTermination()

        # Batch 0 creates the V3 Iceberg table.
        write_dec("b0.parquet", [("a", "10.50"), ("b", "20.00")])
        run_merge_stream()
        assert catalog.inspect(("stream", "totals"))["format_version"] == 3
        rows0 = spark.table("lab.stream.totals").orderBy("k").collect()
        assert [(r.k, r.total_amt, r.cnt) for r in rows0] == [
            ("a", Decimal("10.50"), 1),
            ("b", Decimal("20.00"), 1),
        ]

        # Batch 1: simulate a real crash AFTER native C# sqlMerge published to Iceberg
        # but BEFORE commits/1.json was written (so state_0 is still intact on disk!).
        from repark_dotnet.streaming import StreamingQuery

        write_dec("b1.parquet", [("a", "4.50"), ("c", "7.25")])
        orig_commit = StreamingQuery._commit_batch
        crashed = {"once": True}

        def crash_before_commit(self: StreamingQuery, batch_id: int, *args: object, **kwargs: object) -> None:
            if batch_id == 1 and crashed["once"]:
                crashed["once"] = False
                raise RuntimeError("simulated crash after Iceberg commit before commit log")
            orig_commit(self, batch_id, *args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(StreamingQuery, "_commit_batch", crash_before_commit)
        with pytest.raises(RuntimeError, match="simulated crash after Iceberg commit"):
            run_merge_stream()

        # Verify Iceberg already published batch 1, commits/1.json is absent, state_0 survived,
        # and offsets/1.json recorded 4-tuple CAS fields.
        snap_after_merge = catalog.inspect(("stream", "totals"))["snapshot_id"]
        commit1 = ckpt_dir / "commits" / f"{1:020d}.json"
        offset1 = ckpt_dir / "offsets" / f"{1:020d}.json"
        assert not commit1.is_file() and offset1.is_file()
        assert (ckpt_dir / "state" / f"state_{0:020d}.arrows").is_file()
        assert (ckpt_dir / "state" / f"state_{1:020d}.arrows").is_file()
        offset1_payload = json.loads(offset1.read_bytes())["payload"]
        assert offset1_payload["target"]["expectedSchemaId"] is not None
        assert offset1_payload["target"]["expectedSpecId"] is not None

        # Restart recovers via commitId reconciliation without duplicating data or adding a new snapshot!
        run_merge_stream()
        assert commit1.is_file()
        assert not (ckpt_dir / "state" / f"state_{0:020d}.arrows").is_file()
        assert catalog.inspect(("stream", "totals"))["snapshot_id"] == snap_after_merge
        rows_recovered = spark.table("lab.stream.totals").orderBy("k").collect()
        assert [(r.k, r.total_amt, r.cnt) for r in rows_recovered] == [
            ("a", Decimal("15.00"), 2),
            ("b", Decimal("20.00"), 1),
            ("c", Decimal("7.25"), 1),
        ]


def test_streaming_holistic_update_mode_and_pre_commit_recovery(tmp_path: Path) -> None:
    src_dir = tmp_path / "src"
    ckpt_dir = tmp_path / "ckpt"
    src_dir.mkdir()
    schema = pa.schema(
        [
            pa.field("k", pa.string(), False),
            pa.field("ts", pa.timestamp("us", tz="UTC"), False),
            pa.field("v", pa.int64(), False),
        ]
    )
    emitted: list[list[tuple[str, float]]] = []
    fail_once = {"boom": False}

    def run_once(spark: SparkSession) -> None:
        stream = (
            spark.readStream.format("parquet")
            .schema(schema)
            .load(src_dir)
            .withWatermark("ts", "10 seconds")
            .groupBy("k")
            .agg(F.median("v").alias("med"))
        )

        def sink(batch_df: object, batch_id: int) -> None:
            if fail_once["boom"] and batch_id == 1:
                fail_once["boom"] = False
                raise RuntimeError("simulated crash before commit")
            rows = batch_df.orderBy("k").collect()  # type: ignore[attr-defined]
            emitted.append([(r.k, r.med) for r in rows])

        q = (
            stream.writeStream.outputMode("update")
            .option("checkpointLocation", str(ckpt_dir))
            .foreachBatch(sink)
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    with SparkSession.builder.create() as spark:
        _write_events(src_dir, "b0.parquet", [("a", 20, 10), ("a", 21, 30), ("b", 20, 5)])
        run_once(spark)
        assert emitted == [[("a", 20.0), ("b", 5.0)]]

        # Crash batch 1 BEFORE commit; state_0 must survive on disk so restart recovers exact median for "a"!
        _write_events(src_dir, "b1.parquet", [("a", 22, 50)])
        fail_once["boom"] = True
        with pytest.raises(RuntimeError, match="simulated crash"):
            run_once(spark)
        assert (ckpt_dir / "state" / f"state_{0:020d}.arrows").is_file()

        # Recovery completes batch 1 cleanly and emits ONLY touched key "a" with median(10, 30, 50) = 30.0.
        run_once(spark)
        assert emitted == [[("a", 20.0), ("b", 5.0)], [("a", 30.0)]]
        assert not (ckpt_dir / "state" / f"state_{0:020d}.arrows").is_file()
        assert (ckpt_dir / "state" / f"state_{1:020d}.arrows").is_file()
