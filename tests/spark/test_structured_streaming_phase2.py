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

        # C2: Advancing watermark far past Batch 0's timestamps must NEVER evict historical rows of live group "a"!
        _write_events(src_dir, "b2.parquet", [("a", 100, 70)])
        run_once(spark)
        _write_events(src_dir, "b3.parquet", [("a", 105, 90)])
        run_once(spark)
        assert emitted[-2] == [("a", 40.0)]  # median(10, 30, 50, 70) = 40.0
        assert emitted[-1] == [("a", 50.0)]  # median(10, 30, 50, 70, 90) = 50.0


def test_streaming_expression_metrics_and_large_int64_avg_and_empty_global(tmp_path: Path) -> None:
    # C3: expression metrics (count(when(...)), sum(expr)) must not turn into COUNT(*) or crash.
    src_dir = tmp_path / "src_expr"
    ckpt_expr = tmp_path / "ckpt_expr"
    src_dir.mkdir()
    schema = pa.schema([pa.field("k", pa.string(), False), pa.field("v", pa.int64(), False)])
    emitted: list[list[tuple[str, int, int]]] = []

    with SparkSession.builder.create() as spark:

        def run_expr() -> None:
            stream = (
                spark.readStream.format("parquet")
                .schema(schema)
                .load(src_dir)
                .groupBy("k")
                .agg(
                    F.count(F.when(F.col("v") > 10, F.lit(1))).alias("big_cnt"),
                    F.sum(F.col("v") * F.lit(2)).alias("dbl_sum"),
                )
            )
            q = (
                stream.writeStream.outputMode("update")
                .option("checkpointLocation", str(ckpt_expr))
                .foreachBatch(
                    lambda df, _bid: emitted.append([(r.k, r.big_cnt, r.dbl_sum) for r in df.orderBy("k").collect()])
                )
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()

        pq.write_table(pa.table({"k": ["a", "a"], "v": [5, 20]}, schema=schema), src_dir / "b0.parquet")
        run_expr()
        pq.write_table(pa.table({"k": ["a", "b"], "v": [30, 1]}, schema=schema), src_dir / "b1.parquet")
        run_expr()
        assert emitted == [[("a", 1, 50)], [("a", 2, 110), ("b", 0, 2)]]

        # L1: algebraic AVG on large Int64 values near Int64.MaxValue/2 must not overflow.
        avg_dir = tmp_path / "src_avg"
        ckpt_avg = tmp_path / "ckpt_avg"
        avg_dir.mkdir()
        avg_schema = pa.schema([pa.field("k", pa.string(), False), pa.field("v", pa.int64(), False)])
        big = 2**62
        avg_out: list[list[tuple[str, float]]] = []

        def run_avg() -> None:
            s = (
                spark.readStream.format("parquet")
                .schema(avg_schema)
                .load(avg_dir)
                .groupBy("k")
                .agg(F.avg("v").alias("a"))
            )
            q = (
                s.writeStream.outputMode("update")
                .option("checkpointLocation", str(ckpt_avg))
                .foreachBatch(lambda df, _bid: avg_out.append([(r.k, r.a) for r in df.collect()]))
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()

        pq.write_table(pa.table({"k": ["x"], "v": [big]}, schema=avg_schema), avg_dir / "b0.parquet")
        run_avg()
        pq.write_table(pa.table({"k": ["x"], "v": [big]}, schema=avg_schema), avg_dir / "b1.parquet")
        run_avg()
        assert avg_out[-1] == [("x", float(big))]

        # L2: consecutive empty batches for global aggregates must not persist a synthetic all-NULL row.
        empty_dir = tmp_path / "src_empty"
        ckpt_empty = tmp_path / "ckpt_empty"
        empty_dir.mkdir()
        global_out: list[int] = []

        def run_global() -> None:
            s = spark.readStream.format("parquet").schema(avg_schema).load(empty_dir).agg(F.sum("v").alias("s"))
            q = (
                s.writeStream.outputMode("update")
                .option("checkpointLocation", str(ckpt_empty))
                .foreachBatch(lambda df, _bid: global_out.append(len(df.collect())))
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()

        pq.write_table(
            pa.table({"k": pa.array([], pa.string()), "v": pa.array([], pa.int64())}), empty_dir / "b0.parquet"
        )
        run_global()
        pq.write_table(
            pa.table({"k": pa.array([], pa.string()), "v": pa.array([], pa.int64())}), empty_dir / "b1.parquet"
        )
        run_global()
        assert global_out == [0, 0]
        state1 = ckpt_empty / "state" / f"state_{1:020d}.arrows"
        with pa.ipc.open_stream(state1) as reader:
            assert reader.read_all().num_rows == 0


def test_streaming_complete_mode_watermark_preserves_history_and_window_end_late_filter(tmp_path: Path) -> None:
    # C4: complete mode with watermark must not retroactively drop historical accepted batches.
    src_dir = tmp_path / "src_comp"
    ckpt_dir = tmp_path / "ckpt_comp"
    src_dir.mkdir()
    schema = pa.schema(
        [
            pa.field("k", pa.string(), False),
            pa.field("ts", pa.timestamp("us", tz="UTC"), True),
            pa.field("v", pa.int64(), False),
        ]
    )
    complete_out: list[list[tuple[str, int]]] = []

    with SparkSession.builder.create() as spark:

        def run_complete() -> None:
            s = (
                spark.readStream.format("parquet")
                .schema(schema)
                .load(src_dir)
                .withWatermark("ts", "10 seconds")
                .groupBy("k")
                .agg(F.sum("v").alias("total"))
            )
            q = (
                s.writeStream.outputMode("complete")
                .option("checkpointLocation", str(ckpt_dir))
                .foreachBatch(lambda df, _bid: complete_out.append([(r.k, r.total) for r in df.orderBy("k").collect()]))
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()

        # Batch 0: ts=5s (v=10) + ts=25s (v=20) + null ts (dropped on Batch 0 too!) -> total=30, wm=15s.
        tbl0 = pa.table(
            {
                "k": ["a", "a", "a"],
                "ts": [_ts(5), _ts(25), None],
                "v": [10, 20, 999],
            },
            schema=schema,
        )
        pq.write_table(tbl0, src_dir / "b0.parquet")
        run_complete()
        assert complete_out[-1] == [("a", 30)]

        # Batch 1: ts=8s (<= 15s, late, dropped!) + ts=26s (v=5) -> total=35 (Batch 0's ts=5s preserved!).
        _write_events(src_dir, "b1.parquet", [("a", 8, 500), ("a", 26, 5)])
        run_complete()
        assert complete_out[-1] == [("a", 35)]

        # C5: windowed stateful agg filters late data by window.end > effective_wm_us (NOT raw event_time),
        # and drops null event_time on Batch 0 consistently across tumbling and sliding windows.
        win_dir = tmp_path / "src_win"
        ckpt_win = tmp_path / "ckpt_win"
        win_dir.mkdir()
        win_out: list[list[tuple[datetime, datetime, int]]] = []

        def run_sliding() -> None:
            s = (
                spark.readStream.format("parquet")
                .schema(schema)
                .load(win_dir)
                .withWatermark("ts", "10 seconds")
                .groupBy(F.window("ts", "10 seconds", "5 seconds").alias("w"), "k")
                .agg(F.sum("v").alias("total"))
            )
            q = (
                s.writeStream.outputMode("update")
                .option("checkpointLocation", str(ckpt_win))
                .foreachBatch(
                    lambda df, _bid: win_out.append([(r.w.start, r.w.end, r.total) for r in df.orderBy("w").collect()])
                )
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()

        # Batch 0: ts=25s -> wm=15s.
        pq.write_table(
            pa.table({"k": ["a", "a"], "ts": [_ts(25), None], "v": [10, 99]}, schema=schema),
            win_dir / "b0.parquet",
        )
        run_sliding()
        # Batch 1: ts=12s (raw ts <= 15s!) expands to [5,15) (end=15 <= 15 -> LATE, dropped)
        # and [10,20) (end=20 > 15 -> ON-TIME, kept!).
        _write_events(win_dir, "b1.parquet", [("a", 12, 7)])
        run_sliding()
        assert win_out[-1] == [(_ts_row(10), _ts_row(20), 7)]


def test_streaming_merge_key_validation_null_guard_memory_update_and_chained_rejection(tmp_path: Path) -> None:
    src_dir = tmp_path / "src"
    warehouse = tmp_path / "warehouse"
    src_dir.mkdir()
    catalog = NativeCatalog.local(warehouse, name="lab", write_namespaces=["s"])
    catalog.create_namespace("s")

    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)

        # M7: memory sink must reject outputMode("update").
        base_schema = pa.schema([pa.field("k", pa.string(), True), pa.field("v", pa.int64(), False)])
        pq.write_table(pa.table({"k": ["a"], "v": [1]}, schema=base_schema), src_dir / "b0.parquet")
        s_mem = (
            spark.readStream.format("parquet").schema(base_schema).load(src_dir).groupBy("k").agg(F.sum("v").alias("t"))
        )
        with pytest.raises(ValueError, match="memory.*update|Memory.*update"):
            s_mem.writeStream.format("memory").queryName("bad_mem").outputMode("update").start()

        # C6: mergeKeys type validation (rejects NullType, uint64, time64, large_string, float, bool, >8 keys).
        from repark_dotnet._streaming_state import build_merge_clause

        bad_schema = pa.schema(
            [
                pa.field("n", pa.null()),
                pa.field("u", pa.uint64()),
                pa.field("tm", pa.time64("us")),
                pa.field("ls", pa.large_string()),
                pa.field("fl", pa.float64()),
                pa.field("bl", pa.bool_()),
                *[pa.field(f"c{i}", pa.int64()) for i in range(9)],
            ]
        )
        for bad_col in ("n", "u", "tm", "ls", "fl", "bl"):
            with pytest.raises(ValueError, match="unsupported merge key type"):
                build_merge_clause((bad_col,), bad_schema)
        with pytest.raises(ValueError, match="at most 8"):
            build_merge_clause(tuple(f"c{i}" for i in range(9)), bad_schema)

        # C6: NULL in mergeKeys fails closed BEFORE executing Iceberg MERGE (no silent duplicate insert).
        null_src = tmp_path / "null_src"
        null_src.mkdir()
        pq.write_table(pa.table({"k": ["a"], "v": [10]}, schema=base_schema), null_src / "b0.parquet")
        ckpt_null = tmp_path / "ckpt_null"

        def run_merge() -> None:
            st = (
                spark.readStream.format("parquet")
                .schema(base_schema)
                .load(null_src)
                .groupBy("k")
                .agg(F.sum("v").alias("total"))
            )
            q = (
                st.writeStream.format("iceberg")
                .outputMode("update")
                .option("checkpointLocation", str(ckpt_null))
                .option("mergeKeys", "k")
                .trigger(availableNow=True)
                .toTable("lab.s.null_guard")
            )
            q.awaitTermination()

        run_merge()
        pq.write_table(pa.table({"k": [None], "v": [20]}, schema=base_schema), null_src / "b1.parquet")
        with pytest.raises(ValueError, match="NULL in mergeKeys"):
            run_merge()

        # C7: chained agg, inner distinct, inner limit, inner window must fail closed in update mode.
        base_stream = spark.readStream.format("parquet").schema(base_schema).load(src_dir)
        chained = base_stream.groupBy("k").agg(F.sum("v").alias("s")).groupBy("s").agg(F.count("*").alias("c"))
        with pytest.raises(NotImplementedError):
            chained.writeStream.outputMode("update").option("checkpointLocation", str(tmp_path / "c1")).foreachBatch(
                lambda _df, _id: None
            ).start()
        inner_distinct = base_stream.distinct().groupBy("k").agg(F.sum("v").alias("s"))
        with pytest.raises(NotImplementedError):
            inner_distinct.writeStream.outputMode("update").option(
                "checkpointLocation", str(tmp_path / "c2")
            ).foreachBatch(lambda _df, _id: None).start()
        inner_limit = base_stream.limit(5).groupBy("k").agg(F.sum("v").alias("s"))
        with pytest.raises(NotImplementedError):
            inner_limit.writeStream.outputMode("update").option(
                "checkpointLocation", str(tmp_path / "c3")
            ).foreachBatch(lambda _df, _id: None).start()


def test_streaming_checkpoint_metadata_signature_state_integrity_and_l3_l4(tmp_path: Path) -> None:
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
    _write_events(src_dir, "b0.parquet", [("a", 10, 5), ("a", 25, 15)])

    with SparkSession.builder.create() as spark:
        # H8: restart with modified aggregation on same checkpoint must fail closed.
        q0 = (
            spark.readStream.format("parquet")
            .schema(schema)
            .load(src_dir)
            .groupBy("k")
            .agg(F.sum("v").alias("total"))
            .writeStream.outputMode("update")
            .option("checkpointLocation", str(ckpt_dir))
            .foreachBatch(lambda _df, _id: None)
            .trigger(availableNow=True)
            .start()
        )
        q0.awaitTermination()

        with pytest.raises(ValueError, match="metadata mismatch"):
            (
                spark.readStream.format("parquet")
                .schema(schema)
                .load(src_dir)
                .groupBy("k")
                .agg(F.avg("v").alias("total"))
                .writeStream.outputMode("update")
                .option("checkpointLocation", str(ckpt_dir))
                .foreachBatch(lambda _df, _id: None)
                .trigger(availableNow=True)
                .start()
            )

        # H8: corrupting state_<id>.arrows before commit must fail BEFORE writing commits/<id>.json.
        ckpt_corrupt = tmp_path / "ckpt_corrupt"
        out_corrupt = tmp_path / "out_corrupt"
        from repark_dotnet.streaming import StreamingQuery

        orig_commit = StreamingQuery._commit_batch

        def tamper_and_commit(self: StreamingQuery, batch_id: int, offset_doc: dict, **kwargs: object) -> None:
            state_path = self._checkpoint_dir / "state" / offset_doc["state"]["file"]
            state_path.write_bytes(b"corrupted-arrow-bytes")
            kwargs["verified_state_path"] = None
            orig_commit(self, batch_id, offset_doc, **kwargs)  # type: ignore[arg-type]

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(StreamingQuery, "_commit_batch", tamper_and_commit)
            with pytest.raises(ValueError, match="Corrupt streaming checkpoint"):
                (
                    spark.readStream.format("parquet")
                    .schema(schema)
                    .load(src_dir)
                    .withWatermark("ts", "10 seconds")
                    .groupBy(F.window("ts", "10 seconds"), "k")
                    .agg(F.sum("v").alias("total"))
                    .writeStream.format("parquet")
                    .outputMode("append")
                    .option("checkpointLocation", str(ckpt_corrupt))
                    .trigger(availableNow=True)
                    .start(out_corrupt)
                )
        assert not (ckpt_corrupt / "commits" / f"{0:020d}.json").exists()

        # L3 & L4: window created before withWatermark, renamed via toDF, and negative startTime normalized.
        l3_dir = tmp_path / "src_l3"
        l3_dir.mkdir()
        _write_events(l3_dir, "b0.parquet", [("a", 5, 10), ("a", 30, 20)])
        l3_out = tmp_path / "out_l3"
        l3_ckpt = tmp_path / "ckpt_l3"
        stream_l3 = (
            spark.readStream.format("parquet")
            .schema(schema)
            .load(l3_dir)
            .withColumn("w_orig", F.window("ts", "10 seconds", startTime="-2 seconds"))
            .withWatermark("ts", "10 seconds")
            .toDF("k", "ts", "v", "win")
            .groupBy("win", "k")
            .agg(F.sum("v").alias("total"))
        )
        q_l3 = (
            stream_l3.writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(l3_ckpt))
            .trigger(availableNow=True)
            .start(l3_out)
        )
        q_l3.awaitTermination()
        rows_l3 = spark.read.parquet(l3_out).collect()
        # ts=5s with startTime=-2s (normalized +8s), window=10s -> [-2s, 8s) closed because end=8s <= wm=20s!
        assert [(r.win.start, r.win.end, r.total) for r in rows_l3] == [(_ts_row(-2), _ts_row(8), 10)]

        with pytest.raises(ValueError, match="startTime"):
            F.window("ts", "10 seconds", "5 seconds", "-5 seconds")
