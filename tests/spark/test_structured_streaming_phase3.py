"""Structured Streaming Phase 3: native C# streamingStateStep and stream-static joins."""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import DataFrame as SparkDataFrame
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F


def _ts(seconds: int) -> datetime:
    return datetime(2026, 1, 1, 0, seconds // 60, seconds % 60, tzinfo=timezone.utc)


def test_stream_static_join_with_windowed_watermark_stateful_aggregation(tmp_path: Path) -> None:
    src_dir = tmp_path / "events"
    ckpt_dir = tmp_path / "ckpt"
    out_dir = tmp_path / "out"
    src_dir.mkdir()

    schema = pa.schema(
        [
            pa.field("ts", pa.timestamp("us", tz="UTC"), False),
            pa.field("user_id", pa.int64(), False),
            pa.field("amount", pa.int64(), False),
        ]
    )

    def write_events(name: str, rows: list[tuple[datetime, int, int]]) -> None:
        tbl = pa.table(
            {
                "ts": pa.array([r[0] for r in rows], type=pa.timestamp("us", tz="UTC")),
                "user_id": pa.array([r[1] for r in rows], type=pa.int64()),
                "amount": pa.array([r[2] for r in rows], type=pa.int64()),
            }
        )
        pq.write_table(tbl, src_dir / name)

    with SparkSession.builder.create() as spark:
        dim = spark.createDataFrame([(1, "gold"), (2, "silver")], ["user_id", "tier"])
        stream = (
            spark.readStream.format("parquet")
            .schema(schema)
            .load(src_dir)
            .withWatermark("ts", "5 seconds")
            .join(dim, on="user_id", how="left")
            .groupBy(F.window("ts", "10 seconds"), "tier")
            .agg(F.sum("amount").alias("total"))
            .select(F.col("window").getField("start").alias("w_start"), "tier", "total")
        )

        # Batch 0: window [0, 10s), watermark = 2s - 5s = -3s (window stays open)
        write_events("b0.parquet", [(_ts(1), 1, 10), (_ts(2), 3, 5)])
        q0 = (
            stream.writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(ckpt_dir))
            .trigger(availableNow=True)
            .start(out_dir)
        )
        q0.awaitTermination()
        assert spark.read.parquet(out_dir).collect() == []

        # Batch 1: event at t=20s advances watermark to 15s, closing and emitting [0, 10s)!
        write_events("b1.parquet", [(_ts(4), 1, 20), (_ts(20), 2, 100)])
        q1 = (
            stream.writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(ckpt_dir))
            .trigger(availableNow=True)
            .start(out_dir)
        )
        q1.awaitTermination()
        rows = sorted(
            [(r.w_start, r.tier, r.total) for r in spark.read.parquet(out_dir).collect()],
            key=lambda x: (x[0], "" if x[1] is None else x[1]),
        )
        assert rows == [(datetime(2026, 1, 1, 0, 0), None, 5), (datetime(2026, 1, 1, 0, 0), "gold", 30)]


def test_stream_static_iceberg_dimension_refresh_and_crash_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_dir = tmp_path / "events"
    ckpt_dir = tmp_path / "ckpt"
    warehouse = tmp_path / "warehouse"
    out_dir = tmp_path / "out"
    src_dir.mkdir()

    catalog = NativeCatalog.local(warehouse, name="lab", write_namespaces=["dim"])
    catalog.create_namespace("dim")

    event_schema = pa.schema([pa.field("user_id", pa.int64(), False), pa.field("amount", pa.int64(), False)])

    def write_events(name: str, rows: list[tuple[int, int]]) -> None:
        tbl = pa.table(
            {
                "user_id": pa.array([r[0] for r in rows], type=pa.int64()),
                "amount": pa.array([r[1] for r in rows], type=pa.int64()),
            }
        )
        pq.write_table(tbl, src_dir / name)

    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        # Seed dimension v1: user 1 -> "bronze"
        spark.createDataFrame([(1, "bronze")], "user_id BIGINT, tier STRING").writeTo("lab.dim.users").create()

        def build_stream() -> SparkDataFrame:
            dim_tbl = spark.table("lab.dim.users")
            return (
                spark.readStream.format("parquet")
                .schema(event_schema)
                .load(src_dir)
                .join(dim_tbl, on="user_id", how="inner")
                .select("user_id", "tier", "amount")
            )

        # Batch 0 sees v1 ("bronze")
        write_events("b0.parquet", [(1, 10)])
        q0 = (
            build_stream()
            .writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(ckpt_dir))
            .trigger(availableNow=True)
            .start(out_dir)
        )
        q0.awaitTermination()
        assert [(r.user_id, r.tier, r.amount) for r in spark.read.parquet(out_dir).collect()] == [(1, "bronze", 10)]

        # Update dimension table to v2: user 1 -> "gold"
        spark.createDataFrame([(1, "gold")], "user_id BIGINT, tier STRING").writeTo("lab.dim.users").overwrite(
            F.lit(True)
        )

        # Simulate crash in Batch 1 AFTER WAL offset_doc (with v2 staticSnapshots) is written, BEFORE sink finishes!
        from repark_dotnet.streaming import StreamingQuery

        write_events("b1.parquet", [(1, 25)])
        orig_write_sink = StreamingQuery._write_sink
        crashed = {"once": True}

        def fail_once(self: StreamingQuery, *args: object, **kwargs: object) -> tuple[int, dict[str, object] | None]:
            if crashed["once"]:
                crashed["once"] = False
                raise RuntimeError("simulated crash before sink write")
            return orig_write_sink(self, *args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(StreamingQuery, "_write_sink", fail_once)
        with pytest.raises(RuntimeError, match="simulated crash before sink write"):
            q1 = (
                build_stream()
                .writeStream.format("parquet")
                .outputMode("append")
                .option("checkpointLocation", str(ckpt_dir))
                .trigger(availableNow=True)
                .start(out_dir)
            )
            q1.awaitTermination()

        # Now update dimension table to v3: user 1 -> "platinum" BEFORE recovery restarts!
        spark.createDataFrame([(1, "platinum")], "user_id BIGINT, tier STRING").writeTo("lab.dim.users").overwrite(
            F.lit(True)
        )

        # Restart and recover batch 1: must replay against the v2 ("gold") snapshot recorded in offset_doc,
        # while a subsequent Batch 2 automatically refreshes to v3 ("platinum")!
        write_events("b2.parquet", [(1, 50)])
        q2 = (
            build_stream()
            .writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(ckpt_dir))
            .trigger(availableNow=True)
            .start(out_dir)
        )
        q2.awaitTermination()

        all_rows = sorted(
            [(r.user_id, r.tier, r.amount) for r in spark.read.parquet(out_dir).collect()],
            key=lambda x: x[2],
        )
        assert all_rows == [(1, "bronze", 10), (1, "gold", 25), (1, "platinum", 50)]


def test_streaming_drop_duplicates_and_within_watermark_end_to_end_with_restart(tmp_path: Path) -> None:
    src_dir = tmp_path / "src"
    out_dir = tmp_path / "out"
    ckpt_dir = tmp_path / "ckpt"
    src_dir.mkdir()

    schema = pa.schema(
        [
            ("k", pa.string()),
            ("ts", pa.timestamp("us", tz="UTC")),
            ("v", pa.int64()),
        ]
    )

    def write_batch(name: str, rows: list[tuple[str, int, int]]) -> None:
        pq.write_table(
            pa.table(
                {
                    "k": pa.array([r[0] for r in rows], type=pa.string()),
                    "ts": pa.array(
                        [datetime.fromtimestamp(r[1], tz=timezone.utc) for r in rows], type=pa.timestamp("us", tz="UTC")
                    ),
                    "v": pa.array([r[2] for r in rows], type=pa.int64()),
                }
            ),
            src_dir / name,
        )

    write_batch("b0.parquet", [("a", 10, 1), ("a", 12, 2), ("b", 15, 3)])

    with SparkSession.builder.appName("streaming-phase3b-dedup").getOrCreate() as spark:
        # 1. Fail-closed validations: complete mode rejected & withinWatermark without watermark rejected.
        raw = spark.readStream.format("parquet").schema(schema).load(src_dir)
        with pytest.raises(ValueError, match="Complete output mode"):
            (
                raw.dropDuplicates(["k"])
                .writeStream.format("memory")
                .queryName("bad_complete")
                .outputMode("complete")
                .trigger(availableNow=True)
                .start()
            )
        with pytest.raises(ValueError, match="watermark"):
            (
                raw.dropDuplicatesWithinWatermark(["k"])
                .writeStream.format("memory")
                .queryName("bad_nowm")
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )

        # 2. Cross-batch dropDuplicatesWithinWatermark with restart recovery.
        def run_trigger() -> None:
            stream = (
                spark.readStream.format("parquet")
                .schema(schema)
                .load(src_dir)
                .withWatermark("ts", "10 seconds")
                .dropDuplicatesWithinWatermark(["k"])
            )
            q = (
                stream.writeStream.format("parquet")
                .outputMode("append")
                .option("checkpointLocation", str(ckpt_dir))
                .trigger(availableNow=True)
                .start(out_dir)
            )
            q.awaitTermination()

        # Batch 0: admits ("a", 1), ("b", 3); watermark advances to 5s (a expires at 20s, b expires at 25s).
        run_trigger()
        assert sorted((r.k, r.v) for r in spark.read.parquet(out_dir).collect()) == [("a", 1), ("b", 3)]

        # Batch 1: "a" duplicate within watermark dropped; "c" at 40s advances watermark to 30s -> evicts "a" & "b"!
        write_batch("b1.parquet", [("a", 18, 99), ("c", 40, 4)])
        run_trigger()
        assert sorted((r.k, r.v) for r in spark.read.parquet(out_dir).collect()) == [("a", 1), ("b", 3), ("c", 4)]

        # Batch 2 (fresh restart): late "a" at 20s dropped (<= 30s), fresh "a" at 45s re-admitted after eviction!
        write_batch("b2.parquet", [("a", 20, 88), ("a", 45, 5)])
        run_trigger()
        assert sorted((r.k, r.v) for r in spark.read.parquet(out_dir).collect()) == [
            ("a", 1),
            ("a", 5),
            ("b", 3),
            ("c", 4),
        ]


def test_iceberg_read_stream_starting_timestamp_max_bytes_and_skip_delete_overwrite(tmp_path: Path) -> None:
    from repark_dotnet.iceberg import IcebergConflict, NativeCatalog

    warehouse = tmp_path / "wh"
    catalog = NativeCatalog.local(warehouse, write_namespaces=("stream_n9",))
    catalog.create_namespace("stream_n9")

    with SparkSession.builder.appName("streaming-phase3b-iceberg-n9").getOrCreate() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, tag STRING").writeTo("lab.stream_n9.src").create()
        snap1 = catalog.inspect(("stream_n9", "src"))["snapshot_id"]
        assert snap1 is not None

        # Ensure a strictly newer millisecond timestamp before snap2.
        import time

        time.sleep(0.02)
        ts_before_snap2 = int(time.time() * 1000)
        time.sleep(0.01)

        spark.createDataFrame([(3, "c")], "id BIGINT, tag STRING").writeTo("lab.stream_n9.src").append()
        # Whole-file DELETE (operation="delete") + partial OVERWRITE (operation="overwrite") + APPENDs.
        spark.sql("DELETE FROM lab.stream_n9.src WHERE id = 3").collect()
        spark.createDataFrame([(4, "d")], "id BIGINT, tag STRING").writeTo("lab.stream_n9.src").append()
        spark.createDataFrame([(2, "e")], "id BIGINT, tag STRING").writeTo("lab.stream_n9.src").overwrite(
            F.col("id") == F.lit(2)
        )
        spark.createDataFrame([(6, "f")], "id BIGINT, tag STRING").writeTo("lab.stream_n9.src").append()

        # 1. Mutual exclusion between startingSnapshotId and startingTimestamp.
        with pytest.raises(ValueError, match="cannot both be specified"):
            (
                spark.readStream.format("iceberg")
                .option("startingSnapshotId", str(snap1))
                .option("startingTimestamp", str(ts_before_snap2))
                .load("lab.stream_n9.src")
            )

        # 2. Fail-closed default: without skipDeleteSnapshots/skipOverwriteSnapshots, non-append raises IcebergConflict.
        with pytest.raises(IcebergConflict):
            (
                spark.readStream.format("iceberg")
                .option("startingTimestamp", str(ts_before_snap2))
                .load("lab.stream_n9.src")
                .writeStream.format("memory")
                .queryName("fail_del")
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )

        # 3. With startingTimestamp + skipDeleteSnapshots + skipOverwriteSnapshots + maxBytesPerTrigger=1 (1 snap/batch):
        # skips DELETE and OVERWRITE cleanly while reading all 3 append snapshots (ids 3, 4, 6) across micro-batches!
        q_ok = (
            spark.readStream.format("iceberg")
            .option("startingTimestamp", str(ts_before_snap2))
            .option("maxBytesPerTrigger", "1")
            .option("skipDeleteSnapshots", "true")
            .option("skipOverwriteSnapshots", "true")
            .load("lab.stream_n9.src")
            .writeStream.format("memory")
            .queryName("n9_ok")
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q_ok.awaitTermination()
        got = sorted((r.id, r.tag) for r in spark.table("n9_ok").collect())
        assert got == [(3, "c"), (4, "d"), (6, "f")]
        # maxBytesPerTrigger=1 forces multiple micro-batches (at least 1 per snapshot).
        assert len(q_ok.recentProgress) >= 3


def test_streaming_dedup_selectexpr_fails_closed_and_inline_watermark_guards(tmp_path: Path) -> None:
    """Audit regressions: SQL/selectExpr over dropDuplicates fails closed; mutated eventTime/explode disables inline WM; binding IDs never collide."""
    from repark_dotnet._streaming_state import can_observe_watermark_inline, plan_has_dedup

    src_dir = tmp_path / "src_audit"
    src_dir.mkdir()
    t0 = datetime(2026, 4, 1, 0, 0, 0, tzinfo=timezone.utc)
    pq.write_table(
        pa.table(
            {
                "k": pa.array(["a", "a", "b"], type=pa.string()),
                "ts": pa.array(
                    [t0, t0 + timedelta(seconds=10), t0 + timedelta(seconds=20)], type=pa.timestamp("us", tz="UTC")
                ),
                "arr": pa.array([[], ["x"], ["y"]], type=pa.list_(pa.string())),
            }
        ),
        src_dir / "b0.parquet",
    )
    schema = pa.schema(
        [
            ("k", pa.string()),
            ("ts", pa.timestamp("us", tz="UTC")),
            ("arr", pa.list_(pa.string())),
        ]
    )

    with SparkSession.builder.getOrCreate() as spark:
        stream_df = spark.readStream.schema(schema).parquet(str(src_dir))

        # 1. selectExpr wrapping dropDuplicates must be detected by plan_has_dedup and never silently pass through.
        wrapped_dedup = stream_df.dropDuplicates(["k"]).selectExpr("k", "ts")
        assert plan_has_dedup(wrapped_dedup._frame._plan) is True
        with pytest.raises((ValueError, NotImplementedError)):
            (
                wrapped_dedup.writeStream.format("memory")
                .queryName("wrapped_dedup_fail")
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )

        # 2. Mutating eventTime column or applying row-dropping explode disables inline watermark observation.
        mutated = stream_df.withWatermark("ts", "5 seconds").withColumn("ts", F.lit(t0))
        assert can_observe_watermark_inline(mutated._frame._plan, "ts", mutated._frame.schema) is False
        exploded = stream_df.withWatermark("ts", "5 seconds").select(
            F.col("k"), F.col("ts"), F.explode(F.col("arr")).alias("elem")
        )
        assert can_observe_watermark_inline(exploded._frame._plan, "ts", exploded._frame.schema) is False

        # 3. Shared SQL view/subplan inside BOTH pre_agg_plan and pre_watermark_plan must not suffer v0 binding collision.
        filtered = (
            stream_df.selectExpr("k", "ts", "arr")
            .withWatermark("ts", "5 seconds")
            .select(F.col("k"), F.col("ts"), F.explode(F.col("arr")).alias("elem"))
            .dropDuplicates(["k", "elem"])
        )
        q = (
            filtered.writeStream.format("memory")
            .queryName("no_v0_collision")
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()
        assert sorted((r.k, r.elem) for r in spark.table("no_v0_collision").collect()) == [("a", "x"), ("b", "y")]


def test_streaming_recovery_preserves_state_and_pins_empty_and_uuid_changed_static_iceberg(tmp_path: Path) -> None:
    """Audit regressions: recovery does not overwrite state_N.arrows; empty static Iceberg is pinned as None; UUID change fails closed."""
    from repark_dotnet.iceberg import IcebergConflict

    wh = tmp_path / "wh_audit"
    src_dir = tmp_path / "src_rec"
    ckpt_empty = tmp_path / "ckpt_empty_pin"
    ckpt_uuid = tmp_path / "ckpt_uuid_pin"
    src_dir.mkdir()
    pq.write_table(
        pa.table({"k": pa.array(["a", "a", "b"], type=pa.string()), "v": pa.array([1, 2, 3], type=pa.int64())}),
        src_dir / "b0.parquet",
    )
    schema = pa.schema([("k", pa.string()), ("v", pa.int64())])

    # 1. Empty static Iceberg table pinned on batch 0; simulate crash after offset write, then mutate static table before recovery.
    catalog = NativeCatalog.local(wh, write_namespaces=("rec",))
    catalog.create_namespace("rec")
    with SparkSession.builder.getOrCreate() as spark:
        spark.register_catalog("lab", catalog)
        spark.sql("CREATE TABLE lab.rec.dim (k STRING, label STRING) USING iceberg")

        # Run a failing foreachBatch so offsets/0.json and state/state_0.arrows exist without commits/0.json.
        stream_df = spark.readStream.schema(schema).parquet(str(src_dir))
        dim_df = spark.table("lab.rec.dim")
        joined = stream_df.join(dim_df, on="k", how="left").dropDuplicates(["k"])

        def crash_sink(_batch_df: SparkDataFrame, _batch_id: int) -> None:
            raise RuntimeError("simulated crash before commit")

        with pytest.raises(RuntimeError, match="simulated crash"):
            (
                joined.writeStream.foreachBatch(crash_sink)
                .option("checkpointLocation", str(ckpt_empty))
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )
        state0_path = ckpt_empty / "state" / "state_00000000000000000000.arrows"
        assert state0_path.is_file()
        state0_before = state0_path.read_bytes()

        # Insert rows into previously-empty static dim table BEFORE recovery!
        spark.sql("INSERT INTO lab.rec.dim VALUES ('a', 'late_label')")

        # Recover in a fresh query: batch 0 must still see empty dim (None labels) AND leave state_0.arrows untouched!
        seen_rows: list[tuple[str, int, str | None]] = []

        def ok_sink(batch_df: SparkDataFrame, _batch_id: int) -> None:
            for r in batch_df.collect():
                seen_rows.append((r.k, r.v, r.label))

        q_rec = (
            joined.writeStream.foreachBatch(ok_sink)
            .option("checkpointLocation", str(ckpt_empty))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q_rec.awaitTermination()
        assert sorted(seen_rows) == [("a", 1, None), ("b", 3, None)]
        assert state0_path.read_bytes() == state0_before

        # 2. Drop and recreate static Iceberg table (UUID changes) before recovery -> must fail closed with IcebergConflict!
        stream_df2 = spark.readStream.schema(schema).parquet(str(src_dir))
        dim_df2 = spark.table("lab.rec.dim")
        joined2 = stream_df2.join(dim_df2, on="k", how="left")
        with pytest.raises(RuntimeError, match="simulated crash"):
            (
                joined2.writeStream.foreachBatch(crash_sink)
                .option("checkpointLocation", str(ckpt_uuid))
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )
        spark.sql("DROP TABLE lab.rec.dim")
        spark.sql("CREATE TABLE lab.rec.dim (k STRING, label STRING) USING iceberg")
        spark.sql("INSERT INTO lab.rec.dim VALUES ('a', 'recreated')")

        stream_df3 = spark.readStream.schema(schema).parquet(str(src_dir))
        dim_df3 = spark.table("lab.rec.dim")
        joined3 = stream_df3.join(dim_df3, on="k", how="left")
        with pytest.raises(IcebergConflict):
            (
                joined3.writeStream.foreachBatch(ok_sink)
                .option("checkpointLocation", str(ckpt_uuid))
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )


def test_streaming_iceberg_starting_timestamp_and_option_conflict_guards(tmp_path: Path) -> None:
    """Audit regressions: startingTimestamp after head doesn't skip future snaps; first_idx==0 still enforces skipDeleteSnapshots; conflicting option aliases fail."""
    from repark_dotnet.iceberg import IcebergConflict

    wh = tmp_path / "wh_ts_guard"
    ckpt = tmp_path / "ckpt_ts_guard"

    catalog = NativeCatalog.local(wh, write_namespaces=("tsg",))
    catalog.create_namespace("tsg")
    with SparkSession.builder.getOrCreate() as spark:
        spark.register_catalog("lab", catalog)
        spark.sql("CREATE TABLE lab.tsg.src (id BIGINT, tag STRING) USING iceberg")
        spark.sql("INSERT INTO lab.tsg.src VALUES (1, 'a')")
        spark.sql("DELETE FROM lab.tsg.src WHERE id = 1")
        spark.sql("INSERT INTO lab.tsg.src VALUES (2, 'b')")

        # 1. Conflicting camelCase + kebab-case options must fail closed.
        with pytest.raises(ValueError, match="Conflicting"):
            (
                spark.readStream.format("iceberg")
                .option("skipDeleteSnapshots", "true")
                .option("skip-delete-snapshots", "false")
                .load("lab.tsg.src")
            )

        # 2. startingTimestamp=0 (first_idx == 0) MUST still enforce skipDeleteSnapshots=False (fail closed)!
        with pytest.raises(IcebergConflict):
            (
                spark.readStream.format("iceberg")
                .option("startingTimestamp", "0")
                .load("lab.tsg.src")
                .writeStream.format("memory")
                .queryName("ts_zero_fail")
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )

        # 3. startingTimestamp after latest snapshot must return 0 rows without mutating anchor, then pick up later snaps.
        future_ms = int(time.time() * 1000) + 50
        collected_future: list[tuple[int, str]] = []

        def collect_future(batch_df: SparkDataFrame, _batch_id: int) -> None:
            for r in batch_df.collect():
                collected_future.append((r.id, r.tag))

        q_future = (
            spark.readStream.format("iceberg")
            .option("startingTimestamp", str(future_ms))
            .load("lab.tsg.src")
            .writeStream.foreachBatch(collect_future)
            .option("checkpointLocation", str(ckpt))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q_future.awaitTermination()
        assert collected_future == []

        time.sleep(0.08)
        spark.sql("INSERT INTO lab.tsg.src VALUES (3, 'future_row')")
        q_future2 = (
            spark.readStream.format("iceberg")
            .option("startingTimestamp", str(future_ms))
            .load("lab.tsg.src")
            .writeStream.foreachBatch(collect_future)
            .option("checkpointLocation", str(ckpt))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q_future2.awaitTermination()
        assert collected_future == [(3, "future_row")]
