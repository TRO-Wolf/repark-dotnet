"""Tests for Structured Streaming micro-batch sources, checkpointed sinks, and query lifecycle."""

from __future__ import annotations

import json
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import repark_dotnet as rp
from repark_dotnet.iceberg import Catalog
from repark_dotnet.iceberg._types import IcebergConflict
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql.errors import AnalysisException
from repark_dotnet.spark.sql.types import IntegerType, StringType, StructField, StructType


def _write_parquet(path: Path, rows: dict[str, list[object]]) -> None:
    pq.write_table(pa.table(rows), path)


def _catalog_spark(root: Path, alias: str = "ice") -> SparkSession:
    cat = Catalog.local(root, write_namespaces=("app",))
    cat.create_namespace("app", if_not_exists=True)
    spark = SparkSession.builder.appName("streaming-iceberg").getOrCreate()
    spark.register_catalog(alias, cat)
    return spark


def test_parquet_directory_stream_incremental_restart_and_triggers(tmp_path: Path) -> None:
    src = tmp_path / "src_parquet"
    dst = tmp_path / "dst_parquet"
    ckpt = tmp_path / "ckpt_parquet"
    src.mkdir()

    _write_parquet(src / "part_001.parquet", {"id": [1, 2], "val": [10, 20]})
    _write_parquet(src / "part_002.parquet", {"id": [3, 4], "val": [30, 40]})
    _write_parquet(src / "part_003.parquet", {"id": [5], "val": [50]})

    # once=True with maxFilesPerTrigger=1 processes exactly 1 file.
    with SparkSession.builder.appName("stream-once").getOrCreate() as spark:
        sdf = (
            spark.readStream.format("parquet")
            .option("maxFilesPerTrigger", 1)
            .load(src)
            .withColumn("doubled", F.col("val") * 2)
        )
        assert sdf.isStreaming is True
        q1 = (
            sdf.writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(once=True)
            .start(dst)
        )
        q1.awaitTermination()
        assert q1.isActive is False
        assert q1.lastProgress is not None
        assert q1.lastProgress["batchId"] == 0
        assert len(q1.recentProgress) == 1
        rows_after_once = spark.read.parquet(dst).orderBy("id").collect()
        assert [(r.id, r.doubled) for r in rows_after_once] == [(1, 20), (2, 40)]

    # Restart in a fresh session with availableNow=True drains remaining 2 files in 2 batches.
    with SparkSession.builder.appName("stream-avail").getOrCreate() as spark:
        sdf = (
            spark.readStream.format("parquet")
            .option("maxFilesPerTrigger", 1)
            .load(src)
            .withColumn("doubled", F.col("val") * 2)
        )
        q2 = (
            sdf.writeStream.format("parquet")
            .outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .start(dst)
        )
        q2.awaitTermination()
        assert len(q2.recentProgress) == 2
        assert [p["batchId"] for p in q2.recentProgress] == [1, 2]
        assert q2.id == q1.id
        assert q2.runId != q1.runId
        rows = spark.read.parquet(dst).orderBy("id").collect()
        assert [(r.id, r.doubled) for r in rows] == [(1, 20), (2, 40), (3, 60), (4, 80), (5, 100)]

    # Arriving new file after restart is processed once with zero duplicate rows.
    _write_parquet(src / "part_004.parquet", {"id": [6], "val": [60]})
    with SparkSession.builder.appName("stream-resume").getOrCreate() as spark:
        sdf = spark.readStream.parquet(src).withColumn("doubled", F.col("val") * 2)
        q3 = (
            sdf.writeStream.format("parquet")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .start(dst)
        )
        q3.awaitTermination()
        assert len(q3.recentProgress) == 1
        assert q3.recentProgress[0]["batchId"] == 3
        rows = spark.read.parquet(dst).orderBy("id").collect()
        assert [(r.id, r.doubled) for r in rows] == [(1, 20), (2, 40), (3, 60), (4, 80), (5, 100), (6, 120)]


def test_empty_directory_requires_schema_and_file_formats_csv_json_arrow(tmp_path: Path) -> None:
    empty_dir = tmp_path / "empty_csv"
    empty_dir.mkdir()
    with SparkSession.builder.appName("stream-formats").getOrCreate() as spark:
        with pytest.raises(ValueError, match="Schema must be specified"):
            spark.readStream.csv(empty_dir)

        ddl_schema = StructType([StructField("id", IntegerType()), StructField("label", StringType())])
        csv_stream = (
            spark.readStream.format("csv")
            .option("header", "true")
            .option("sep", ";")
            .schema(ddl_schema)
            .load(empty_dir)
        )
        assert csv_stream.columns == ["id", "label"]

        # Drop a CSV file after constructing the stream and drain to JSON sink.
        (empty_dir / "batch1.csv").write_text("id;label\n1;alpha\n2;beta\n", encoding="utf-8")
        json_out = tmp_path / "out_json"
        q = (
            csv_stream.writeStream.format("json")
            .option("checkpointLocation", str(tmp_path / "ckpt_csv_json"))
            .trigger(availableNow=True)
            .start(json_out)
        )
        q.awaitTermination()
        json_files = sorted(json_out.glob("part-*.ndjson"))
        assert len(json_files) == 1
        read_back = spark.read.json(json_files[0]).orderBy("id").collect()
        assert [(r.id, r.label) for r in read_back] == [(1, "alpha"), (2, "beta")]

        # JSON directory source -> Arrow sink -> CSV sink round-trip.
        arrow_out = tmp_path / "out_arrow"
        q_arrow = (
            spark.readStream.json(json_out)
            .writeStream.format("arrow")
            .option("checkpointLocation", str(tmp_path / "ckpt_json_arrow"))
            .trigger(availableNow=True)
            .start(arrow_out)
        )
        q_arrow.awaitTermination()
        arrow_files = sorted(arrow_out.glob("part-*.arrows"))
        assert len(arrow_files) == 1
        assert [(r.id, r.label) for r in spark.read.arrow(arrow_files[0]).orderBy("id").collect()] == [
            (1, "alpha"),
            (2, "beta"),
        ]

        csv_out = tmp_path / "out_csv"
        q_csv = (
            spark.readStream.arrow(arrow_out)
            .writeStream.format("csv")
            .option("header", "true")
            .option("checkpointLocation", str(tmp_path / "ckpt_arrow_csv"))
            .trigger(availableNow=True)
            .start(csv_out)
        )
        q_csv.awaitTermination()
        csv_files = sorted(csv_out.glob("part-*.csv"))
        assert len(csv_files) == 1
        assert [
            (r.id, r.label) for r in spark.read.option("header", "true").csv(csv_files[0]).orderBy("id").collect()
        ] == [(1, "alpha"), (2, "beta")]


def test_iceberg_to_iceberg_append_starting_snapshot_and_chunking(tmp_path: Path) -> None:
    root = tmp_path / "warehouse"
    ckpt_all = tmp_path / "ckpt_all"
    ckpt_from = tmp_path / "ckpt_from"

    with _catalog_spark(root) as spark:
        cat = spark._session._catalogs["ice"]
        spark.createDataFrame([(1, "a"), (2, "b")], ["id", "grp"]).writeTo("ice.app.src").create()
        s1 = cat.inspect(("app", "src"))["snapshot_id"]
        assert s1 is not None
        spark.createDataFrame([(3, "a")], ["id", "grp"]).writeTo("ice.app.src").append()
        spark.createDataFrame([(4, "b"), (5, "a")], ["id", "grp"]).writeTo("ice.app.src").append()

        # Stream with maxSnapshotsPerTrigger=1 chunks all 3 snapshots into 3 micro-batches.
        q = (
            spark.readStream.format("iceberg")
            .option("maxSnapshotsPerTrigger", 1)
            .table("ice.app.src")
            .withColumn("id10", F.col("id") * 10)
            .writeStream.outputMode("append")
            .partitionBy("grp")
            .option("checkpointLocation", str(ckpt_all))
            .trigger(availableNow=True)
            .toTable("ice.app.dst_all")
        )
        q.awaitTermination()
        assert len(q.recentProgress) == 3
        assert [(r.id, r.grp, r.id10) for r in spark.table("ice.app.dst_all").orderBy("id").collect()] == [
            (1, "a", 10),
            (2, "b", 20),
            (3, "a", 30),
            (4, "b", 40),
            (5, "a", 50),
        ]

        # Append a 4th snapshot and resume -> only new row ingested.
        spark.createDataFrame([(6, "c")], ["id", "grp"]).writeTo("ice.app.src").append()
        q_resume = (
            spark.readStream.table("ice.app.src")
            .withColumn("id10", F.col("id") * 10)
            .writeStream.outputMode("append")
            .partitionBy("grp")
            .option("checkpointLocation", str(ckpt_all))
            .trigger(availableNow=True)
            .toTable("ice.app.dst_all")
        )
        q_resume.awaitTermination()
        assert len(q_resume.recentProgress) == 1
        assert [(r.id, r.grp, r.id10) for r in spark.table("ice.app.dst_all").orderBy("id").collect()] == [
            (1, "a", 10),
            (2, "b", 20),
            (3, "a", 30),
            (4, "b", 40),
            (5, "a", 50),
            (6, "c", 60),
        ]

        # startingSnapshotId skips s1 and only streams snapshots strictly after s1.
        q_from = (
            spark.readStream.format("iceberg")
            .option("startingSnapshotId", s1)
            .table("ice.app.src")
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(ckpt_from))
            .trigger(availableNow=True)
            .toTable("ice.app.dst_from")
        )
        q_from.awaitTermination()
        assert [r.id for r in spark.table("ice.app.dst_from").orderBy("id").collect()] == [3, 4, 5, 6]

        # Non-append overwrite on source must be rejected with IcebergConflict.
        spark.createDataFrame([(99, "z")], ["id", "grp"]).writeTo("ice.app.src").overwritePartitions()
        with pytest.raises(IcebergConflict, match="non-append"):
            (
                spark.readStream.table("ice.app.src")
                .writeStream.outputMode("append")
                .option("checkpointLocation", str(ckpt_from))
                .trigger(availableNow=True)
                .toTable("ice.app.dst_from")
            )


def test_iceberg_complete_mode_stateful_aggregation_across_restarts(tmp_path: Path) -> None:
    root = tmp_path / "warehouse_complete"
    ckpt = tmp_path / "ckpt_complete"

    with _catalog_spark(root) as spark:
        spark.createDataFrame(
            pa.table(
                {
                    "tag": pa.array([b"\x01", b"\x02", b"\x01"], type=pa.binary()),
                    "amount": pa.array([10, 20, 5], type=pa.int64()),
                }
            )
        ).writeTo("ice.app.events").create()

        def build_query(sp: SparkSession) -> None:
            q = (
                sp.readStream.table("ice.app.events")
                .groupBy("tag")
                .agg(F.sum("amount").alias("total"), F.count("*").alias("cnt"))
                .writeStream.outputMode("complete")
                .option("checkpointLocation", str(ckpt))
                .trigger(availableNow=True)
                .toTable("ice.app.totals")
            )
            q.awaitTermination()

        build_query(spark)
        rows1 = spark.table("ice.app.totals").orderBy("tag").collect()
        assert [(r.tag, r.total, r.cnt) for r in rows1] == [(b"\x01", 15, 2), (b"\x02", 20, 1)]

        # Append batch 2 and recompute complete aggregation in a fresh SparkSession.
        spark.createDataFrame(
            pa.table(
                {
                    "tag": pa.array([b"\x02", b"\x03"], type=pa.binary()),
                    "amount": pa.array([7, 100], type=pa.int64()),
                }
            )
        ).writeTo("ice.app.events").append()

    with _catalog_spark(root) as spark2:
        q2 = (
            spark2.readStream.table("ice.app.events")
            .groupBy("tag")
            .agg(F.sum("amount").alias("total"), F.count("*").alias("cnt"))
            .writeStream.outputMode("complete")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.totals")
        )
        q2.awaitTermination()
        rows2 = spark2.table("ice.app.totals").orderBy("tag").collect()
        assert [(r.tag, r.total, r.cnt) for r in rows2] == [
            (b"\x01", 15, 2),
            (b"\x02", 27, 2),
            (b"\x03", 100, 1),
        ]


def test_iceberg_crash_recovery_lost_ack_and_pre_write_crash(tmp_path: Path) -> None:
    root = tmp_path / "warehouse_recovery"
    ckpt = tmp_path / "ckpt_recovery"

    with _catalog_spark(root) as spark:
        spark.createDataFrame([(1, 100), (2, 200)], ["id", "v"]).writeTo("ice.app.src").create()
        q0 = (
            spark.readStream.table("ice.app.src")
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.dst")
        )
        q0.awaitTermination()

        spark.createDataFrame([(3, 300)], ["id", "v"]).writeTo("ice.app.src").append()
        q1 = (
            spark.readStream.table("ice.app.src")
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.dst")
        )
        q1.awaitTermination()
        assert [(r.id, r.v) for r in spark.table("ice.app.dst").orderBy("id").collect()] == [
            (1, 100),
            (2, 200),
            (3, 300),
        ]

        # Simulate lost-ack crash: Iceberg batch 1 committed, but commits/1.json was lost before disk sync.
        commit1 = ckpt / "commits" / f"{1:020d}.json"
        assert commit1.is_file()
        commit1.unlink()

        # Also add batch 2 before restarting so recovery reconciles batch 1 AND processes batch 2 cleanly!
        spark.createDataFrame([(4, 400)], ["id", "v"]).writeTo("ice.app.src").append()

    with _catalog_spark(root) as spark2:
        q_rec = (
            spark2.readStream.table("ice.app.src")
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.dst")
        )
        q_rec.awaitTermination()
        assert commit1.is_file()
        rec_doc = json.loads(commit1.read_bytes())["payload"]
        assert rec_doc["sinkReceipt"]["reconciled"] is True
        # Exactly 4 rows — batch 1 was reconciled without duplication, and batch 2 landed cleanly.
        assert [(r.id, r.v) for r in spark2.table("ice.app.dst").orderBy("id").collect()] == [
            (1, 100),
            (2, 200),
            (3, 300),
            (4, 400),
        ]

        # Now simulate a pre-write crash on batch 3: write a valid signed offset WAL before sink write runs.
        from hashlib import sha256
        from uuid import UUID, uuid5

        from repark_dotnet._job_checkpoint import encoded

        cat2 = spark2._session._catalogs["ice"]
        prev_src_snap = cat2.inspect(("app", "src"))["snapshot_id"]
        spark2.createDataFrame([(5, 500)], ["id", "v"]).writeTo("ice.app.src").append()
        src_head = cat2.inspect(("app", "src"))
        dst_head = cat2.inspect(("app", "dst"))
        meta = json.loads((ckpt / "metadata.json").read_bytes())["payload"]
        commit3_id = str(uuid5(UUID(meta["id"]), "batch-3"))
        offset3_payload = {
            "batchId": 3,
            "commitId": commit3_id,
            "sourceOffset": {
                "kind": "iceberg",
                "tableUuid": src_head["uuid"],
                "ref": "main",
                "startSnapshotId": prev_src_snap,
                "endSnapshotId": src_head["snapshot_id"],
            },
            "target": {
                "format": "iceberg",
                "target": "ice.app.dst",
                "mode": "append",
                "tableUuid": dst_head["uuid"],
                "expectedSnapshotId": dst_head["snapshot_id"],
            },
        }
        (ckpt / "offsets" / f"{3:020d}.json").write_bytes(
            encoded({"payload": offset3_payload, "sha256": sha256(encoded(offset3_payload)).hexdigest()})
        )

        # Restart reconciles (_MissingReceipt -> replays batch 3 with deterministic commitId).
        q_replay = (
            spark2.readStream.table("ice.app.src")
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.dst")
        )
        q_replay.awaitTermination()
        assert (ckpt / "commits" / f"{3:020d}.json").is_file()
        assert [(r.id, r.v) for r in spark2.table("ice.app.dst").orderBy("id").collect()] == [
            (1, 100),
            (2, 200),
            (3, 300),
            (4, 400),
            (5, 500),
        ]


def test_file_sink_crash_recovery_zero_duplicates(tmp_path: Path) -> None:
    src = tmp_path / "src"
    dst = tmp_path / "dst"
    ckpt = tmp_path / "ckpt"
    src.mkdir()
    _write_parquet(src / "a.parquet", {"id": [1, 2]})

    with SparkSession.builder.appName("file-crash-rec").getOrCreate() as spark:
        q = (
            spark.readStream.parquet(src)
            .writeStream.format("parquet")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .start(dst)
        )
        q.awaitTermination()

        # Simulate crash after part file replaced but before commits/0.json written.
        (ckpt / "commits" / f"{0:020d}.json").unlink()
        _write_parquet(src / "b.parquet", {"id": [3]})

        q2 = (
            spark.readStream.parquet(src)
            .writeStream.format("parquet")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .start(dst)
        )
        q2.awaitTermination()
        assert [r.id for r in spark.read.parquet(dst).orderBy("id").collect()] == [1, 2, 3]
        assert len(list(dst.glob("part-*.parquet"))) == 2


def test_checkpoint_corruption_mismatch_and_lock_contention(tmp_path: Path) -> None:
    src = tmp_path / "src"
    dst = tmp_path / "dst"
    dst2 = tmp_path / "dst2"
    ckpt = tmp_path / "ckpt"
    src.mkdir()
    _write_parquet(src / "a.parquet", {"id": [1]})

    with SparkSession.builder.appName("ckpt-guards").getOrCreate() as spark:
        q = (
            spark.readStream.parquet(src)
            .writeStream.format("parquet")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .start(dst)
        )
        q.awaitTermination()

        # Different sink target on same checkpoint -> metadata mismatch error.
        with pytest.raises(ValueError, match="metadata mismatch"):
            (
                spark.readStream.parquet(src)
                .writeStream.format("parquet")
                .option("checkpointLocation", str(ckpt))
                .trigger(availableNow=True)
                .start(dst2)
            )

        # Different outputMode -> metadata mismatch error.
        with pytest.raises(ValueError, match="metadata mismatch"):
            (
                spark.readStream.parquet(src)
                .writeStream.format("parquet")
                .outputMode("complete")
                .option("checkpointLocation", str(ckpt))
                .trigger(availableNow=True)
                .start(dst)
            )

        # Missing checkpointLocation for file sink -> ValueError.
        with pytest.raises(ValueError, match="checkpointLocation"):
            spark.readStream.parquet(src).writeStream.format("parquet").trigger(availableNow=True).start(dst)

        # Tampering with an offset file triggers checksum failure.
        offset0 = ckpt / "offsets" / f"{0:020d}.json"
        original_bytes = offset0.read_bytes()
        offset0.write_text('{"payload":{"batchId":0},"sha256":"bad"}', encoding="utf-8")
        with pytest.raises(ValueError, match="Corrupt streaming checkpoint"):
            (
                spark.readStream.parquet(src)
                .writeStream.format("parquet")
                .option("checkpointLocation", str(ckpt))
                .trigger(availableNow=True)
                .start(dst)
            )
        offset0.write_bytes(original_bytes)

        # Memory sink rejects persistent checkpointLocation.
        with pytest.raises(ValueError, match="does not support a persistent checkpointLocation"):
            (
                spark.readStream.format("rate")
                .option("rowsPerBatch", 1)
                .load()
                .writeStream.format("memory")
                .queryName("mem_no_ckpt")
                .option("checkpointLocation", str(tmp_path / "mem_ckpt"))
                .trigger(availableNow=True)
                .start()
            )

        # Active lock contention rejects a second concurrent query on the same checkpoint.
        contended_ckpt = tmp_path / "contended_ckpt"
        contended_out = tmp_path / "contended_out"
        q_live = (
            spark.readStream.format("rate")
            .option("rowsPerBatch", 1)
            .load()
            .writeStream.format("parquet")
            .option("checkpointLocation", str(contended_ckpt))
            .trigger(processingTime="200 milliseconds")
            .start(contended_out)
        )
        try:
            with pytest.raises(RuntimeError, match="already locked"):
                (
                    spark.readStream.format("rate")
                    .option("rowsPerBatch", 1)
                    .load()
                    .writeStream.format("parquet")
                    .option("checkpointLocation", str(contended_ckpt))
                    .trigger(processingTime="200 milliseconds")
                    .start(contended_out)
                )
        finally:
            q_live.stop()


def test_stream_static_join_stream_sql_view_and_stream_stream_rejection(tmp_path: Path) -> None:
    root = tmp_path / "warehouse_sql"
    src = tmp_path / "src_events"
    src.mkdir()
    _write_parquet(src / "e1.parquet", {"id": [1, 2, 3], "amt": [10, 20, 30]})

    with _catalog_spark(root) as spark:
        dim = spark.createDataFrame([(1, "gold"), (2, "silver")], ["id", "tier"])
        dim.createOrReplaceTempView("dim_static")
        spark.createDataFrame([(1, "init")], ["id", "tier"]).writeTo("ice.app.out_tbl").create()

        stream_a = spark.readStream.parquet(src)
        stream_b = spark.readStream.parquet(src)

        # Stream-static join works natively in C#.
        joined = stream_a.join(dim, on="id", how="inner")
        assert joined.isStreaming is True
        q_join = joined.writeStream.format("memory").queryName("joined_mem").trigger(availableNow=True).start()
        q_join.awaitTermination()
        assert [(r.id, r.amt, r.tier) for r in spark.table("joined_mem").orderBy("id").collect()] == [
            (1, 10, "gold"),
            (2, 20, "silver"),
        ]

        # Stream-stream join is rejected cleanly.
        with pytest.raises(NotImplementedError, match="Stream-stream joins"):
            stream_a.join(stream_b, on="id").writeStream.format("memory").queryName("bad").trigger(
                availableNow=True
            ).start()

        # Streaming temp view + SQL query stays streaming, while unrelated batch SQL stays batch!
        stream_a.createOrReplaceTempView("stream_events")
        batch_check = spark.sql("SELECT id, tier FROM dim_static ORDER BY id")
        assert batch_check.isStreaming is False
        assert [(r.id, r.tier) for r in batch_check.collect()] == [(1, "gold"), (2, "silver")]

        sql_stream = spark.sql(
            "SELECT e.id, e.amt * 3 AS tripled, d.tier FROM stream_events e JOIN dim_static d ON e.id = d.id"
        )
        assert sql_stream.isStreaming is True
        q_sql = sql_stream.writeStream.format("memory").queryName("sql_mem").trigger(availableNow=True).start()
        q_sql.awaitTermination()
        assert [(r.id, r.tripled, r.tier) for r in spark.table("sql_mem").orderBy("id").collect()] == [
            (1, 30, "gold"),
            (2, 60, "silver"),
        ]

        # Eager SQL DML referencing a streaming temp view fails closed.
        with pytest.raises(AnalysisException, match="writeStream"):
            spark.sql("INSERT INTO ice.app.out_tbl SELECT id, 'x' AS tier FROM stream_events")


def test_foreach_batch_and_failure_replay(tmp_path: Path) -> None:
    src = tmp_path / "src_fb"
    ckpt = tmp_path / "ckpt_fb"
    src.mkdir()
    _write_parquet(src / "b0.parquet", {"id": [1, 2]})
    _write_parquet(src / "b1.parquet", {"id": [3, 4]})

    seen: list[tuple[int, list[int]]] = []
    fail_once = {"armed": True}

    def handler(batch_df: object, batch_id: int) -> None:
        from repark_dotnet.spark.sql import DataFrame as SparkDF

        assert isinstance(batch_df, SparkDF)
        assert batch_df.isStreaming is False
        if batch_id == 1 and fail_once["armed"]:
            fail_once["armed"] = False
            raise RuntimeError("transient sink failure")
        seen.append((batch_id, [r.id for r in batch_df.orderBy("id").collect()]))

    with SparkSession.builder.appName("foreach-batch").getOrCreate() as spark:
        with pytest.raises(RuntimeError, match="transient sink failure"):
            (
                spark.readStream.format("parquet")
                .option("maxFilesPerTrigger", 1)
                .load(src)
                .writeStream.option("checkpointLocation", str(ckpt))
                .foreachBatch(handler)
                .trigger(availableNow=True)
                .start()
            )
        assert seen == [(0, [1, 2])]

        # Restarting replays uncommitted batch 1 without replaying batch 0.
        q2 = (
            spark.readStream.format("parquet")
            .option("maxFilesPerTrigger", 1)
            .load(src)
            .writeStream.option("checkpointLocation", str(ckpt))
            .foreachBatch(handler)
            .trigger(availableNow=True)
            .start()
        )
        q2.awaitTermination()
        assert seen == [(0, [1, 2]), (1, [3, 4])]


def test_rate_source_continuous_trigger_query_manager_and_session_close() -> None:
    spark = SparkSession.builder.appName("rate-continuous").getOrCreate()
    try:
        q = (
            spark.readStream.format("rate")
            .option("rowsPerBatch", 3)
            .load()
            .writeStream.format("memory")
            .outputMode("append")
            .queryName("rate_view")
            .trigger(processingTime="40 milliseconds")
            .start()
        )
        assert q.isActive is True
        assert spark.streams.get(q.id) is q
        assert q in spark.streams.active
        assert q.awaitTermination(timeout=0.02) is False

        q.processAllAvailable()
        deadline = time.monotonic() + 5.0
        while not q.recentProgress and time.monotonic() < deadline:
            time.sleep(0.02)
        assert q.lastProgress is not None
        assert q.lastProgress["numOutputRows"] == 3
        rows = spark.table("rate_view").orderBy("value").collect()
        assert len(rows) >= 3
        assert [r.value for r in rows[:3]] == [0, 1, 2]

        q.stop()
        assert q.awaitTermination(timeout=5.0) is True
        assert q.isActive is False
        assert q.exception() is None
        assert spark.streams.get(q.id) is None
        assert spark.streams.active == []
        assert spark.streams.awaitAnyTermination(timeout=1.0) is True
        spark.streams.resetTerminated()
        assert spark.streams.awaitAnyTermination(timeout=0.02) is False

        # Start another active background query and verify spark.stop() cleans it up without deadlock.
        q_bg = (
            spark.readStream.format("rate")
            .option("rowsPerBatch", 1)
            .load()
            .writeStream.format("memory")
            .queryName("rate_bg")
            .trigger(processingTime="50 milliseconds")
            .start()
        )
        assert q_bg.isActive is True
    finally:
        spark.stop()
    assert q_bg.isActive is False


def test_streaming_batch_action_guards_repr_and_native_session_api(tmp_path: Path) -> None:
    src = tmp_path / "native_src"
    dst = tmp_path / "native_dst"
    ckpt = tmp_path / "native_ckpt"
    src.mkdir()
    _write_parquet(src / "p0.parquet", {"k": [1, 2, 3], "v": [10, 20, 30]})

    with SparkSession.builder.appName("stream-guards").getOrCreate() as spark:
        sdf = spark.readStream.parquet(src).filter(F.col("v") >= 20)
        assert sdf.isStreaming is True
        assert sdf.columns == ["k", "v"]
        assert "k: bigint" in repr(sdf)
        html = sdf._repr_html_()
        assert html is not None and "StreamingDataFrame" in html

        for action in (
            lambda: sdf.collect(),
            lambda: sdf.toArrow(),
            lambda: sdf.count(),
            lambda: sdf.isEmpty(),
            lambda: sdf.show(),
            lambda: sdf.profile(),
            lambda: sdf.write,
            lambda: sdf.writeTo("t"),
            lambda: sdf.mergeInto("t", "t.k = s.k"),
        ):
            with pytest.raises(AnalysisException, match="writeStream"):
                action()

        batch_df = spark.createDataFrame([(1,)], ["a"])
        assert batch_df.isStreaming is False
        with pytest.raises(AnalysisException, match="only on streaming"):
            _ = batch_df.writeStream

    # Native Session.read_stream / DataFrame.write_stream API works without Spark facade.
    with rp.Session() as session:
        nsdf = session.read_stream.parquet(src).filter(rp.col("k") > 1)
        assert nsdf.is_streaming is True
        with pytest.raises(ValueError, match="write_stream"):
            nsdf.collect()
        nq = (
            nsdf.write_stream.format("parquet")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .start(dst)
        )
        nq.awaitTermination()
        assert session.read.parquet(dst).orderBy("k").collect() == [{"k": 2, "v": 20}, {"k": 3, "v": 30}]


def test_iceberg_timeout_fence_attempt_rotation_recovery(tmp_path: Path) -> None:
    from hashlib import sha256
    from uuid import UUID, uuid4, uuid5

    from repark_dotnet import _transport
    from repark_dotnet._job_checkpoint import encoded
    from repark_dotnet.iceberg._types import CommitUnknown

    root = tmp_path / "warehouse_fence"
    ckpt = tmp_path / "ckpt_fence"

    with _catalog_spark(root) as spark:
        cat = spark._session._catalogs["ice"]
        spark.createDataFrame([(1, 10), (2, 20)], ["id", "v"]).writeTo("ice.app.src").create()
        q0 = (
            spark.readStream.table("ice.app.src")
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.dst")
        )
        q0.awaitTermination()

        prev_src_snap = cat.inspect(("app", "src"))["snapshot_id"]
        spark.createDataFrame([(3, 30)], ["id", "v"]).writeTo("ice.app.src").append()
        src_head = cat.inspect(("app", "src"))
        dst_head = cat.inspect(("app", "dst"))
        meta = json.loads((ckpt / "metadata.json").read_bytes())["payload"]
        commit1_id = uuid5(UUID(meta["id"]), "batch-1")
        offset1_payload = {
            "batchId": 1,
            "attempt": 0,
            "commitId": str(commit1_id),
            "sourceOffset": {
                "kind": "iceberg",
                "tableUuid": src_head["uuid"],
                "ref": "main",
                "startSnapshotId": prev_src_snap,
                "endSnapshotId": src_head["snapshot_id"],
            },
            "target": {
                "format": "iceberg",
                "target": "ice.app.dst",
                "mode": "append",
                "branch": None,
                "tableUuid": dst_head["uuid"],
                "expectedSnapshotId": dst_head["snapshot_id"],
            },
        }
        (ckpt / "offsets" / f"{1:020d}.json").write_bytes(
            encoded({"payload": offset1_payload, "sha256": sha256(encoded(offset1_payload)).hexdigest()})
        )
        # Simulate transport timeout fencing commit1_id in repark_iceberg_uncertain.
        _transport.text_result(
            {
                "version": 3,
                "action": "icebergFence",
                "queryId": str(uuid4()),
                "options": {},
                "identifier": ["app", "dst"],
                "operationId": str(commit1_id),
                **cat._write_settings("app"),
            }
        )
        # Verify commit1_id itself is permanently fenced in the local catalog.
        with pytest.raises(CommitUnknown):
            cat._write(
                spark.createDataFrame([(3, 30)], ["id", "v"])._frame,
                ("app", "dst"),
                mode="append",
                commit_id=commit1_id,
            )

    with _catalog_spark(root) as spark2:
        q_rec = (
            spark2.readStream.table("ice.app.src")
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.dst")
        )
        q_rec.awaitTermination()
        recovered_offset = json.loads((ckpt / "offsets" / f"{1:020d}.json").read_bytes())["payload"]
        assert recovered_offset["attempt"] == 1
        assert recovered_offset["commitId"] == str(uuid5(UUID(meta["id"]), "batch-1-attempt-1"))
        assert [(r.id, r.v) for r in spark2.table("ice.app.dst").orderBy("id").collect()] == [
            (1, 10),
            (2, 20),
            (3, 30),
        ]


def test_iceberg_empty_table_source_and_branch_sink(tmp_path: Path) -> None:
    root = tmp_path / "warehouse_empty_branch"
    ckpt = tmp_path / "ckpt_branch"

    with _catalog_spark(root) as spark:
        cat = spark._session._catalogs["ice"]
        spark.sql("CREATE TABLE ice.app.empty_src (id BIGINT, tag STRING)")
        spark.createDataFrame([(0, "base")], ["id", "tag"]).writeTo("ice.app.branch_dst").create()
        base_snap = cat.inspect(("app", "branch_dst"))["snapshot_id"]
        assert base_snap is not None
        cat.create_branch(("app", "branch_dst"), "staging", base_snap)

        # Empty source table must not crash on readStream.table + availableNow.
        q0 = (
            spark.readStream.table("ice.app.empty_src")
            .writeStream.outputMode("append")
            .option("branch", "staging")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.branch_dst")
        )
        q0.awaitTermination()
        assert q0.recentProgress == []
        meta = json.loads((ckpt / "metadata.json").read_bytes())["payload"]
        assert meta["sink"]["branch"] == "staging"

        # Append batch 1 and batch 2 into empty_src -> written exclusively to staging branch.
        spark.createDataFrame([(1, "a"), (2, "b")], ["id", "tag"]).writeTo("ice.app.empty_src").append()
        q1 = (
            spark.readStream.table("ice.app.empty_src")
            .writeStream.outputMode("append")
            .option("branch", "staging")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.branch_dst")
        )
        q1.awaitTermination()
        assert len(q1.recentProgress) == 1

        spark.createDataFrame([(3, "c")], ["id", "tag"]).writeTo("ice.app.empty_src").append()
        q2 = (
            spark.readStream.table("ice.app.empty_src")
            .writeStream.outputMode("append")
            .option("branch", "staging")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.branch_dst")
        )
        q2.awaitTermination()
        assert cat.inspect(("app", "branch_dst"))["snapshot_id"] == base_snap
        staging_rows = spark.read.option("branch", "staging").table("ice.app.branch_dst").orderBy("id").collect()
        assert [(r.id, r.tag) for r in staging_rows] == [(0, "base"), (1, "a"), (2, "b"), (3, "c")]

        # Restarting same checkpoint with a different branch fails closed.
        with pytest.raises(ValueError, match="metadata mismatch"):
            (
                spark.readStream.table("ice.app.empty_src")
                .writeStream.outputMode("append")
                .option("branch", "other")
                .option("checkpointLocation", str(ckpt))
                .trigger(availableNow=True)
                .toTable("ice.app.branch_dst")
            )


def test_streaming_sql_plan_validation_and_shadowed_catalog_dml(tmp_path: Path) -> None:
    root = tmp_path / "warehouse_sql_val"
    src = tmp_path / "src_val"
    src.mkdir()
    _write_parquet(src / "a.parquet", {"id": [1, 2], "amt": [10, 20]})

    with _catalog_spark(root) as spark:
        spark.sql("USE ice.app")
        spark.createDataFrame([(99, 999)], ["id", "amt"]).writeTo("ice.app.shadowed").create()
        spark.createDataFrame([(0, 0)], ["id", "amt"]).writeTo("ice.app.dst_dml").create()
        dim = spark.createDataFrame([(1, "gold")], ["id", "tier"])
        dim.createOrReplaceTempView("dim_static")

        sdf = spark.readStream.parquet(src)
        sdf.createOrReplaceTempView("shadowed")
        sdf.createOrReplaceTempView("s")

        # SQL self-join on a single streaming view must be rejected.
        with pytest.raises(NotImplementedError, match="Stream-stream joins"):
            (
                spark.sql("SELECT a.id FROM shadowed a JOIN shadowed b ON a.id = b.id")
                .writeStream.format("memory")
                .queryName("bad_self_join")
                .trigger(availableNow=True)
                .start()
            )

        # Static-preserving outer/anti joins and stream-static unions must be rejected.
        for bad_df in (
            dim.join(sdf, on="id", how="left"),
            sdf.join(dim, on="id", how="right"),
            sdf.join(dim, on="id", how="full"),
            dim.join(sdf, on="id", how="left_anti"),
            sdf.select("id").union(dim.select("id")),
            sdf.select("id").union(sdf.select("id")),
            sdf.select("id").intersect(dim.select("id")),
            spark.sql("SELECT * FROM dim_static d WHERE EXISTS (SELECT 1 FROM shadowed e WHERE e.id = d.id)"),
        ):
            with pytest.raises(NotImplementedError):
                bad_df.writeStream.format("memory").queryName("bad_plan").trigger(availableNow=True).start()

        # Shadowed catalog table DML must fail closed instead of silently reading ice.app.shadowed!
        with pytest.raises(AnalysisException, match="writeStream"):
            spark.sql("INSERT INTO ice.app.dst_dml SELECT id, amt FROM shadowed")
        assert [(r.id, r.amt) for r in spark.table("ice.app.dst_dml").collect()] == [(0, 0)]

        # Short streaming view name "s" must NOT hijack unrelated batch SQL errors containing 's'.
        with pytest.raises(AnalysisException) as exc_info:
            spark.sql("SELECT missing_column_xyz FROM dim_static").collect()
        assert "writeStream" not in str(exc_info.value)

        # SHOW TABLES and DROP VIEW still work cleanly on streaming temp views.
        names = {r.tableName for r in spark.sql("SHOW TABLES").collect()}
        assert "shadowed" in names
        spark.sql("DROP VIEW shadowed")
        # After dropping streaming view, catalog table ice.app.shadowed is readable again.
        assert [(r.id, r.amt) for r in spark.sql("SELECT id, amt FROM shadowed").collect()] == [(99, 999)]


def test_complete_mode_rolling_state_compaction(tmp_path: Path) -> None:
    root = tmp_path / "warehouse_compact"
    src = tmp_path / "src_compact"
    ckpt = tmp_path / "ckpt_compact"
    src.mkdir()

    # 20 single-file micro-batches exceed _STATE_COMPACT_THRESHOLD (16) and trigger rolling compaction.
    for i in range(20):
        _write_parquet(src / f"part_{i:03d}.parquet", {"k": ["a" if i % 2 == 0 else "b"], "v": [i + 1]})

    with _catalog_spark(root) as spark:
        q = (
            spark.readStream.format("parquet")
            .option("maxFilesPerTrigger", 1)
            .load(src)
            .groupBy("k")
            .agg(F.sum("v").alias("total"), F.count("*").alias("cnt"))
            .writeStream.outputMode("complete")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.compact_totals")
        )
        q.awaitTermination()
        assert len(q.recentProgress) == 20
        compact_files = list((ckpt / "state").glob("compact_*.arrows"))
        assert len(compact_files) >= 1
        assert len(list((ckpt / "state").glob("batch_*.arrows"))) < 16

    # Add 2 more files and verify restart reads the compacted snapshot + new batches accurately.
    _write_parquet(src / "part_020.parquet", {"k": ["a"], "v": [100]})
    _write_parquet(src / "part_021.parquet", {"k": ["b"], "v": [200]})
    with _catalog_spark(root) as spark2:
        q2 = (
            spark2.readStream.format("parquet")
            .option("maxFilesPerTrigger", 1)
            .load(src)
            .groupBy("k")
            .agg(F.sum("v").alias("total"), F.count("*").alias("cnt"))
            .writeStream.outputMode("complete")
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .toTable("ice.app.compact_totals")
        )
        q2.awaitTermination()
        rows = [(r.k, r.total, r.cnt) for r in spark2.table("ice.app.compact_totals").orderBy("k").collect()]
        expected_a = sum(i + 1 for i in range(20) if i % 2 == 0) + 100
        expected_b = sum(i + 1 for i in range(20) if i % 2 == 1) + 200
        assert rows == [("a", expected_a, 11), ("b", expected_b, 11)]


def test_streaming_lifecycle_options_file_edges_and_guards(tmp_path: Path) -> None:
    src = tmp_path / "src_life"
    dst = tmp_path / "dst_life"
    ckpt = tmp_path / "ckpt_life"
    src.mkdir()
    _write_parquet(src / "p0.parquet", {"id": [1], "extra": [99], "tag": ["a"]})
    _write_parquet(src / "p1.parquet", {"id": [2], "extra": [88], "tag": ["b"]})

    with SparkSession.builder.appName("stream-life").getOrCreate() as spark:
        # 1. Parquet schema alignment (explicit subset/reordered columns).
        aligned_schema = StructType([StructField("tag", StringType()), StructField("id", IntegerType())])
        q_align = (
            spark.readStream.format("parquet")
            .schema(aligned_schema)
            .option("maxFilesPerTrigger", 1)
            .load(src)
            .writeStream.format("parquet")
            .option("checkpointLocation", str(ckpt))
            .trigger(once=True)
            .start(dst)
        )
        q_align.awaitTermination()
        assert [(r.tag, r.id) for r in spark.read.parquet(dst).collect()] == [("a", 1)]

        # 2. trigger(once=True) recovery after lost commit ack executes ONLY recovery (no 2nd batch).
        (ckpt / "commits" / f"{0:020d}.json").unlink()
        q_once_rec = (
            spark.readStream.format("parquet")
            .schema(aligned_schema)
            .option("maxFilesPerTrigger", 1)
            .load(src)
            .writeStream.format("parquet")
            .option("checkpointLocation", str(ckpt))
            .trigger(once=True)
            .start(dst)
        )
        q_once_rec.awaitTermination()
        assert [(r.tag, r.id) for r in spark.read.parquet(dst).collect()] == [("a", 1)]

        # 3. Header-only CSV and 0-byte NDJSON files do not crash streaming file sources.
        csv_dir = tmp_path / "hdr_csv"
        csv_dir.mkdir()
        (csv_dir / "empty.csv").write_text("id,name\n", encoding="utf-8")
        q_csv = (
            spark.readStream.format("csv")
            .option("header", "true")
            .schema(StructType([StructField("id", IntegerType()), StructField("name", StringType())]))
            .load(csv_dir)
            .writeStream.format("memory")
            .queryName("hdr_csv_mem")
            .trigger(availableNow=True)
            .start()
        )
        q_csv.awaitTermination()
        assert spark.table("hdr_csv_mem").collect() == []

        json_dir = tmp_path / "zero_json"
        json_dir.mkdir()
        (json_dir / "empty.ndjson").write_text("", encoding="utf-8")
        q_json = (
            spark.readStream.format("json")
            .schema(StructType([StructField("id", IntegerType())]))
            .load(json_dir)
            .writeStream.format("memory")
            .queryName("zero_json_mem")
            .trigger(availableNow=True)
            .start()
        )
        q_json.awaitTermination()
        assert spark.table("zero_json_mem").collect() == []

        # 4. Memory sink registers empty temp view even when 0 batches arrive.
        empty_src = tmp_path / "empty_parquet"
        empty_src.mkdir()
        q_empty_mem = (
            spark.readStream.format("parquet")
            .schema(StructType([StructField("id", IntegerType())]))
            .load(empty_src)
            .writeStream.format("memory")
            .queryName("zero_batch_view")
            .trigger(availableNow=True)
            .start()
        )
        q_empty_mem.awaitTermination()
        assert spark.table("zero_batch_view").columns == ["id"]
        assert spark.table("zero_batch_view").collect() == []

        # 5. foreachBatch calling q.stop() terminates promptly without deadlock.
        holder: dict[str, object] = {}

        def self_stop(_df: object, _bid: int) -> None:
            q_ref = holder.get("q")
            if q_ref is not None:
                q_ref.stop()  # type: ignore[attr-defined]

        t0 = time.monotonic()
        q_self = (
            spark.readStream.format("rate")
            .option("rowsPerBatch", 1)
            .load()
            .writeStream.foreachBatch(self_stop)
            .trigger(processingTime="20 milliseconds")
            .start()
        )
        holder["q"] = q_self
        assert q_self.awaitTermination(timeout=3.0) is True
        assert time.monotonic() - t0 < 2.5
        assert q_self.isActive is False
        assert q_self.exception() is None

        # 6. processAllAvailable() failure terminates query cleanly and records exception.
        def boom(_df: object, _bid: int) -> None:
            raise RuntimeError("boom in processAllAvailable")

        q_err = (
            spark.readStream.format("rate")
            .option("rowsPerBatch", 1)
            .load()
            .writeStream.foreachBatch(boom)
            .trigger(processingTime="5 seconds")
            .start()
        )
        with pytest.raises(RuntimeError, match="boom in processAllAvailable"):
            q_err.processAllAvailable()
        assert q_err.isActive is False
        assert isinstance(q_err.exception(), RuntimeError)

        # 7. Option, mode, format, and batch-only Spark DataFrame guards.
        sdf = spark.readStream.parquet(src)
        with pytest.raises(NotImplementedError, match="Unsupported streaming source option"):
            spark.readStream.format("parquet").option("bogusOpt", "1").load(src)
        with pytest.raises(NotImplementedError, match="Unsupported streaming sink option"):
            sdf.writeStream.format("parquet").option("bogusSink", "1").option(
                "checkpointLocation", str(tmp_path / "c1")
            ).trigger(availableNow=True).start(tmp_path / "d1")
        with pytest.raises(ValueError, match="Unsupported outputMode"):
            sdf.writeStream.outputMode("bogus")
        with pytest.raises(NotImplementedError, match="partitionBy"):
            sdf.writeStream.format("parquet").partitionBy("id").option(
                "checkpointLocation", str(tmp_path / "c2")
            ).trigger(availableNow=True).start(tmp_path / "d2")
        with pytest.raises(NotImplementedError, match="toTable"):
            sdf.writeStream.format("parquet").option("checkpointLocation", str(tmp_path / "c3")).toTable("t")
        with pytest.raises(TypeError, match="once"):
            sdf.writeStream.trigger(once="false")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="finite"):
            q_empty_mem.awaitTermination(timeout=float("nan"))

        for guard_fn in (
            lambda: sdf.offset(1),
            lambda: sdf.describe(),
            lambda: sdf.summary(),
            lambda: sdf.sample(0.5),
            lambda: sdf.randomSplit([0.5, 0.5]),
            lambda: sdf.groupBy("id").pivot("tag"),
        ):
            with pytest.raises(AnalysisException, match="writeStream"):
                guard_fn()

        stream_after_stop = sdf
    # 8. isStreaming stays True even after spark.stop().
    assert stream_after_stop.isStreaming is True
