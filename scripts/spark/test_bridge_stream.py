from __future__ import annotations

import json
from pathlib import Path

import pytest
from classic import classic
from pyspark.sql import functions as F
from test_bridge import no_driver_collection, read_result


def test_bridge_stream_prunes_input_and_keeps_filter_columns(evidence: Path, pytestconfig: pytest.Config) -> None:
    from repark_dotnet.spark.bridge import map_sql

    with classic(evidence, "bridge-stream", pytestconfig.getoption("--spark-master")) as (spark, directory, _):
        spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "3")
        frame = spark.range(40, numPartitions=4).select(
            F.col("id").alias("odd.`id"),
            (F.col("id") % 2 == 0).alias("forward"),
            F.repeat(F.lit("x"), 8192).alias("unused"),
        )
        attempts = directory / "attempts"
        with no_driver_collection(frame):
            mapped = map_sql(
                frame,
                "SELECT `odd.``id` AS kept FROM input WHERE forward",
                output_schema="kept BIGINT",
                transport="stream",
                max_batch_bytes=1024,
                max_stage_bytes=1,
                evidence_dir=attempts,
            )
            mapped.groupBy().sum("kept").write.parquet(str(directory / "result"))
            constant = map_sql(
                frame,
                "SELECT 1 AS marker FROM input",
                output_schema="marker INT",
                transport="stream",
                max_batch_bytes=1024,
            )
            constant.groupBy().sum("marker").write.parquet(str(directory / "constant"))
        assert read_result(directory / "result", ["sum(kept)"]) == [(380,)]
        assert read_result(directory / "constant", ["sum(marker)"]) == [(40,)]
        receipts = [json.loads(path.read_text()) for path in attempts.glob("*.json")]
        assert len(receipts) == 4
        assert all(item["transport"] == "stream" and item["staged_bytes"] == 0 for item in receipts)
        assert all(item["input_columns"] == ["odd.`id", "forward"] for item in receipts)
        assert all(item["input_batches"] == 4 for item in receipts)
        assert sum(item["input_rows"] for item in receipts) == 40
        assert sum(item["output_rows"] for item in receipts) == 20
