from __future__ import annotations

import json
import platform
import resource
import sys
import time
from collections.abc import Iterable, Iterator
from datetime import date, datetime
from decimal import Decimal
from itertools import chain
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
from compare import assert_result
from fixtures import EXPECTED_ORDERS, ORDER_QUERY, ORDER_SCHEMA, fixture_digest, order_fixture
from pyspark import TaskContext
from pyspark.sql import functions as F

if TYPE_CHECKING:
    from classic import ClassicFixture


def test_defaults_and_explicit_settings(spark: ClassicFixture) -> None:
    session, _, settings = spark
    defaults = settings["defaults"]
    assert defaults["spark.sql.ansi.enabled"] == {"3.5.8": "false", "4.3.0": "true"}[session.version]
    assert defaults["spark.sql.caseSensitive"] == "false"
    assert defaults["spark.sql.session.timeZone"] == settings["jvm_default_zone"]
    assert defaults["spark.sql.timestampType"] == "TIMESTAMP_LTZ"
    assert defaults["spark.sql.decimalOperations.allowPrecisionLoss"] == "true"
    assert defaults["spark.sql.shuffle.partitions"] == "200"
    assert defaults["spark.sql.adaptive.enabled"] == "true"
    assert settings["explicit"]["spark.sql.session.timeZone"] == "UTC"


def test_order_baselines_and_arrow_round_trip(spark: ClassicFixture) -> None:
    from qengine import Session

    session, directory, _ = spark
    path = order_fixture(directory / "orders")
    started = time.monotonic()
    source = session.read.parquet(str(path)).repartition(4)
    reference = source.where(F.col("amount") > 0)
    spark_start = time.monotonic()
    spark_rows = [tuple(row) for row in reference.collect()]
    spark_elapsed = time.monotonic() - spark_start

    with Session(batch_size=2) as native:
        native.createDataFrame(pq.read_table(path)).createOrReplaceTempView("input")
        action = native.sql(ORDER_QUERY)
        native_start = time.monotonic()
        with action.iter_batches() as stream:
            first = next(stream)
            native_first_batch = time.monotonic() - native_start
            table = pa.Table.from_batches(chain((first,), stream), schema=stream.schema)
        native_elapsed = time.monotonic() - native_start
        native_plan = action.explain()
        assert_result(ORDER_SCHEMA, EXPECTED_ORDERS, table.schema, [tuple(row.values()) for row in table.to_pylist()])

    def identity(batches: Iterable[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        for batch in batches:
            yield batch

    arrow_start = time.monotonic()
    arrow_round_trip = source.mapInArrow(identity, source.schema).where(F.col("amount") > 0)
    arrow_rows = [tuple(row) for row in arrow_round_trip.collect()]
    arrow_elapsed = time.monotonic() - arrow_start
    assert_result(reference.schema, EXPECTED_ORDERS, arrow_round_trip.schema, arrow_rows)
    assert_result(reference.schema, spark_rows, arrow_round_trip.schema, arrow_rows)
    (directory / "orders.json").write_text(
        json.dumps(
            {
                "fixture_sha256": fixture_digest(path),
                "parquet_bytes": sum(file.stat().st_size for file in path.glob("*.parquet")),
                "source_partitions": source.rdd.getNumPartitions(),
                "spark_plan": reference._jdf.queryExecution().executedPlan().toString(),
                "native_plan": native_plan,
                "arrow_plan": arrow_round_trip._jdf.queryExecution().executedPlan().toString(),
                "schema": reference.schema.jsonValue(),
                "rows": [list(row) for row in EXPECTED_ORDERS],
                "elapsed_seconds": {
                    "spark": spark_elapsed,
                    "native": native_elapsed,
                    "arrow": arrow_elapsed,
                    "native_first_batch": native_first_batch,
                    "total_from_fixture": time.monotonic() - started,
                },
            },
            indent=2,
        )
        + "\n"
    )


def test_executor_environment(spark: ClassicFixture) -> None:
    session, directory, _ = spark

    def probe(batches: Iterable[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        import pyarrow as arrow

        rows = sum(batch.num_rows for batch in batches)
        task = TaskContext.get()
        assert task is not None, "mapInArrow requires a Spark task"
        yield arrow.RecordBatch.from_pylist(
            [
                {
                    "partition": task.partitionId(),
                    "minor": f"{sys.version_info.major}.{sys.version_info.minor}",
                    "architecture": platform.machine(),
                    "arrow": arrow.__version__,
                    "rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    "rows": rows,
                }
            ]
        )

    profiles = (
        session.range(16, numPartitions=4)
        .mapInArrow(
            probe,
            "partition BIGINT, minor STRING, architecture STRING, arrow STRING, rss_kib BIGINT, rows BIGINT",
        )
        .collect()
    )
    assert {p.partition for p in profiles} == set(range(4))
    assert all(p.minor == f"{sys.version_info.major}.{sys.version_info.minor}" for p in profiles)
    assert all(p.architecture == platform.machine() and p.arrow == pa.__version__ for p in profiles)
    assert sum(p.rows for p in profiles) == 16
    (directory / "executor-probe.json").write_text(json.dumps([p.asDict() for p in profiles], indent=2) + "\n")


def test_typed_spark_oracle(spark: ClassicFixture) -> None:
    session, directory, _ = spark
    frame = session.sql("""
        SELECT CAST(-32768 AS SMALLINT) AS width,
               CAST(999999.0123 AS DECIMAL(10, 4)) AS price,
               DATE '1969-12-31' AS day,
               TIMESTAMP_LTZ '1969-12-31T23:59:59.999999Z' AS instant,
               TIMESTAMP_NTZ '2000-02-29 07:08:09.000001' AS wall,
               CAST(NULL AS BOOLEAN) AS missing
    """)
    row = frame.collect()[0]
    assert tuple(row) == (
        -32768,
        Decimal("999999.0123"),
        date(1969, 12, 31),
        datetime(1969, 12, 31, 23, 59, 59, 999999),
        datetime(2000, 2, 29, 7, 8, 9, 1),
        None,
    )
    assert len(frame.schema.fields) == 6
    assert [field.nullable for field in frame.schema] == [False] * 5 + [True]
    (directory / "typed-oracle.json").write_text(
        json.dumps(
            {
                "schema": frame.schema.jsonValue(),
                "rows": [row.asDict()],
                "plan": frame._jdf.queryExecution().executedPlan().toString(),
            },
            default=str,
            indent=2,
        )
        + "\n"
    )
