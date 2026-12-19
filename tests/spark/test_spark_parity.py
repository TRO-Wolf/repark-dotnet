"""Optional oracle suite, run against Classic PySpark (3.5 and 4.3) on a local JVM."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest

pyspark = pytest.importorskip("pyspark", reason="Install pyspark to run the differential suite")
from pyspark.sql import SparkSession
from pyspark.sql import types as spark_types
from qengine import Session

if TYPE_CHECKING:
    from pyspark.sql import DataFrame as SparkDataFrame
    from pyspark.sql import SparkSession as NativeSparkSession


def _spark_field_to_arrow(data_type: object, tz: str) -> pa.DataType:
    if isinstance(data_type, spark_types.NullType):
        return pa.null()
    if isinstance(data_type, spark_types.BooleanType):
        return pa.bool_()
    if isinstance(data_type, spark_types.ByteType):
        return pa.int8()
    if isinstance(data_type, spark_types.ShortType):
        return pa.int16()
    if isinstance(data_type, spark_types.IntegerType):
        return pa.int32()
    if isinstance(data_type, spark_types.LongType):
        return pa.int64()
    if isinstance(data_type, spark_types.FloatType):
        return pa.float32()
    if isinstance(data_type, spark_types.DoubleType):
        return pa.float64()
    if isinstance(data_type, spark_types.StringType):
        return pa.string()
    if isinstance(data_type, spark_types.BinaryType):
        return pa.binary()
    if isinstance(data_type, spark_types.DateType):
        return pa.date32()
    if isinstance(data_type, spark_types.TimestampType):
        return pa.timestamp("us", tz)
    if isinstance(data_type, spark_types.DecimalType):
        return pa.decimal128(data_type.precision, data_type.scale)
    raise TypeError(f"Unsupported Spark type in parity oracle: {data_type!r}")


def _spark_to_arrow(df: SparkDataFrame) -> pa.Table:
    to_arrow = getattr(df, "toArrow", None)
    if callable(to_arrow):
        table: pa.Table = to_arrow()
        return table
    tz = str(df.sparkSession.conf.get("spark.sql.session.timeZone") or "UTC")
    schema = pa.schema(
        [pa.field(f.name, _spark_field_to_arrow(f.dataType, tz), nullable=f.nullable) for f in df.schema.fields]
    )
    batches: list[pa.RecordBatch] = df._collect_as_arrow()
    if not batches:
        return pa.Table.from_batches([], schema=schema)
    table = pa.Table.from_batches(batches)
    # PySpark 3.5 _collect_as_arrow emits naive timestamps in session timezone;
    # re-attach the Spark schema timezone when Spark reports TimestampType (LTZ).
    columns = []
    for i, field in enumerate(schema):
        col = table.column(i)
        if pa.types.is_timestamp(field.type) and col.type != field.type:
            col = pa.chunked_array([pa.array(chunk.to_pylist(), type=field.type) for chunk in col.chunks], field.type)
        columns.append(col)
    return pa.Table.from_arrays(columns, schema=schema)


@pytest.fixture(scope="module")
def engines() -> Iterator[tuple[NativeSparkSession, Session]]:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("qengine-parity")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        with Session(batch_size=2) as local:
            data = [(1, "a", 3), (1, "a", None), (2, "b", 5), (None, None, 7), (3, "a", -2), (1, "c", 0)]
            right = [(1, "name"), (1, "repeat"), (None, "null"), (3, None)]
            fixtures: list[tuple[str, list, str, pa.Schema]] = [
                (
                    "items",
                    data,
                    "id long, grp string, amount long",
                    pa.schema([("id", pa.int64()), ("grp", pa.string()), ("amount", pa.int64())]),
                ),
                ("labels", right, "id long, label string", pa.schema([("id", pa.int64()), ("label", pa.string())])),
            ]
            for name, rows, schema, arrow_schema in fixtures:
                spark.createDataFrame(rows, schema).createOrReplaceTempView(name)
                local.createDataFrame(
                    pa.Table.from_pylist([dict(zip(arrow_schema.names, r)) for r in rows], schema=arrow_schema)
                ).createOrReplaceTempView(name)
            yield spark, local
    finally:
        spark.stop()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id, amount * 2 + 1 AS total FROM items WHERE amount >= 0 ORDER BY total",
        "SELECT grp, COUNT(*) AS n, COUNT(amount) AS valid, SUM(amount) AS total, AVG(amount) AS mean FROM items GROUP BY grp ORDER BY grp",
        "SELECT grp, MIN(amount) AS lo, MAX(amount) AS hi FROM items GROUP BY grp ORDER BY grp DESC",
        "SELECT id, grp, label FROM items LEFT JOIN labels USING (id) ORDER BY id, grp, label",
        "SELECT id, grp, label FROM items INNER JOIN labels USING (id) ORDER BY id, grp, label",
        "SELECT COUNT(*) AS n, SUM(amount) AS total FROM items WHERE amount > 1000",
        "SELECT grp FROM items GROUP BY grp ORDER BY grp LIMIT 2",
        "SELECT id, amount FROM items WHERE NOT (id IS NULL OR amount < 0) ORDER BY amount",
        "SELECT id FROM items WHERE (amount IS NULL OR amount > 3) AND id IS NOT NULL ORDER BY id",
        "SELECT DISTINCT grp FROM items ORDER BY grp",
        "SELECT id FROM items UNION ALL SELECT id FROM labels ORDER BY id DESC LIMIT 5",
        "SELECT id FROM items UNION SELECT id FROM labels ORDER BY id",
    ],
)
def test_spark_agrees_on_values_order_and_types(engines: tuple[NativeSparkSession, Session], sql: str) -> None:
    spark, local = engines
    oracle = spark.sql(sql)
    result = local.sql(sql).toArrow()
    assert result.to_pylist() == [r.asDict() for r in oracle.collect()]
    types = {"bigint": pa.int64(), "double": pa.float64(), "string": pa.string()}
    assert [(f.name, f.type) for f in result.schema] == [
        (f.name, types[f.dataType.simpleString()]) for f in oracle.schema
    ]


def test_filtered_integer_groups_match_spark_sql_and_dataframe(
    engines: tuple[NativeSparkSession, Session], tmp_path: Path
) -> None:
    import pyarrow.parquet as pq
    from qengine import functions as F

    spark, _ = engines
    path = tmp_path / "integer-groups.parquet"
    keys = [None, -(2**63), 5, 5, 2**63 - 1, 5, None, 0, -2, -2] * 31
    values = [3, -4, None, 7, 0, -6, 9, None, 2, 1] * 31
    limits = [3, -5, 2, 6, 0, -6, 10, 0, 1, None] * 31
    pq.write_table(pa.table({"k": keys, "v": values, "threshold": limits}), path, row_group_size=73)
    spark.read.parquet(str(path)).createOrReplaceTempView("integer_groups")
    sql = """SELECT k, COUNT(*) AS n, SUM(v) AS total FROM integer_groups
        WHERE v >= threshold GROUP BY k ORDER BY k"""
    expected = [r.asDict() for r in spark.sql(sql).collect()]
    with Session(batch_size=65, parquet_parallelism=2) as session:
        source = session.read.parquet(path)
        source.createOrReplaceTempView("integer_groups")
        direct = (
            source.filter(F.col("v") >= F.col("threshold"))
            .groupBy("k")
            .agg(F.count("*").alias("n"), F.sum("v").alias("total"))
            .orderBy("k")
        )
        for query in (session.sql(sql), direct):
            result = query.toArrow()
            assert result.to_pylist() == expected
            assert result.schema.types == [pa.int64()] * 3


def test_native_parquet_external_sort_matches_spark(
    engines: tuple[NativeSparkSession, Session], tmp_path: Path
) -> None:
    import pyarrow.parquet as pq

    spark, _ = engines
    path = tmp_path / "events.parquet"
    values = pa.table(
        {
            "id": range(512),
            "part": [i // 32 for i in range(512)],
            "key": [None if i % 7 == 0 else ["β", "a", "红"][i % 3] for i in range(512)],
        }
    )
    pq.write_table(values, path, row_group_size=32)
    sql = "SELECT id, key FROM disk_events WHERE part >= 8 ORDER BY key DESC, id"
    spark.read.parquet(str(path)).createOrReplaceTempView("disk_events")
    reference = [r.asDict() for r in spark.sql(sql).collect()]
    with Session(batch_size=8, max_state_rows=16, spill_directory=tmp_path) as local:
        local.read.parquet(path).createOrReplaceTempView("disk_events")
        assert local.sql(sql).collect() == reference
        stats = local.sql(sql).profile()
        assert stats["spillRuns"] > 1 and stats["parquetRowGroupsSkipped"] == 8


def test_spilled_skewed_left_join_and_grouped_aggregate_match_spark(
    engines: tuple[NativeSparkSession, Session], tmp_path: Path
) -> None:
    import pyarrow.parquet as pq

    spark, _ = engines
    left = pa.table(
        {
            "k": [None if i % 11 == 0 else 0 if i % 3 else i % 31 for i in range(177)],
            "amount": [None if i % 7 == 0 else i - 88 for i in range(177)],
        }
    )
    right = pa.table({"k": [None if i % 7 == 0 else i % 9 for i in range(53)], "bucket": [i % 19 for i in range(53)]})
    query = (
        "SELECT k, bucket, SUM(amount) AS total, COUNT(*) AS n "
        "FROM events LEFT JOIN dims USING (k) GROUP BY k, bucket ORDER BY k, bucket"
    )
    with Session(max_state_rows=9, batch_size=5, max_memory_bytes=512 << 10, spill_directory=tmp_path) as session:
        for name, table in [("events", left), ("dims", right)]:
            path = tmp_path / f"{name}.parquet"
            pq.write_table(table, path, row_group_size=19)
            session.read.parquet(path).createOrReplaceTempView(name)
            spark.read.parquet(str(path)).createOrReplaceTempView(name)
        expected = spark.sql(query)
        actual = session.sql(query).toArrow()
        assert actual.to_pylist() == [r.asDict() for r in expected.collect()]
        assert actual.schema.names == expected.columns
        assert all(t == pa.int64() for t in actual.schema.types)
        stats = session.sql(query).profile()
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        assert stats["spillRuns"] > 8
    assert {p.suffix for p in tmp_path.iterdir()} == {".parquet"}


def test_ordered_aggregates_match_spark_for_unique_nonnull_orders(
    engines: tuple[NativeSparkSession, Session], tmp_path: Path
) -> None:
    from decimal import Decimal

    import pyarrow.parquet as pq
    from qengine import functions as F
    from qengine.jobs import Partition
    from qengine.shuffle import run_grouped_aggregate

    spark, local = engines
    # The ordered aggregates deliberately differ on ties: QEngine preserves the
    # first row, while Spark can select any peer. Compare only unique non-null
    # order keys within each group, including null payloads and all-null orders.
    table = pa.table(
        {
            "k": ["a", "b", "a", None, "b", "a", "c", None, "c", "b"],
            "stamp": pa.array([5, 10, 3, 8, 12, None, None, 1, None, None], pa.timestamp("us", "UTC")),
            "v": [
                "a-late",
                "b-early",
                None,
                "null-late",
                "b-late",
                "ignored",
                "all-null",
                "null-early",
                "ignored",
                "ignored",
            ],
            "price": pa.array(
                [
                    None,
                    Decimal("2.00"),
                    Decimal("1.00"),
                    Decimal("8.00"),
                    Decimal("3.00"),
                    Decimal("0.00"),
                    Decimal("9.00"),
                    Decimal("1.00"),
                    None,
                    Decimal("9.00"),
                ],
                pa.decimal128(12, 2),
            ),
            "score": pa.array([5, 10, 3, 8, 12, None, None, 1, None, None], pa.int64()),
        }
    )
    path = tmp_path / "ordered.parquet"
    pq.write_table(table, path, row_group_size=2)
    spark.read.parquet(str(path)).createOrReplaceTempView("ordered_input")
    local.read.parquet(path).createOrReplaceTempView("ordered_input")
    named = (
        "SELECT k, MIN_BY(v, stamp) AS first, MAX_BY(v, stamp) AS last, "
        "MIN_BY(price, stamp) AS opening, MAX_BY(price, stamp) AS closing "
        "FROM ordered_input GROUP BY k ORDER BY k"
    )
    expressions = (
        "SELECT k, MIN_BY(score + 1, -score) AS shifted_max, "
        "MAX_BY(v, -score) AS earliest FROM ordered_input GROUP BY k ORDER BY k"
    )
    with Session(batch_size=2, max_state_rows=2, max_memory_bytes=128 << 10, spill_directory=tmp_path) as spilled:
        spilled.read.parquet(path).createOrReplaceTempView("ordered_input")
        for sql in (named, expressions):
            expected = _spark_to_arrow(spark.sql(sql))
            for session in (local, spilled):
                actual = session.sql(sql).toArrow()
                assert actual.schema.names == expected.schema.names
                assert actual.schema.types == expected.schema.types
                assert actual.to_pylist() == expected.to_pylist()
    metrics = [
        F.min_by("v", "stamp").alias("first"),
        F.max_by("v", "stamp").alias("last"),
        F.min_by("price", "stamp").alias("opening"),
        F.max_by("price", "stamp").alias("closing"),
    ]
    job = run_grouped_aggregate(
        [Partition("input", path, "parquet")],
        tmp_path / "shuffle",
        keys=["k"],
        metrics=metrics,
        batch_size=2,
        max_state_rows=2,
    )
    expected = _spark_to_arrow(spark.sql(named))
    output = pa.Table.from_batches(job.iter_batches())
    assert output.schema.names == expected.schema.names
    assert output.schema.types == expected.schema.types
    assert {row["k"]: row for row in output.to_pylist()} == {row["k"]: row for row in expected.to_pylist()}


def test_decimal_date_and_timestamp_values_and_arrow_types_match_spark(
    engines: tuple[NativeSparkSession, Session], tmp_path: Path
) -> None:
    from datetime import date
    from decimal import Decimal

    import pyarrow.parquet as pq

    spark, local = engines
    previous_zone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        path = tmp_path / "typed-trades.parquet"
        table = pa.table(
            {
                "id": [1, 2, 3, 4],
                "amount": pa.array(
                    [Decimal("10.010"), Decimal("-5.001"), None, Decimal("1.234")], pa.decimal128(12, 3)
                ),
                "day": pa.array([date(2026, 1, 1), date(2026, 1, 1), None, date(1969, 12, 31)]),
                "instant": pa.array([-1, 1, None, 123456789012345], pa.timestamp("us", "UTC")),
            }
        )
        pq.write_table(table, path, row_group_size=2)
        spark.read.parquet(str(path)).createOrReplaceTempView("typed_trades")
        local.read.parquet(path).createOrReplaceTempView("typed_trades")
        queries = [
            "SELECT -amount AS negated, -NULL AS missing FROM typed_trades ORDER BY negated",
            """SELECT day, SUM(amount) AS s, AVG(amount) AS a, MIN(instant) AS earliest
               FROM typed_trades GROUP BY day ORDER BY day""",
            """SELECT id, amount + 1 AS x, amount - 2.25BD AS y, amount * -2.010BD AS z,
               DATE '2000-02-29' AS leap, TIMESTAMP '1969-12-31T18:59:59.999999-05:00' AS epoch
               FROM typed_trades ORDER BY id""",
            """SELECT amount, day, instant FROM typed_trades
               WHERE instant < TIMESTAMP '1970-01-01 00:00:00' AND day >= DATE '1970-01-01'""",
            """SELECT SUM(amount) AS s, AVG(amount) AS a, MAX(day) AS d, MIN(instant) AS t
               FROM typed_trades WHERE id > 100""",
        ]
        for query in queries:
            expected = _spark_to_arrow(spark.sql(query))
            actual = local.sql(query).toArrow()
            assert actual.schema.names == expected.schema.names
            assert (
                actual.schema.types == expected.schema.types
            )  # Includes scale, precision, timestamp unit and timezone.
            assert actual.to_pylist() == expected.to_pylist()
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous_zone)


def test_decimal_overflow_agrees_with_spark_ansi_mode(
    engines: tuple[NativeSparkSession, Session], tmp_path: Path
) -> None:
    from decimal import Decimal

    import pyarrow.parquet as pq
    from py4j.protocol import Py4JJavaError
    from pyspark.errors import ArithmeticException as SparkArithmeticError
    from qengine import QueryError

    spark, local = engines
    path = tmp_path / "overflow.parquet"
    pq.write_table(
        pa.table(
            {
                "n": pa.array([Decimal("9" * 38)] * 2, pa.decimal128(38, 0)),
                "fraction": pa.array([Decimal("0." + "9" * 38)] * 2, pa.decimal128(38, 38)),
            }
        ),
        path,
    )
    spark.read.parquet(str(path)).createOrReplaceTempView("wide_decimals")
    local.read.parquet(path).createOrReplaceTempView("wide_decimals")
    previous_ansi = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        for query in (
            "SELECT n + 1BD AS v FROM wide_decimals",
            "SELECT SUM(n) AS v FROM wide_decimals",
            "SELECT AVG(fraction) AS v FROM wide_decimals",
        ):
            with pytest.raises(QueryError) as error:
                local.sql(query).collect()
            assert error.value.code == "numeric_overflow"
            # PySpark 4.3 unwraps task-level overflow as ArithmeticException;
            # PySpark 3.5 raises Py4JJavaError wrapping SparkArithmeticException.
            with pytest.raises((SparkArithmeticError, Py4JJavaError)) as spark_error:
                spark.sql(query).collect()
            if isinstance(spark_error.value, Py4JJavaError):
                message = str(spark_error.value)
                assert "SparkArithmeticException" in message
                assert "NUMERIC_VALUE_OUT_OF_RANGE" in message or "ARITHMETIC_OVERFLOW" in message
    finally:
        if previous_ansi is not None:
            spark.conf.set("spark.sql.ansi.enabled", previous_ansi)


def test_analytic_ranks_partitions_ties_frames_and_spill_match_spark(
    engines: tuple[NativeSparkSession, Session], tmp_path: Path
) -> None:
    spark, _ = engines
    import pyarrow.parquet as pq

    path = tmp_path / "rank-source.parquet"
    rows = 160
    pq.write_table(
        pa.table(
            {
                "id": range(rows),
                "part": [None if i % 13 == 0 else i % 3 for i in range(rows)],
                "key": [None if i % 11 == 0 else i % 8 for i in range(rows)],
            }
        ),
        path,
        row_group_size=8,
    )
    spark.read.parquet(str(path)).createOrReplaceTempView("ranking_input")
    sql = """SELECT *,
        ROW_NUMBER() OVER (PARTITION BY part ORDER BY key DESC, id) AS seq,
        DENSE_RANK() OVER (PARTITION BY part ORDER BY key DESC NULLS LAST) AS dense,
        RANK() OVER (PARTITION BY part ORDER BY key DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS r,
        RANK() OVER (ORDER BY key) AS global_rank
        FROM ranking_input ORDER BY id"""
    with Session(batch_size=5, max_state_rows=7, max_memory_bytes=1024 * 1024, spill_directory=tmp_path) as local:
        local.read.parquet(path).createOrReplaceTempView("ranking_input")
        query = local.sql(sql)
        actual, reference = query.toArrow(), _spark_to_arrow(spark.sql(sql))
        assert actual.schema.names == reference.schema.names
        assert actual.schema.types == reference.schema.types
        assert actual.to_pylist() == reference.to_pylist()
        metrics = query.profile()
        assert metrics["spillRuns"] > 2
        assert metrics["currentSpillBytes"] == metrics["currentMemoryBytes"] == 0
