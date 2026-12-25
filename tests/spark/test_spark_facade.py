from __future__ import annotations

import pickle
from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError
from repark_dotnet.spark.sql import Row, SparkSession, Window
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql import types as T


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    with SparkSession.builder.appName("test-façade").config("spark.sql.ansi.enabled", True).create() as session:
        yield session


def test_session_rows_schema_and_temp_views(spark: SparkSession) -> None:
    assert SparkSession.getActiveSession() is spark
    assert SparkSession.getDefaultSession() is spark
    assert SparkSession.builder.getOrCreate() is spark
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    with pytest.raises(NotImplementedError):
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    with pytest.raises(NotImplementedError):
        SparkSession.builder.master("spark://cluster")
    row = Row("id", "id", "value")(11, 12, "x")
    assert row[0] == row.id == row["id"] == 11
    assert row.asDict() == {"id": 12, "value": "x"}
    assert pickle.loads(pickle.dumps(row)).value == "x"
    with pytest.raises(KeyError):
        row["unknown"]
    schema = T.StructType().add("id", T.LongType(), False, {"unit": "item"}).add("label", "string")
    frame = spark.createDataFrame([Row(2, "β"), Row(1, None)], schema)
    assert frame.schema == schema
    fields = frame.schema.jsonValue()["fields"]
    assert isinstance(fields, list) and fields[0]["type"] == "long"
    assert frame.columns == ["id", "label"]
    frame.createTempView("items")
    assert spark.catalog.tableExists("items")
    assert spark.catalog.listTables()[0].name == "items"
    with spark.newSession() as other:
        assert not other.catalog.tableExists("items")
        assert other.range(1, 6, 2).collect() == [Row(id=1), Row(id=3), Row(id=5)]
    result = spark.sql("SELECT id, label FROM items WHERE id >= 2")
    assert result.head() == Row(id=2, label="β")
    assert spark.catalog.dropTempView("items")
    assert result.first() == Row(id=2, label="β")


def test_typed_empty_data_inference_and_explicit_rejections(spark: SparkSession) -> None:
    typed = spark.createDataFrame([], "`item.id` BIGINT NOT NULL, price DECIMAL(10, 4)")
    assert typed.schema["item.id"] == T.StructField("item.id", T.LongType(), False)
    assert typed.schema[1].dataType == T.DecimalType(10, 4)
    assert typed.collect() == []
    assert spark.createDataFrame([{"name": "x", "id": 1}]).columns == ["id", "name"]
    assert spark.createDataFrame([Row("x", 1)], ["name", "id"]).schema["id"].dataType == T.LongType()
    with pytest.raises(ValueError, match="typed schema"):
        spark.createDataFrame([])
    with pytest.raises(ValueError, match="Nonnullable"):
        spark.createDataFrame([(None,)], "id long not null")
    with pytest.raises(TypeError, match="unsupported"):
        spark.createDataFrame([(1,)], "id smallint")
    with pytest.raises(TypeError, match="Unsupported Arrow"):
        spark.createDataFrame([(None,)], ["id"])


def test_native_silver_operations_and_statement_clock(spark: SparkSession, tmp_path: Path) -> None:
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("a", pa.int32()),
            ("b", pa.int32()),
            ("price", pa.float64()),
            ("event_day", pa.string()),
            ("event_ts", pa.string()),
        ]
    )
    rows = [
        {"id": 1, "a": 1, "b": 2, "price": 2.125, "event_day": "2000-02-29", "event_ts": "2000-02-29 07:08:09.000001"},
        {"id": 1, "a": 3, "b": 4, "price": None, "event_day": "bad", "event_ts": None},
        {"id": 2, "a": 5, "b": 6, "price": None, "event_day": None, "event_ts": None},
    ]
    for index, chunk in enumerate((rows[:2], rows[2:])):
        pq.write_table(pa.Table.from_pylist(chunk, schema=schema), tmp_path / f"{index}.parquet")
    data = spark.read.format("parquet").load(tmp_path)
    assigned = data.withColumnsRenamed({"a": "b", "b": "a", "missing": "no_effect"}).withColumns(
        {
            "a": F.col("b"),
            "b": F.col("a"),
            "key": F.concat("a", F.lit("_"), "b"),
            "ingestion_timestamp": F.current_timestamp(),
            "second_clock": F.current_timestamp(),
            "amount": F.coalesce("price", F.lit(0.0)).cast(T.DecimalType(10, 4)),
            "day": F.col("event_day").try_cast(T.DateType()),
            "stamp": F.col("event_ts").cast(T.TimestampType()),
        }
    )
    # Simultaneous assignments resolve references against the incoming schema.
    first = assigned.orderBy("id", F.asc("a")).first()
    assert first is not None
    assert (first.a, first.b, first.key) == (1, 2, "2_1")
    assert first.amount == Decimal("2.1250")
    assert first.day == date(2000, 2, 29)
    assert first.stamp == datetime(2000, 2, 29, 7, 8, 9, 1)
    ranking = Window.partitionBy("id").orderBy(F.desc("a"))
    winners = (
        assigned.withColumn("rn", F.row_number().over(ranking))
        .where("rn = 1")
        .transform(lambda frame, col: frame.drop(col), "rn")
        .orderBy("id")
    )
    actual = winners.collect()
    assert [(row.id, row.a, row.b, row.amount) for row in actual] == [
        (1, 3, 4, Decimal("0.0000")),
        (2, 5, 6, Decimal("0.0000")),
    ]
    assert {row.ingestion_timestamp for row in actual} == {row.second_clock for row in actual}
    assert len({row.ingestion_timestamp for row in actual}) == 1
    assert winners.schema["amount"].dataType == T.DecimalType(10, 4)
    assert winners.schema["stamp"].dataType == T.TimestampType()
    with pytest.raises(QueryError):
        data.withColumns({"new": F.lit(1), "other": F.col("new")}).collect()
    with pytest.raises(FileNotFoundError):
        spark.read.parquet(tmp_path / "missing")


def test_projection_and_local_writer(spark: SparkSession, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    frame = spark.createDataFrame([(1, 2)], "`key.id` int, value bigint")
    out = frame.select(F.col("`key.id`").alias("id"), "value")
    assert out.collect() == [Row(id=1, value=2)]
    iterator = out.toLocalIterator()
    assert next(iterator) == Row(id=1, value=2)
    iterator.close()
    out.show()
    assert "id | value" in capsys.readouterr().out
    target = tmp_path / "written.parquet"
    out.write.parquet(target)
    assert spark.read.parquet(target).count() == 1
    with pytest.raises(FileExistsError):
        out.write.parquet(target)
    with pytest.raises(ValueError):
        out.write.mode("append").parquet(target)
    with pytest.raises(NotImplementedError):
        out.write.mode("unsupported")
    with pytest.raises(NotImplementedError):
        spark.read.option("mergeSchema", True)
