"""Partitioned Spark SQL CTAS binds one native initial spec before publication."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path

import pytest
from qengine import QueryError
from qengine.iceberg import IcebergConflict, NativeCatalog
from qengine.spark.sql import SparkSession
from qengine.spark.sql._iceberg_sql import _Envelope

_TABLE = "lab.sales.orders"
_NAME = "sales.orders"
_ROWS = [
    (1, "west", date(2024, 1, 1), datetime(2024, 1, 1, 1), "alpha"),
    (2, "west", date(2024, 1, 1), datetime(2024, 1, 1, 2), "alpine"),
    (3, "east", date(2024, 2, 2), datetime(2024, 2, 2, 3), "beta"),
    (4, None, None, None, None),
]
_DDL = "id LONG, region STRING, sold DATE, sold_at TIMESTAMP_NTZ, label STRING"


@pytest.fixture
def mounted(tmp_path: Path) -> Iterator[tuple[SparkSession, NativeCatalog]]:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame(_ROWS, _DDL).createOrReplaceTempView("source")
        yield spark, catalog


@pytest.mark.parametrize(
    ("partition", "source_id", "name", "transform", "file_count"),
    [
        ("region", 2, "region", "identity", 3),
        ("YEARS(sold)", 3, "sold_year", "year", 2),
        ("months(sold)", 3, "sold_month", "month", 3),
        ("days(sold)", 3, "sold_day", "day", 3),
        ("hours(sold_at)", 4, "sold_at_hour", "hour", 4),
        ("bucket(0001, id)", 1, "id_bucket", "bucket[1]", 1),
        ("truncate(2, label)", 5, "label_trunc", "truncate[2]", 3),
        ("truncate(2147483647, id)", 1, "id_trunc", "truncate[2147483647]", 1),
    ],
)
def test_ctas_transform_metadata_and_partition_routing(
    mounted: tuple[SparkSession, NativeCatalog],
    partition: str,
    source_id: int,
    name: str,
    transform: str,
    file_count: int,
) -> None:
    spark, catalog = mounted
    result = spark.sql(f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY ({partition}) AS SELECT * FROM source")
    assert result.columns == [] and result.collect() == [] and result.count() == 0
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == _ROWS
    head = catalog.inspect(_NAME)
    assert head["spec_id"] == 0 and len(head["history"]) == 1
    files = catalog.files(_NAME)
    assert len(files) == file_count and sum(item["record_count"] for item in files) == len(_ROWS)
    assert all(item["spec_id"] == 0 for item in files)
    metadata = json.loads(next(catalog.root.rglob("*metadata.json")).read_text())
    assert metadata["default-spec-id"] == 0
    assert metadata["partition-specs"] == [
        {"spec-id": 0, "fields": [{"source-id": source_id, "field-id": 1000, "name": name, "transform": transform}]}
    ]


@pytest.mark.parametrize("empty", [False, True])
def test_mixed_partition_ctas_and_empty_input(mounted: tuple[SparkSession, NativeCatalog], empty: bool) -> None:
    spark, catalog = mounted
    where = " WHERE id < 0" if empty else ""
    result = spark.sql(
        f"CREATE TABLE {_TABLE} USING iceberg "
        "PARTITIONED BY (region, days(sold), bucket(1, id), truncate(2, label)) "
        f"AS SELECT * FROM source{where}"
    )
    assert result.collect() == []
    head = catalog.inspect(_NAME)
    assert head["spec_id"] == 0 and len(head["history"]) == 1
    assert spark.table(_TABLE).count() == (0 if empty else 4)
    assert len(catalog.files(_NAME)) == (0 if empty else 3)
    # An empty create still persists the spec: the first append routes by it.
    spark.sql(f"INSERT INTO {_TABLE} SELECT * FROM source")
    assert len(catalog.files(_NAME)) == (3 if empty else 6)
    assert spark.table(_TABLE).count() == (4 if empty else 8)


def test_ctas_preserves_quoted_identifiers_and_comments(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.createDataFrame([(1, "west"), (2, "east")], ["select", "region"]).createOrReplaceTempView("quoted")
    result = spark.sql(
        "/* envelope */ cReAtE TABLE `lab`.`sales`.`orders` USING iCeBeRg "
        "PARTITIONED /* fields */ BY (`region`, BuCkEt(1, `select`)) "
        "AS SELECT * FROM quoted; -- tail"
    )
    assert result.collect() == [] and spark.table(_TABLE).columns == ["select", "region"]
    assert Counter(map(tuple, spark.table(_TABLE).collect())) == Counter([(1, "west"), (2, "east")])
    metadata = json.loads(next(catalog.root.rglob("*metadata.json")).read_text())
    fields = metadata["partition-specs"][0]["fields"]
    assert [(field["name"], field["transform"]) for field in fields] == [
        ("region", "identity"),
        ("select_bucket", "bucket[1]"),
    ]


def test_partitioned_ctas_pins_source_and_created_table(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.sql("CREATE TABLE lab.sales.original USING iceberg AS SELECT * FROM source")
    source_pin = spark.table("lab.sales.original")
    source_pin.createOrReplaceTempView("pinned_source")
    spark.sql("INSERT INTO lab.sales.original SELECT * FROM source")
    spark.sql(f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY (region, days(sold)) AS SELECT * FROM pinned_source")
    created_pin = spark.table(_TABLE)
    initial = catalog.inspect(_NAME)
    old_files = catalog.files(_NAME)
    with pytest.raises(IcebergConflict):
        spark.sql(f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY (id) AS SELECT * FROM source")
    assert catalog.inspect(_NAME) == initial and catalog.files(_NAME) == old_files
    spark.sql(f"INSERT OVERWRITE {_TABLE} SELECT * FROM source WHERE id = 1")
    assert [tuple(row) for row in source_pin.orderBy("id").collect()] == _ROWS
    assert [tuple(row) for row in created_pin.orderBy("id").collect()] == _ROWS
    assert [tuple(row) for row in spark.table(_TABLE).collect()] == [_ROWS[0]]
    assert len(catalog.inspect(_NAME)["history"]) == 2


@pytest.mark.parametrize(
    "clause",
    [
        "PARTITIONED BY ()",
        "PARTITIONED BY (id,)",
        "PARTITIONED BY (id, id)",
        "PARTITIONED BY (id + 1)",
        "PARTITIONED BY (id AS renamed)",
        "PARTITIONED BY (nested.id)",
        "PARTITIONED BY (`nested.id`)",
        "PARTITIONED BY (` id`)",
        "PARTITIONED BY (`id\x85`)",
        "PARTITIONED BY (identity(id))",
        "PARTITIONED BY (year(sold))",
        "PARTITIONED BY (`days`(sold))",
        "PARTITIONED BY (days())",
        "PARTITIONED BY (days(sold, sold_at))",
        "PARTITIONED BY (days(days(sold)))",
        "PARTITIONED BY (bucket(id, 2))",
        "PARTITIONED BY (bucket(0, id))",
        "PARTITIONED BY (bucket(-1, id))",
        "PARTITIONED BY (bucket(1.0, id))",
        "PARTITIONED BY (bucket(1e1, id))",
        "PARTITIONED BY (bucket(2147483648, id))",
        "PARTITIONED BY (bucket(1, id, region))",
        "PARTITIONED BY (truncate(0, label))",
        "PARTITIONED BY (truncate('2', label))",
        "PARTITIONED BY (bucket(2, id), bucket(3, id))",
        "PARTITIONED BY (id_bucket, bucket(2, id))",
        "PARTITIONED BY (region) LOCATION '/tmp/elsewhere'",
        "PARTITIONED BY (region) TBLPROPERTIES ('format-version'='2')",
        "PARTITIONED BY (region) PARTITIONED BY (id)",
    ],
)
def test_bad_partition_syntax_fails_before_source_planning(
    mounted: tuple[SparkSession, NativeCatalog], clause: str
) -> None:
    spark, catalog = mounted
    with pytest.raises((ValueError, NotImplementedError)):
        spark.sql(f"CREATE TABLE {_TABLE} USING iceberg {clause} AS SELECT * FROM nonexistent")
    assert not catalog.table_exists(_NAME)
    assert list(catalog.root.rglob("*.parquet")) == []
    assert list(catalog.root.rglob("*metadata.json")) == []


@pytest.mark.parametrize(
    ("partition", "select"),
    [
        ("missing", "*"),
        ("days(id)", "*"),
        ("hours(sold)", "*"),
        ("truncate(2, sold)", "*"),
        ("bucket(2, flag)", "id, id > 1 AS flag"),
        ("bucket(2, id)", "id, region AS id_bucket"),
        ("truncate(2, label)", "label, id AS label_trunc"),
    ],
)
def test_invalid_partition_binding_leaves_no_table_or_files(
    mounted: tuple[SparkSession, NativeCatalog], partition: str, select: str
) -> None:
    spark, catalog = mounted
    with pytest.raises(QueryError):
        spark.sql(f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY ({partition}) AS SELECT {select} FROM source")
    assert not catalog.table_exists(_NAME)
    assert list(catalog.root.rglob("*.parquet")) == []
    assert list(catalog.root.rglob("*metadata.json")) == []


def test_failed_partitioned_ctas_execution_cleans_staged_files(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.createDataFrame([("1", "west"), ("bad", "east")], ["text", "region"]).createOrReplaceTempView("invalid")
    with pytest.raises(QueryError):
        spark.sql(
            f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY (region) "
            "AS SELECT CAST(text AS BIGINT) AS id, region FROM invalid"
        )
    assert not catalog.table_exists(_NAME)
    assert list(catalog.root.rglob("*.parquet")) == []
    assert list(catalog.root.rglob("*metadata.json")) == []


@pytest.mark.parametrize("column", ["re`gion", "has space", "日本語"])
def test_quoted_partition_names_outside_native_limits_do_not_publish(
    mounted: tuple[SparkSession, NativeCatalog], column: str
) -> None:
    spark, catalog = mounted
    spark.createDataFrame([(1, "west")], ["id", column]).createOrReplaceTempView("quoted")
    quoted = "`" + column.replace("`", "``") + "`"
    with pytest.raises(QueryError, match="Avro-compatible"):
        spark.sql(f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY ({quoted}) AS SELECT * FROM quoted")
    assert not catalog.table_exists(_NAME)
    assert list(catalog.root.rglob("*.parquet")) == []
    assert list(catalog.root.rglob("*metadata.json")) == []


def test_partitioned_ctas_requires_write_permission_before_source_planning(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    with SparkSession.builder.create() as readonly:
        readonly.register_catalog("lab", NativeCatalog.local(catalog.root, name="lab"))
        with pytest.raises(PermissionError):
            readonly.sql(f"CREATE TABLE {_TABLE} USING iceberg PARTITIONED BY (region) AS SELECT * FROM nonexistent")
    with pytest.raises(PermissionError):
        spark.sql("CREATE TABLE lab.denied.orders USING iceberg PARTITIONED BY (region) AS SELECT * FROM nonexistent")
    assert not catalog.table_exists(_NAME)
    assert list(catalog.root.rglob("*.parquet")) == []


def test_partition_declaration_field_count_boundaries() -> None:
    fields = ",".join(f"c{index}" for index in range(1024))
    partition = _Envelope(f"PARTITIONED BY ({fields})").partition()
    assert partition is not None and len(partition) == 1024
    with pytest.raises(ValueError, match="1024"):
        _Envelope(f"PARTITIONED BY ({fields},extra)").partition()
