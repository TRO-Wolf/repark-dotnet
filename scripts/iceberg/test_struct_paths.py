"""Projection boundaries, quoted path components and collection siblings."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _native_delete_fixture import descriptor
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as SF
from test_nested_projection import PRUNING_SCHEMA, TABLE, NestedFixture, field, seed_pruning


@pytest.mark.parametrize("name", ["a.", ".a", "a..b", "a.`bad", "`bad.a", "a.`bad`suffix", "a.``"])
def test_invalid_spark_struct_paths_fail_before_execution(name: str) -> None:
    with pytest.raises(ValueError):
        SF.col(name)


def test_dotted_projection_and_literal_segments_survive_unused_list_sibling(tmp_path: Path) -> None:
    schema = pa.schema(
        [
            (
                "event.data",
                pa.struct([("labels", pa.list_(pa.string())), ("user.id", pa.int64()), ("a`b", pa.string())]),
            ),
            ("event", pa.struct([("info", pa.int64())])),
        ]
    )
    store = NestedFixture(tmp_path, schema)
    physical = pa.schema(
        [
            field(
                "record",
                pa.struct(
                    [
                        field("old_labels", pa.list_(field("element", pa.string(), 3)), 2),
                        field("old_code", pa.string(), 5),
                        field("old_id", pa.int64(), 4),
                    ]
                ),
                1,
            ),
            field("other", pa.struct([field("other_key", pa.int64(), 7)]), 6),
        ]
    )
    path = store.directory / "mixed.parquet"
    rows = [
        {"record": {"old_labels": ["a"], "old_code": "included", "old_id": 9}, "other": {"other_key": 42}},
        {"record": None, "other": None},
        {"record": {"old_labels": [], "old_code": None, "old_id": None}, "other": {"other_key": 0}},
    ]
    pq.write_table(pa.Table.from_pylist(rows, schema=physical), path, row_group_size=2)
    store.publish([descriptor(path, len(rows))])
    with Session() as session:
        session.register_catalog("local", store.catalog)
        predicate = F.col("event.data").getField("user.id") == 9
        plan = session.read.plan_iceberg(TABLE, columns=["event"], predicate=predicate)
        assert plan.data_files == 1
        filtered = session.read.iceberg(TABLE, columns=["event"], predicate=predicate)
        assert filtered.toArrow().to_pydict() == {"event": [{"info": 42}]}
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        frame = spark.table(TABLE)
        child = frame["`event.data`"]["user.id"]
        projected = frame.select("`event.data`.`user.id`", child.alias("also"), "`event.data`.`a``b`", "event.info")
        assert projected.toArrow().to_pydict() == {
            "user.id": [9, None, None],
            "also": [9, None, None],
            "a`b": ["included", None, None],
            "info": [42, None, 0],
        }
        assert projected._frame.profile()["parquetColumnChunksRead"] == 6
        assert frame.filter(child == 9).select("event.info").collect() == [(42,)]
        assert frame.agg(SF.sum(child).alias("total")).collect() == [(9,)]
        assert frame.select("`event.data`").toArrow().to_pydict() == {
            "event.data": [
                {"labels": ["a"], "user.id": 9, "a`b": "included"},
                None,
                {"labels": [], "user.id": None, "a`b": None},
            ]
        }
        labels = frame.select("`event.data`.labels")
        assert labels.toArrow().to_pydict() == {"labels": [["a"], None, []]}
        assert labels._frame.profile()["parquetColumnChunksRead"] == 2


def test_projection_boundaries_do_not_hide_missing_inputs_or_reintroduce_dropped_columns(tmp_path: Path) -> None:
    store = NestedFixture(tmp_path, PRUNING_SCHEMA)
    seed_pruning(store, delete=False)
    with Session() as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE, columns=["details", "id"])
        leaf = F.col("details").getField("nested").getField("caption").alias("caption")
        assert source.select("details").select(leaf).profile()["parquetColumnChunksRead"] == 4
        with pytest.raises(QueryError, match="Unknown"):
            source.select("id").select(leaf).collect()
        with pytest.raises(QueryError, match="Unknown"):
            source.select("details", "absent").select(leaf).collect()
        with pytest.raises(QueryError):
            source.select("details", "details").select(leaf).collect()
        renamed = source.select(F.col("details").alias("payload"))
        assert renamed.select(F.col("payload").getField("total").alias("n")).collect() == [
            {"n": i * 10 if i % 4 == 3 else None} for i in range(12)
        ]
