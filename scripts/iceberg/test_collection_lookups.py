"""Evaluate collection lookups against native and independently evolved Iceberg files."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session, Window
from repark_dotnet import functions as F
from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as SF
from test_collection_projection import ITEM, TABLE, seed


@pytest.mark.parametrize("readers", [1, 4])
def test_lookup_chains_resolve_evolved_collection_ids(tmp_path: Path, readers: int) -> None:
    store = seed(tmp_path)
    with Session(batch_size=2, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE, columns=["items", "lookup", "buckets", "added_map"])
        last = F.try_element_at("items", F.lit(-1))
        entry = F.col("lookup")["a"]
        projected = source.select(
            last.alias("last"),
            last.getField("code").alias("code"),
            F.get(last.getField("labels"), 2).alias("label"),
            F.try_element_at(entry.getField("scores"), F.lit(-1)).alias("score"),
            F.get("buckets", 2)["x"].alias("bucket"),
            F.col("added_map")["missing"].isNull().alias("absent"),
        )
        result = projected.toArrow()
        result.validate(full=True)
        assert result.schema.field("last").type == ITEM
        assert result.num_rows == 24
        for i, row in enumerate(result.to_pylist()):
            present = i % 5 >= 2
            assert row["code"] == row["bucket"] == (i if present else None)
            assert row["label"] == (str(i) if i % 5 == 4 else None)
            assert row["score"] == (i + 1 if i % 5 == 2 else None)
            assert row["absent"] is True
            if present:
                assert row["last"]["code"] == i and row["last"]["added"] is None
            else:
                assert row["last"] is None
        assert source.agg(F.sum(last.getField("code")).alias("total")).collect() == [
            {"total": sum(i for i in range(24) if i % 5 >= 2)}
        ]


def test_dynamic_keys_and_filters_prune_unrelated_struct_siblings(tmp_path: Path) -> None:
    catalog = Catalog.local(tmp_path, name="lab", write_namespaces=["ns"])
    catalog.create_namespace("ns")
    payload = pa.struct(
        [("xs", pa.list_(pa.int64())), ("by.key", pa.map_(pa.string(), pa.int64())), ("unused", pa.string())]
    )
    selector = pa.struct([("position", pa.int32()), ("name", pa.string()), ("unused", pa.float64())])
    schema = pa.schema([("id", pa.int64()), ("payload", payload), ("selector", selector)])
    data = pa.Table.from_pylist(
        [
            {
                "id": i,
                "payload": None if i % 7 == 0 else {"xs": [i, -i], "by.key": {"α": i, "β": -i}, "unused": "skip"},
                "selector": None
                if i % 5 == 0
                else {"position": i % 2, "name": "α" if i % 2 == 0 else "β", "unused": 1.0},
            }
            for i in range(32)
        ],
        schema=schema,
    )
    name = "lab.ns.keyed"
    with Session(batch_size=3, parquet_parallelism=4) as session:
        session.register_catalog("lab", catalog)
        session.createDataFrame(data).write.iceberg(name, mode="create", expected_snapshot_id=None, commit_id=uuid4())
        frame = session.read.iceberg(name, columns=["payload", "selector", "id"])
        value = F.get(F.col("payload")["xs"], F.col("selector").getField("position"))
        mapped = F.col("payload")["by.key"][F.col("selector")["name"]]
        result = frame.filter(mapped > 0).select(value.alias("v"))
        expected = [i for i in range(32) if i % 7 and i % 5 and i % 2 == 0]
        assert result.toArrow()["v"].to_pylist() == expected
        profile = result.profile()
        groups = profile["parquetRowGroupsRead"]
        # Two selector fields, list element, map key and map value. Skip the
        # unreferenced ID as well as both unrelated siblings.
        assert groups > 0 and profile["parquetColumnChunksRead"] == groups * 5
        assert frame.filter(mapped > 0).agg(F.sum(value).alias("total")).collect() == [{"total": sum(expected)}]
        with pytest.raises(QueryError):
            session.read.iceberg(name, columns=["payload"]).select(mapped.alias("v")).toArrow()
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        table = spark.table(name)
        via_spark = table.select(SF.element_at(SF.col("payload")["by.key"], SF.col("selector.name")).alias("v"))
        assert via_spark.toArrow()["v"].to_pylist() == [
            None if i % 7 == 0 or i % 5 == 0 else i if i % 2 == 0 else -i for i in range(32)
        ]
        profile = via_spark._frame.profile()
        assert profile["parquetColumnChunksRead"] == 3 * profile["parquetRowGroupsRead"]


def test_strict_lookup_observes_only_rows_surviving_filter(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        frame = spark.table(TABLE)
        last = SF.element_at("items", -1).getField("code").alias("code")
        with pytest.raises(QueryError):
            frame.select(last).toArrow()
        survivors = frame.filter(SF.get("items", 0).isNotNull()).select(last)
        assert survivors.toArrow()["code"].to_pylist() == [i for i in range(24) if i % 5 >= 2 and i % 2 == 0]
        safe = frame.select(SF.try_element_at("items", SF.lit(99)).alias("missing")).toArrow()
        assert safe["missing"].null_count == safe.num_rows == 24


def test_window_expression_as_array_index() -> None:
    data = pa.table({"id": [2, 1, 4, 3], "items": [[6, 7], [5], None, []]})
    with Session(batch_size=2) as session:
        position = F.row_number().over(Window.orderBy("id"))
        result = session.createDataFrame(data).select("id", F.try_element_at("items", position).alias("item"))
        assert result.orderBy("id").toArrow()["item"].to_pylist() == [5, 7, None, None]


@pytest.mark.parametrize("readers", [1, 4])
def test_pruned_repeated_fields_follow_evolved_ids_and_missing_children(tmp_path: Path, readers: int) -> None:
    """Both files reorder the fields, rename them and store promoted numbers as int32."""
    store = seed(tmp_path)
    with Session(batch_size=3, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        item = F.try_element_at("items", F.lit(-1))
        mapped = F.col("lookup")["a"]
        query = source.select(
            item.getField("code").alias("code"),
            mapped.getField("name").alias("name"),
        )
        actual = query.toArrow()
        actual.validate(full=True)
        assert actual.schema == pa.schema([("code", pa.int64()), ("name", pa.string())])
        assert actual.to_pylist() == [
            {"code": i, "name": str(i)} if i % 5 >= 2 else {"code": None, "name": None} for i in range(24)
        ]
        # One list child, the map key and one value child, over six groups.
        assert query.profile()["parquetColumnChunksRead"] == 18

        # Even with no selected physical child, lookup still needs list lengths
        # and element validity. Out-of-bounds and null inputs must stay distinct
        # from a populated struct when another expression tests the whole value.
        missing = item.getField("added").alias("added")
        assert source.select(missing).collect() == [{"added": None}] * 24
        combined = source.select(missing, F.get("items", 0).isNotNull().alias("first_present"))
        assert combined.collect() == [{"added": None, "first_present": i % 5 >= 2 and i % 2 == 0} for i in range(24)]
