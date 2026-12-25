"""Physical nested projection checks over small synthetic local Parquet files."""

from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session, Window
from repark_dotnet import functions as F
from repark_dotnet.iceberg import NativeCatalog


def write_nested(path: Path) -> pa.Table:
    item = pa.struct([("x", pa.int64()), ("extra", pa.string())])
    inner = pa.struct([("a.b", pa.int64()), ("unused", pa.string())])
    payload = pa.struct(
        [
            ("inner", inner),
            ("keep", pa.int64()),
            ("items", pa.list_(item)),
            ("lookup", pa.map_(pa.string(), item)),
            ("unused", pa.string()),
        ]
    )
    values: list[dict[str, object] | None] = [None, {"inner": None, "keep": 0, "items": [], "lookup": []}]
    values += [
        {
            "inner": {"a.b": i, "unused": "hidden"},
            "keep": i % 2,
            "items": [None, {"x": i, "extra": "retained"}],
            "lookup": [("a.b", {"x": i, "extra": "retained"})],
            "unused": "hidden",
        }
        for i in range(2, 8)
    ]
    table = pa.table({"id": range(8), "payload": pa.array(values, type=payload), "payload.inner": range(100, 108)})
    pq.write_table(table, path, row_group_size=2)
    return table


@pytest.mark.parametrize("readers", [1, 4])
def test_nested_leaf_pruning_retains_ancestor_validity_and_exact_names(tmp_path: Path, readers: int) -> None:
    path = tmp_path / "nested.parquet"
    write_nested(path)
    with Session(batch_size=1, parquet_parallelism=readers) as session:
        frame = session.read.parquet(path)
        leaf = F.col("payload").getField("inner").getField("a.b")
        query = frame.select(leaf.alias("value"), F.col("payload.inner").alias("literal_name"))
        assert query.collect() == [{"value": None if i < 2 else i, "literal_name": 100 + i} for i in range(8)]
        assert query.profile()["parquetColumnChunksRead"] == 8  # two leaves per row group
        assert frame.select(leaf.alias("value")).profile()["parquetColumnChunksRead"] == 4


@pytest.mark.parametrize("readers", [1, 4])
def test_filter_and_dynamic_collection_arguments_keep_all_dependencies(tmp_path: Path, readers: int) -> None:
    path = tmp_path / "filtered.parquet"
    write_nested(path)
    with Session(batch_size=1, parquet_parallelism=readers) as session:
        frame = session.read.parquet(path)
        payload = F.col("payload")
        leaf = payload.getField("inner").getField("a.b")
        query = frame.filter(payload.getField("keep") > 0).select(leaf.alias("value"))
        assert query.collect() == [{"value": i} for i in (3, 5, 7)]
        assert query.profile()["parquetColumnChunksRead"] == 8
        query = frame.select(
            F.get(payload.getField("items"), payload.getField("keep")).getField("extra").alias("value")
        )
        assert query.collect() == [{"value": "retained" if i >= 2 and i % 2 else None} for i in range(8)]
        assert query.profile()["parquetColumnChunksRead"] == 8  # selected list leaf + dynamic index


@pytest.mark.parametrize("readers", [1, 4])
def test_generators_maps_and_whole_structs_preserve_complete_collections(tmp_path: Path, readers: int) -> None:
    path = tmp_path / "collections.parquet"
    table = write_nested(path)
    with Session(batch_size=1, parquet_parallelism=readers) as session:
        frame = session.read.parquet(path)
        payload = F.col("payload")
        query = frame.select(F.explode_outer(payload.getField("items")).alias("item"))
        assert query.collect() == [{"item": None}, {"item": None}] + [
            {"item": value} for i in range(2, 8) for value in (None, {"x": i, "extra": "retained"})
        ]
        assert query.profile()["parquetColumnChunksRead"] == 8
        query = frame.select(payload.getField("lookup")["a.b"].getField("extra").alias("value"))
        assert query.collect() == [{"value": None if i < 2 else "retained"} for i in range(8)]
        assert query.profile()["parquetColumnChunksRead"] == 8  # map key and selected value leaf
        query = frame.select("payload", payload.getField("inner").getField("a.b").alias("value"))
        assert query.toArrow().column("payload").equals(table.column("payload"))
        assert query.profile()["parquetColumnChunksRead"] == 36  # all nine struct leaves


@pytest.mark.parametrize("readers", [1, 4])
def test_nested_aggregate_count_and_missing_fields(tmp_path: Path, readers: int) -> None:
    path = tmp_path / "aggregate.parquet"
    write_nested(path)
    with Session(batch_size=1, parquet_parallelism=readers) as session:
        frame = session.read.parquet(path)
        leaf = F.col("payload").getField("inner").getField("a.b")
        query = frame.agg(F.sum(leaf).alias("total"), F.count(leaf).alias("n"))
        assert query.collect() == [{"total": 27, "n": 6}]
        assert query.profile()["parquetColumnChunksRead"] == 4
        assert frame.agg(F.count().alias("n")).profile()["parquetColumnChunksRead"] == 0
        for expression in (
            F.col("payload").getField("missing"),
            F.col("missing").getField("x"),
            F.col("id").getField("missing"),
            leaf.getField("missing"),
        ):
            with pytest.raises(QueryError):
                frame.select(expression.alias("bad")).limit(0).collect()


def test_name_only_projection_scope_and_alias_fallback(tmp_path: Path) -> None:
    path = tmp_path / "scope.parquet"
    write_nested(path)
    with Session(batch_size=1) as session:
        frame = session.read.parquet(path)
        leaf = F.col("payload").getField("inner").getField("a.b")
        query = frame.select("payload", "id").select(leaf.alias("value"))
        assert query.collect() == [{"value": None if i < 2 else i} for i in range(8)]
        assert query.profile()["parquetColumnChunksRead"] == 4
        aliased = frame.select(F.col("payload").alias("renamed"))
        query = aliased.select(F.col("renamed").getField("inner").getField("a.b").alias("value"))
        assert query.collect() == [{"value": None if i < 2 else i} for i in range(8)]
        for inner in (frame.select("payload", "missing"), frame.select("id")):
            with pytest.raises(QueryError):
                inner.select(leaf.alias("value")).limit(0).collect()


@pytest.mark.parametrize("readers", [1, 4])
def test_snapshot_fragments_use_the_same_nested_selection(tmp_path: Path, readers: int) -> None:
    inner = pa.struct([("a.b", pa.int64()), ("unused", pa.string())])
    payload = pa.struct([("inner", inner), ("unused", pa.int64())])
    table = pa.table(
        {
            "payload": pa.array(
                [None, {"inner": None}] + [{"inner": {"a.b": i, "unused": "hidden"}, "unused": i} for i in range(2, 8)],
                type=payload,
            )
        }
    )
    with Session(parquet_parallelism=readers) as session:
        session.createDataFrame(table).write.snapshot(tmp_path / "snapshot", max_rows_per_fragment=2)
        frame = session.read.snapshot(tmp_path / "snapshot")
        query = frame.select(F.col("payload").getField("inner").getField("a.b").alias("value"))
        assert query.collect() == [{"value": None if i < 2 else i} for i in range(8)]
        assert query.profile()["parquetColumnChunksRead"] == 4


@pytest.mark.parametrize("source", ["parquet", "snapshot", "iceberg"])
@pytest.mark.parametrize("readers", [1, 4])
def test_window_leaf_pruning_and_generated_source_names(tmp_path: Path, source: str, readers: int) -> None:
    path = tmp_path / "windows.parquet"
    table = write_nested(path)
    # Use the canonical Parquet element name for snapshot schema round trips.
    payload_type = pa.struct(
        [
            pa.field("items", pa.list_(pa.field("element", field.type.value_type))) if field.name == "items" else field
            for field in table.schema.field("payload").type
            if field.name != "lookup"
        ]
    )
    table = table.set_column(1, "payload", pa.array(table.column("payload").to_pylist(), type=payload_type))
    table = table.rename_columns(["id", "payload", "partition.key"])
    pq.write_table(table, path, row_group_size=2)
    with Session(batch_size=1, parquet_parallelism=readers) as session:
        groups = 4
        if source == "parquet":
            frame = session.read.parquet(path)
        elif source == "snapshot":
            session.createDataFrame(table).write.snapshot(tmp_path / "snapshot", max_rows_per_fragment=2)
            frame = session.read.snapshot(tmp_path / "snapshot")
            groups = 8  # one writer batch per row group
        else:
            catalog = NativeCatalog.local(tmp_path / "catalog", write_namespaces=["test"])
            catalog.create_namespace("test")
            session.register_catalog("local", catalog)
            session.createDataFrame(table).write.iceberg(
                "local.test.nested", mode="create", expected_snapshot_id=None, commit_id=uuid4()
            )
            frame = session.table("local.test.nested")
            groups = 8  # one writer batch per row group
        payload = F.col("payload")
        leaf = payload.getField("inner").getField("a.b")
        window = Window.partitionBy("partition.key").orderBy("id")
        query = frame.select(
            leaf.alias("value"), F.row_number().over(window).alias("n"), F.sum("id").over(window).alias("total")
        )
        assert sorted(query.collect(), key=lambda row: row["total"]) == [
            {"value": None if i < 2 else i, "n": 1, "total": i} for i in range(8)
        ]
        assert query.profile()["parquetColumnChunksRead"] == 3 * groups

        # Windows bind generated id positions; the scalar id remains the source id.
        query = frame.filter(payload.getField("keep") > 0).select(
            F.col("id").alias("source_id"),
            leaf.alias("value"),
            F.posexplode_outer(payload.getField("items")).alias("id", "item"),
            F.row_number().over(window).alias("n"),
            F.sum("id").over(window).alias("total"),
            F.lag("id").over(window).alias("previous"),
        )
        assert sorted(query.collect(), key=lambda row: (row["source_id"], row["n"])) == [
            {
                "source_id": i,
                "value": i,
                "id": position,
                "item": None if position == 0 else {"x": i, "extra": "retained"},
                "n": position + 1,
                "total": position,
                "previous": None if position == 0 else 0,
            }
            for i in (3, 5, 7)
            for position in (0, 1)
        ]
        assert query.profile()["parquetColumnChunksRead"] == 6 * groups

        # Without aliases the generator shape is determined during binding.
        query = frame.select(
            leaf.alias("value"), F.explode_outer(payload.getField("items")), F.row_number().over(window).alias("n")
        )
        assert len(query.collect()) == 14
