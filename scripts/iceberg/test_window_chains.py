"""Nested projections across window stages on evolved files and a pinned remote table."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest
from native_test_helpers import clean, native_remote
from repark_dotnet import QueryError, Session, Window
from repark_dotnet import functions as F
from test_collection_projection import ITEM, TABLE, seed
from test_remote_nested_binding import publish, requests


@pytest.mark.parametrize("readers", [1, 4])
def test_rank_before_filter_keeps_evolved_children_and_window_inputs(tmp_path: Path, readers: int) -> None:
    store = seed(tmp_path)
    with Session(batch_size=3, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        groups = source.select(
            "id",
            F.col("items").alias("basket"),
            F.when(F.col("id") < 12, 0).otherwise(1).alias("group_id"),
        )
        window = Window.partitionBy("group_id").orderBy("id")
        ranked = groups.select(
            "id",
            "basket",
            F.row_number().over(window).alias("n"),
            F.lag("id").over(window).alias("prev"),
            F.sum("id").over(window).alias("total"),
        )
        query = ranked.where(F.col("n") >= 3).select(
            "id", "n", "prev", "total", F.get("basket", 0).getField("code").alias("value")
        )
        result = query.toArrow()
        result.validate(full=True)
        actual = sorted(result.to_pylist(), key=lambda r: r["id"])
        assert actual == [
            {
                "id": i,
                "n": i % 12 + 1,
                "prev": i - 1,
                "total": sum(range(i // 12 * 12, i + 1)),
                "value": i if i % 5 >= 2 and i % 2 == 0 else None,
            }
            for i in range(24)
            if i % 12 >= 2
        ]
        assert query.profile()["parquetColumnChunksRead"] == 2 * 6
        # A sibling requested by another consumer must still be available.
        whole = ranked.select("n", "basket", F.get("basket", 0).getField("code").alias("value"))
        table = whole.toArrow()
        assert table.schema.field("basket").type == pa.list_(ITEM)
        assert whole.profile()["parquetColumnChunksRead"] == 3 * 6


def test_final_window_resolves_alias_dependencies_and_rejects_missing_keys(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with Session() as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        aliases = source.select(F.col("id").alias("sequence"), F.col("lookup").alias("rates"))
        query = aliases.select(
            F.rank().over(Window.orderBy("sequence")).alias("position"),
            F.col("rates")["a"].getField("name").alias("label"),
        )
        assert sorted(query.collect(), key=lambda r: r["position"]) == [
            {"position": i + 1, "label": str(i) if i % 5 >= 2 else None} for i in range(24)
        ]
        assert query.profile()["parquetColumnChunksRead"] == 3 * 6
        invalid = aliases.select("rates", F.rank().over(Window.orderBy("id")).alias("unused"))
        with pytest.raises(QueryError):
            invalid.select(F.col("rates")["a"].getField("name")).toArrow()


def test_window_selection_shares_pinned_metadata_and_rechecks_access(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        metadata = publish(tmp_path, store)
        source = session.read.iceberg("test.ns.table")
        ranked = source.select("items", F.rank().over(Window.orderBy("id")).alias("r"))
        query = ranked.select("r", F.get("items", 0).getField("price").alias("price"))
        store.s3_requests.clear()
        store.rest_requests.clear()
        query.explain()
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert not requests(store, ".parquet") and not requests(store, ".avro")
        store.s3_requests.clear()
        actual = query.toArrow()
        actual.validate(full=True)
        assert sorted(actual.to_pylist(), key=lambda r: r["r"]) == [
            {"r": i, "price": 42 if i == 1 else None} for i in range(1, 5)
        ]
        # Each action reauthorizes and verifies the pin once before reading data.
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert query.profile()["parquetColumnChunksRead"] == 4
        assert clean(scratch) and not store.rest_requests
        store.deny_s3 = True
        with pytest.raises(QueryError):
            query.toArrow()
        assert clean(scratch)


@pytest.mark.parametrize("readers", [1, 4])
def test_outer_positions_shadow_source_only_in_window_keys(tmp_path: Path, readers: int) -> None:
    store = seed(tmp_path)
    with Session(batch_size=3, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE).select("items", F.col("id").alias("p"))
        expanded = source.select(
            F.col("p").alias("original"),
            F.posexplode_outer("items").alias("p", "entry"),
            F.row_number().over(Window.orderBy("p", "items_missing")).alias("invalid"),
        )
        with pytest.raises(QueryError, match="items_missing"):
            expanded.select(F.col("entry").getField("code")).toArrow()
        ranked = source.select(
            F.col("p").alias("original"),
            F.posexplode_outer("items").alias("p", "entry"),
            F.rank().over(Window.orderBy("p")).alias("r"),
        )
        query = ranked.select("original", "p", "r", F.col("entry").getField("code").alias("cost"))
        table = query.toArrow()
        table.validate(full=True)
        # A null list or an empty list produces a null position. A null element has a real position.
        counts = [sum(i % 5 < 2 for i in range(24)), sum(i % 5 >= 2 for i in range(24))]
        later = sum(i % 5 >= 2 and i % 2 for i in range(24))
        ranks = {None: 1, 0: 1 + counts[0], 1: 1 + sum(counts), 2: 1 + sum(counts) + later}
        expected = []
        for i in range(24):
            positions: list[int | None] = [None] if i % 5 < 2 else [0, 1, 2] if i % 2 else [0]
            for pos in positions:
                value = None if pos is None or (pos == 0 and i % 2) else i
                expected.append({"original": i, "p": pos, "r": ranks[pos], "cost": value})
        assert sorted(table.to_pylist(), key=lambda r: (r["original"], r["r"])) == expected
        assert query.profile()["parquetColumnChunksRead"] == 2 * 6
        first = ranked.where(F.col("r") == 1).select("original", F.col("entry").getField("code").alias("cost"))
        assert sorted(first.collect(), key=lambda r: r["original"]) == [
            {"original": i, "cost": None} for i in range(24) if i % 5 < 2
        ]


@pytest.mark.parametrize("explicit", [False, True])
def test_inline_window_keeps_key_when_dropped_by_consumer(tmp_path: Path, explicit: bool) -> None:
    store = seed(tmp_path)
    with Session(batch_size=2) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        generator = F.inline_outer("items")
        if explicit:
            generator = generator.alias("q", "tags", "opt")
        order = Window.partitionBy("id").orderBy("q" if explicit else "code")
        ranked = source.select("id", generator, F.rank().over(order).alias("r"))
        query = ranked.where(F.col("r") > 1).select("id", "r")
        assert sorted(query.collect(), key=lambda r: r["id"]) == [
            {"id": i, "r": 2} for i in range(24) if i % 5 >= 2 and i % 2 for _ in range(2)
        ]
        assert query.profile()["parquetColumnChunksRead"] == 2 * 6


def test_ranked_array_expansion_revalidates_remote_pin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        metadata = publish(tmp_path, store)
        source = session.read.iceberg("test.ns.table")
        expanded = source.select(
            "id",
            F.posexplode_outer("items").alias("pos", "entry"),
            F.row_number().over(Window.partitionBy("id").orderBy("pos")).alias("n"),
        )
        query = expanded.where(F.col("n") == 1).select("id", "pos", F.col("entry").getField("price").alias("price"))
        store.s3_requests.clear()
        store.rest_requests.clear()
        query.explain()
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert not requests(store, ".avro") and not requests(store, ".parquet")
        store.s3_requests.clear()
        assert sorted(query.collect(), key=lambda r: r["id"]) == [
            {"id": 1, "pos": 0, "price": 42},
            {"id": 2, "pos": None, "price": None},
            {"id": 3, "pos": None, "price": None},
            {"id": 4, "pos": 0, "price": None},
        ]
        # Each action reauthorizes and verifies the pin once before reading data.
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert query.profile()["parquetColumnChunksRead"] == 4
        assert not store.rest_requests and clean(scratch)
        store.objects[metadata] += b" "
        store.s3_requests.clear()
        with pytest.raises(QueryError):
            query.toArrow()
        assert not requests(store, ".parquet") and clean(scratch)
