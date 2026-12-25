"""Check sort-key retention and nested field selection on evolved and remote Iceberg scans."""

from __future__ import annotations

from pathlib import Path

import pytest
from native_test_helpers import clean, native_remote
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from test_collection_projection import TABLE, seed
from test_remote_nested_binding import publish, requests


@pytest.mark.parametrize("readers", [1, 4])
def test_sort_retains_dropped_key_and_orders_evolved_lookup(tmp_path: Path, readers: int) -> None:
    store = seed(tmp_path)
    with Session(batch_size=3, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        ordered = source.orderBy(F.col("id").desc())
        query = ordered.select(F.col("lookup")["a"].getField("name").alias("label"))
        result = query.toArrow()
        result.validate(full=True)
        assert result.to_pydict() == {"label": [str(i) if i % 5 >= 2 else None for i in reversed(range(24))]}
        # The ID, map key and renamed value are required. Skip the repeated scores.
        assert query.profile()["parquetColumnChunksRead"] == 3 * 6
        with pytest.raises(QueryError, match="Unknown"):
            source.orderBy("missing").select(F.col("lookup")["a"].getField("name")).toArrow()


@pytest.mark.parametrize("readers", [1, 4])
def test_ordered_alias_filter_and_aggregate_keep_required_children(tmp_path: Path, readers: int) -> None:
    store = seed(tmp_path)
    with Session(batch_size=2, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        aliases = source.select("id", F.col("items").alias("basket"))
        ordered = aliases.orderBy(F.col("id").desc()).where(F.col("id") >= 4)
        cost = F.get("basket", 0).getField("code")
        query = ordered.agg(F.sum(cost).alias("total"))
        assert query.collect() == [{"total": sum(i for i in range(4, 24) if i % 5 >= 2 and i % 2 == 0)}]
        assert query.profile()["parquetColumnChunksRead"] == 2 * 6
        whole = ordered.select("basket", cost.alias("cost"))
        assert whole.profile()["parquetColumnChunksRead"] == 3 * 6
        # Alias resolution happens in the original scope even if the alias is discarded later.
        with pytest.raises(QueryError, match="Unknown"):
            source.select("id", "items", F.col("unknown").alias("unused")).orderBy("id").select(
                F.get("items", 0).getField("code")
            ).toArrow()


def test_ordered_remote_projection_rechecks_snapshot_before_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        metadata = publish(tmp_path, store)
        source = session.read.iceberg("test.ns.table")
        ordered = source.select("id", F.col("items").alias("basket")).orderBy(F.col("id").desc())
        query = ordered.select(F.get("basket", 0).getField("price").alias("price"))
        store.s3_requests.clear()
        store.rest_requests.clear()
        query.explain()
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert not requests(store, ".avro") and not requests(store, ".parquet")
        store.s3_requests.clear()
        assert query.toArrow().to_pydict() == {"price": [None, None, None, 42]}
        # Each action reauthorizes and verifies the pin once before reading data.
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert query.profile()["parquetColumnChunksRead"] == 4
        assert not store.rest_requests and clean(scratch)
        store.objects[metadata] += b" "
        store.s3_requests.clear()
        with pytest.raises(QueryError):
            query.toArrow()
        assert not requests(store, ".parquet") and clean(scratch)
