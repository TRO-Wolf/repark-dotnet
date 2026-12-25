"""Check per-plan metadata reads and per-action storage validation on an isolated S3 mock."""

from __future__ import annotations

from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _native_delete_fixture import descriptor
from native_test_helpers import clean, native_remote
from repark_dotnet import QueryError, Window
from repark_dotnet import functions as F
from test_nested_projection import NestedFixture, field

from tests.iceberg.test_native_iceberg_remote import _LOGICAL, _Mock


def publish(tmp_path: Path, store: _Mock) -> str:
    item = pa.struct([field("price", pa.int64(), 7), field("payload", pa.binary(), 8)])
    schema = pa.schema(
        [
            field("id", pa.int64(), 1),
            field("xs", pa.list_(field("element", pa.int64(), 3)), 2),
            field("cold", pa.binary(), 4),
            field("items", pa.list_(field("element", item, 6)), 5),
        ]
    )
    data = pa.Table.from_pylist(
        [
            {"id": 1, "xs": [7, 8], "cold": b"x", "items": [{"price": 42, "payload": b"wide"}, None]},
            {"id": 2, "xs": [], "cold": b"y", "items": []},
            {"id": 3, "xs": None, "cold": b"z", "items": None},
            {"id": 4, "xs": [None], "cold": None, "items": [{"price": None, "payload": b"other"}]},
        ],
        schema=schema,
    )
    table = NestedFixture(tmp_path / "source", schema)
    path = table.directory / "nested.parquet"
    pq.write_table(data, path, row_group_size=2)
    directory = "contracts/nested/"
    root = _LOGICAL + directory
    file = descriptor(path, len(data))
    file.file_path = root + path.name
    table.publish([file], logical_root=root.rstrip("/"))
    for p in table.directory.rglob("*"):
        if p.is_file():
            store.objects[directory + p.relative_to(table.directory).as_posix()] = p.read_bytes()
    store.metadata_relative = f"{directory}metadata/{table.counter}.metadata.json"
    return store.metadata_relative


def requests(store: _Mock, suffix: str) -> list[str]:
    return [method for method, path, _ in store.s3_requests if urlsplit(path).path.endswith(suffix)]


@pytest.mark.parametrize("implicit", [True, False])
def test_one_metadata_load_per_bind_and_fresh_execution_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, implicit: bool
) -> None:
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        metadata = publish(tmp_path, store)
        source = session.read.iceberg("test.ns.table")
        expansion = F.posexplode_outer("xs")
        query = source.select(
            "id",
            F.rank().over(Window.orderBy("id")).alias("r"),
            expansion if implicit else expansion.alias("pos", "col"),
        )
        store.s3_requests.clear()
        store.rest_requests.clear()
        query.explain()
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert not requests(store, ".avro") and not requests(store, ".parquet")
        for _ in range(2):
            store.s3_requests.clear()
            actual = query.toArrow()
            actual.validate(full=True)
            assert actual.to_pydict() == {
                "id": [1, 1, 2, 3, 4],
                "r": [1, 1, 3, 4, 5],
                "pos": [0, 1, None, None, 0],
                "col": [7, 8, None, None, None],
            }
            # Each action reauthorizes and verifies the pin once before reading data.
            assert requests(store, metadata) == ["HEAD", "GET"]
            assert requests(store, ".parquet") and clean(scratch)
        assert not store.rest_requests

        # The same relation must fail closed when the pinned object changes.
        store.s3_requests.clear()
        store.objects[metadata] += b" "
        with pytest.raises(QueryError, match="metadata changed"):
            query.toArrow()
        assert not requests(store, ".parquet") and clean(scratch)


def test_remote_alias_and_expansion_share_one_pinned_revision(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        metadata = publish(tmp_path, store)
        source = session.read.iceberg("test.ns.table")
        baskets = source.select("id", F.col("items").alias("basket"))
        entries = baskets.select("id", F.posexplode_outer("basket").alias("pos", "item"))
        query = entries.select("id", "pos", F.col("item").getField("price").alias("price"))
        store.s3_requests.clear()
        store.rest_requests.clear()
        query.explain()
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert not requests(store, ".avro") and not requests(store, ".parquet")
        store.s3_requests.clear()
        assert query.toArrow().to_pydict() == {
            "id": [1, 1, 2, 3, 4],
            "pos": [0, 1, None, None, 0],
            "price": [42, None, None, None, None],
        }
        # Each action reauthorizes and verifies the pin once before reading data.
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert query.profile()["parquetColumnChunksRead"] == 4
        assert not store.rest_requests and clean(scratch)
        store.deny_s3 = True
        with pytest.raises(QueryError):
            query.toArrow()
        assert clean(scratch)


def test_inline_projection_checks_remote_pin_before_reading_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        metadata = publish(tmp_path, store)
        source = session.read.iceberg("test.ns.table")
        entries = source.select("id", F.inline_outer("items").alias("cost", "unused"))
        query = entries.select("id", "cost")
        store.s3_requests.clear()
        store.rest_requests.clear()
        query.explain()
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert not requests(store, ".parquet") and not requests(store, ".avro")
        store.s3_requests.clear()
        assert query.toArrow().to_pydict() == {"id": [1, 1, 2, 3, 4], "cost": [42, None, None, None, None]}
        # Each action reauthorizes and verifies the pin once before reading data.
        assert requests(store, metadata) == ["HEAD", "GET"]
        assert query.profile()["parquetColumnChunksRead"] == 4
        assert not store.rest_requests and clean(scratch)
        store.objects[metadata] += b" "
        store.s3_requests.clear()
        with pytest.raises(QueryError, match="metadata changed"):
            query.toArrow()
        assert not requests(store, ".parquet") and clean(scratch)
