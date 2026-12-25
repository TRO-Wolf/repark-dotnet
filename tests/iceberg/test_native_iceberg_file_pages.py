"""The published Python catalog streams one Arrow batch per file page."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, _transport
from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession

_NAME = "sales.orders"
_TABLE = "shop." + _NAME


def _catalog(root: Path) -> Catalog:
    catalog = Catalog.local(root, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    return catalog


def test_inventory_is_pinned_at_open_across_append_and_historical_reads(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("shop", catalog)
        spark.range(7).writeTo(_TABLE).partitionedBy("id").create()
        head = catalog.inspect(_NAME)
        snapshot = head["snapshot_id"]
        assert snapshot is not None
        initial = catalog.files(_NAME)
        with catalog.file_pages(_NAME, page_size=2) as pages:
            assert (pages.table_uuid, pages.snapshot_id) == (head["uuid"], snapshot)
            assert len(bytes.fromhex(pages.metadata_sha256)) == 32
            spark.range(7, 9).writeTo(_TABLE).append()
            first = next(pages)
            assert first == initial[:2]
            spark.range(9, 10).writeTo(_TABLE).append()
            remaining = list(pages)
            assert [len(page) for page in remaining] == [2, 2, 1]
            assert first + tuple(item for page in remaining for item in page) == initial
        assert list(pages) == []
        assert catalog.files(_NAME, snapshot_id=snapshot) == initial
        assert len(catalog.files(_NAME)) == 10
        with catalog.file_pages(_NAME, snapshot_id=snapshot, page_size=1) as historical:
            assert historical.snapshot_id == snapshot
            assert next(historical) == initial[:1]
        historical.close()
        assert list(historical) == []


def test_empty_table_has_identity_and_zero_pages(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    receipt = catalog.create_table(_NAME, schema=pa.schema([("id", pa.int64())]))
    with catalog.file_pages(_NAME) as pages:
        assert pages.table_uuid == receipt.table_uuid
        assert pages.snapshot_id is None
        assert list(pages) == []
    assert catalog.files(_NAME) == ()
    with pytest.raises(QueryError):
        catalog.file_pages(_NAME, snapshot_id=10)


def test_file_page_limits_fail_before_open_and_oversize_item_fails_on_read(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    for invalid in (0, 65_537, True):
        with pytest.raises(ValueError, match="page_size"):
            catalog.file_pages("not.a.table", page_size=invalid)
    for invalid in (-1, 255, (16 << 20) + 1, False):
        with pytest.raises(ValueError, match="max_page_bytes"):
            catalog.file_pages("not.a.table", max_page_bytes=invalid)
    with pytest.raises(ValueError, match="positive"):
        catalog.file_pages(_NAME, snapshot_id=0)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("shop", catalog)
        spark.range(3).writeTo(_TABLE).partitionedBy("id").create()
    with pytest.raises(QueryError):
        with catalog.file_pages(_NAME, max_page_bytes=256) as pages:
            list(pages)
    files = catalog.files(_NAME)
    budget = max(256 + 6 * (len(item["file_path"]) + len(item["file_format"])) for item in files)
    with catalog.file_pages(_NAME, page_size=100, max_page_bytes=budget) as pages:
        assert [len(page) for page in pages] == [1, 1, 1]


def test_inventory_validates_host_identity_and_closes_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from repark_dotnet.iceberg import _file_pages

    class WrongSnapshot:
        query_id = str(uuid4())
        closed = False
        schema = _file_pages._SCHEMA.with_metadata(
            {"iceberg.table_uuid": str(uuid4()), "iceberg.snapshot_id": "13", "iceberg.metadata_sha256": "a" * 64}
        )

        def close(self) -> None:
            self.closed = True

    response = WrongSnapshot()

    def open_stream(request: dict[str, Any]) -> WrongSnapshot:
        assert request["action"] == "icebergFilePages"
        return response

    monkeypatch.setattr(_transport, "BatchStream", open_stream)
    with pytest.raises(QueryError, match="inventory header"):
        Catalog.local("/unused").file_pages(_NAME, snapshot_id=12)
    assert response.closed
