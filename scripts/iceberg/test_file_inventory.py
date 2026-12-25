"""Inventory fixtures exercise paths and manifests without creating physical Parquet data."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest
from _native_delete_fixture import NativeDeleteFixture, NativeFile
from qualify_inventory import generated_inventory, inventory_summary
from repark_dotnet import QueryError
from repark_dotnet.iceberg import IcebergFileInfo

_NAME = "test.events"


def _fixture(root: Path) -> NativeDeleteFixture:
    return NativeDeleteFixture(root, "test", "events", pa.schema([("id", pa.int64())]))


def test_paginated_inventory_exceeds_legacy_response_limit_and_includes_deletes(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    prefix = fixture.directory.joinpath(*(["p" * 150] * 5))
    data = [NativeFile((prefix / f"data-{i}.parquet").as_uri(), i + 1, 4096) for i in range(4096)]
    position = NativeFile((prefix / "position.parquet").as_uri(), 2, 1024, content=1)
    equality = NativeFile((prefix / "equality.parquet").as_uri(), 3, 2048, content=2, equality_ids=[1])
    fixture.publish(data, [position, equality])
    assert sum(256 + 6 * len(file.file_path) for file in data) > 16 << 20
    catalog = fixture.catalog
    with catalog.file_pages(_NAME, page_size=137) as pages:
        assert (pages.table_uuid, pages.snapshot_id) == (fixture.uuid, fixture.counter)
        collected: list[IcebergFileInfo] = []
        for page in pages:
            assert 0 < len(page) <= 137
            collected.extend(page)
    assert [item["file_path"] for item in collected[:-2]] == [item.file_path for item in data]
    assert {item["content"] for item in collected[-2:]} == {1, 2}
    assert tuple(collected) == catalog.files(_NAME)
    with pytest.raises(QueryError, match="response limit"):
        catalog._inspect(_NAME, "files")


def test_late_duplicate_is_reported_after_complete_pages(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    data = [NativeFile((fixture.directory / f"data-{i}.parquet").as_uri(), 1, 4096) for i in range(9)]
    fixture.publish([*data, data[0]])
    with fixture.catalog.file_pages(_NAME, page_size=2) as pages:
        assert len(next(pages)) == 2
        with pytest.raises(QueryError, match="Duplicate"):
            list(pages)
    with pytest.raises(QueryError, match="Duplicate"):
        fixture.catalog.files(_NAME)


def test_inventory_qualification_checks_baseline_and_omits_paths(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    data = [NativeFile((fixture.directory / f"part-{i}.parquet").as_uri(), 8, 512) for i in range(3)]
    position = NativeFile((fixture.directory / "positions.parquet").as_uri(), 2, 128, content=1)
    fixture.publish(data, [position])
    proof = fixture.catalog.snapshot_proof(_NAME, snapshot_id=fixture.counter)

    def run(size: int, rows: int = 24, digest: str = proof["manifest_list_sha256"]) -> dict[str, object]:
        return inventory_summary(
            fixture.catalog,
            _NAME,
            snapshot_id=fixture.counter,
            table_uuid=fixture.uuid,
            manifest_sha256=digest,
            data_files=3,
            data_records=rows,
            delete_files=1,
            page_size=size,
        )

    report = run(2)
    assert report["pages"] == 2 and report["position_delete_files"] == 1
    assert report["inventory_sha256"] == run(1)["inventory_sha256"]
    assert str(tmp_path) not in str(report)
    with pytest.raises(ValueError, match="baseline"):
        run(2, rows=22)
    with pytest.raises(ValueError, match="identity"):
        run(2, digest="0" * 64)


def test_generated_inventory_uses_only_local_files(tmp_path: Path) -> None:
    report = generated_inventory(tmp_path / "catalog")
    assert report["pages"] == 2
    assert report["data_files"] == 3
    assert report["data_records_before_deletes"] == 24
    assert report["position_delete_files"] == report["equality_delete_files"] == 0
    assert str(tmp_path) not in str(report)
