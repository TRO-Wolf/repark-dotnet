"""Verify that the native host checks catalog, manifest and object locations before opening them."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import pyarrow as pa
import pytest
from _native_delete_fixture import NativeDeleteFixture, descriptor
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import NativeCatalog, s3_storage

_SCHEMA = pa.schema([("id", pa.int64())])
_NAME = "test.orders"


@pytest.fixture
def warehouse(tmp_path: Path) -> tuple[NativeCatalog, Path]:
    catalog = NativeCatalog.local(tmp_path / "catalog", write_namespaces=["test", "external"])
    catalog.create_namespace("test")
    with Session() as session:
        session.register_catalog("lab", catalog)
        session.createDataFrame([(1,)], _SCHEMA).write.iceberg(
            "lab.test.orders", mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db:
        location = db.execute("SELECT metadata_location FROM iceberg_tables").fetchone()[0]
    return catalog, Path(unquote(urlsplit(location).path))


def _redirect(catalog: NativeCatalog, uri: str) -> None:
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db, db:
        db.execute("UPDATE iceberg_tables SET metadata_location = ?", (uri,))


@pytest.mark.parametrize("through_symlink", [False, True])
def test_rejects_untrusted_sql_metadata_before_fileio(
    warehouse: tuple[NativeCatalog, Path], tmp_path: Path, through_symlink: bool
) -> None:
    catalog, _ = warehouse
    outside = tmp_path / "outside.metadata.json"
    outside.write_text("invalid metadata would fail parsing if opened")
    location = outside
    if through_symlink:
        location = catalog.root / "warehouse" / "escape.metadata.json"
        location.symlink_to(outside)
    _redirect(catalog, location.as_uri())
    with pytest.raises(QueryError, match="outside the configured warehouse|Links are forbidden"):
        catalog.inspect(_NAME)


@pytest.mark.parametrize(
    "key", ["location", "write.data.path", "write.metadata.path", "py-io-impl", "file-io-impl", "s3.endpoint"]
)
def test_rejects_metadata_redirection(warehouse: tuple[NativeCatalog, Path], tmp_path: Path, key: str) -> None:
    catalog, path = warehouse
    metadata = json.loads(path.read_text())
    target = metadata if key == "location" else metadata["properties"]
    target[key] = (tmp_path / "outside").as_uri()
    path.write_text(json.dumps(metadata))
    with pytest.raises(QueryError, match="outside the configured warehouse|storage backend settings|Remote storage"):
        catalog.inspect(_NAME)


def test_rejects_external_data_file_before_parquet_access(tmp_path: Path) -> None:
    fixture = NativeDeleteFixture(tmp_path / "catalog", "test", "orders", _SCHEMA)
    outside = tmp_path / "outside.parquet"
    outside.write_bytes(b"invalid Parquet would fail footer validation if opened")
    fixture.publish([descriptor(outside, 1)])
    with Session() as session:
        session.register_catalog("lab", fixture.catalog)
        with pytest.raises(QueryError, match="outside the configured warehouse"):
            session.read.iceberg("lab.test.orders").toArrow()


def test_rejects_external_manifest_list_before_fileio(warehouse: tuple[NativeCatalog, Path], tmp_path: Path) -> None:
    catalog, path = warehouse
    metadata = json.loads(path.read_text())
    metadata["snapshots"][0]["manifest-list"] = (tmp_path / "absent.avro").as_uri()
    path.write_text(json.dumps(metadata))
    with pytest.raises(QueryError, match="outside the configured warehouse"):
        catalog.files(_NAME)


def test_creation_validates_namespace_and_default_child_paths(
    warehouse: tuple[NativeCatalog, Path], tmp_path: Path
) -> None:
    catalog, _ = warehouse
    outside = tmp_path / "outside"
    catalog.create_namespace("external")
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db, db:
        db.execute(
            "INSERT INTO iceberg_namespace_properties VALUES ('repark','external','location',?)", (outside.as_uri(),)
        )
    with pytest.raises(QueryError, match="outside the configured warehouse"):
        catalog.create_table("external.orders", schema=_SCHEMA)
    (catalog.root / "warehouse" / "external").symlink_to(outside, target_is_directory=True)
    with closing(sqlite3.connect(catalog.root / "catalog.db")) as db, db:
        db.execute("DELETE FROM iceberg_namespace_properties WHERE property_key='location'")
    with pytest.raises(QueryError, match="Links are forbidden"):
        catalog.create_table("external.orders", schema=_SCHEMA)
    assert not outside.exists() and not catalog.table_exists("external.orders")


def test_file_uri_with_one_slash_loads_metadata(warehouse: tuple[NativeCatalog, Path]) -> None:
    catalog, path = warehouse
    expected = catalog.inspect(_NAME)
    _redirect(catalog, path.as_uri().replace("file:///", "file:/"))
    assert catalog.inspect(_NAME) == expected


def test_remote_allowlist_checks_transport_and_path_segments_before_io(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    endpoint = "http://127.0.0.1:1"
    monkeypatch.setenv("REPARK_ICEBERG_REST_ORIGIN", endpoint)
    monkeypatch.setenv("REPARK_ICEBERG_S3_ORIGIN", endpoint)
    monkeypatch.setenv("REPARK_ICEBERG_S3_ALLOWED_LOCATIONS", '["s3://market/warehouse/"]')
    monkeypatch.setenv("REPARK_ICEBERG_SCRATCH_ROOT", str(tmp_path))
    for grant in (
        "s3://market/warehouse-copy/",
        "s3://elsewhere/warehouse/",
        "/etc/passwd/",
        "s3://market/warehouse/%2e%2e/outside/",
        "s3://market/warehouse/a%2fb/",
        "s3://market/warehouse/a?token=secret/",
    ):
        with pytest.raises((ValueError, QueryError), match="prefix|grants"):
            storage = s3_storage(
                endpoint=endpoint, region="us-east-1", allowed_locations=[grant], scratch_directory=tmp_path
            )
            NativeCatalog.rest(endpoint, storage=storage).inspect(_NAME)
    assert not list(tmp_path.iterdir())
