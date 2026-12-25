"""Native-only loopback fixture helpers shared by migrated interoperability checks."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from repark_dotnet import Session
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.iceberg._remote import s3_storage

from tests.iceberg.test_native_iceberg_remote import (
    _LOGICAL,
    _REST_TOKEN,
    _SECRET,
    _SESSION_TOKEN,
    _STORAGE,
    _Mock,
    _servers,
)


@contextmanager
def native_remote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, ranges: bool = False, cap: int = 150_000
) -> Iterator[tuple[Session, _Mock, Path]]:
    with _servers() as store:
        if ranges:
            store.metadata_relative = "contracts/ranges/v2.metadata.json"
        scratch = tmp_path / "native-scratch"
        for key, value in {
            "REPARK_ICEBERG_REST_ORIGIN": store.rest_uri,
            "REPARK_ICEBERG_REST_TOKEN": _REST_TOKEN,
            "REPARK_ICEBERG_S3_ORIGIN": store.s3_uri,
            "REPARK_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([_STORAGE]),
            "REPARK_ICEBERG_SCRATCH_ROOT": str(tmp_path),
            "REPARK_ICEBERG_SCRATCH_MAX_BYTES": str(8 << 20),
            "AWS_ACCESS_KEY_ID": "FIXTUREACCESS",
            "AWS_SECRET_ACCESS_KEY": _SECRET,
            "AWS_SESSION_TOKEN": _SESSION_TOKEN,
        }.items():
            monkeypatch.setenv(key, value)
        monkeypatch.delenv("AWS_CREDENTIAL_EXPIRATION", raising=False)
        storage = s3_storage(
            endpoint=store.s3_uri,
            region="us-east-1",
            allowed_locations=[_STORAGE],
            scratch_directory=scratch,
            logical_prefix=_LOGICAL,
            storage_prefix=_STORAGE,
            max_scratch_bytes=cap,
            max_staged_object_bytes=8 << 20,
            max_range_bytes=1 << 20,
        )
        with Session(batch_size=256) as session:
            session.register_catalog("test", NativeCatalog.rest(store.rest_uri, storage=storage))
            yield session, store, scratch


def data_ranges(store: _Mock) -> list[tuple[int, int]]:
    result = []
    for method, target, headers in store.s3_requests:
        if method == "GET" and "contracts/ranges/data.parquet" in target:
            first, last = map(int, headers["Range"][6:].split("-"))
            result.append((first, last + 1))
    return result


def clean(scratch: Path) -> bool:
    return not scratch.exists() or not list(scratch.iterdir())
