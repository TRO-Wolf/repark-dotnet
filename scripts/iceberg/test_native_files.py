"""Native lease ownership, shared delete identities and fail-closed remote policies."""

from __future__ import annotations

from pathlib import Path

import pytest
from native_test_helpers import clean, native_remote
from repark_dotnet import QueryError
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.iceberg._remote import local_storage, s3_storage


def test_pins_shared_delete_once_and_keeps_until_close(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The .NET remote iterator test checks that leases remain live until the reader closes.
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        frame = session.table("test.ns.table")
        with frame.iter_batches() as batches:
            assert sum(batch.num_rows for batch in batches) == 6
        for name in ("equality", "position"):
            assert (
                sum(
                    command == "HEAD" and target.endswith(f"delete/{name}.parquet")
                    for command, target, _ in store.s3_requests
                )
                == 1
            )
        assert clean(scratch)
    assert clean(scratch)


@pytest.mark.parametrize("fault", ["Body", "ContentLength", "ETag"])
def test_rejects_truncation_and_mutation_and_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    with native_remote(tmp_path, monkeypatch, ranges=True) as (session, store, scratch):
        store.range_fault = fault
        frame = session.read.iceberg("test.ns.table", reader="native", columns=["id"])
        original = dict(session._sources)
        with pytest.raises(QueryError):
            frame.toArrow()
        assert session._sources == original and clean(scratch)


def test_preflight_requires_prefix_and_complete_budget(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with native_remote(tmp_path, monkeypatch) as (session, store, scratch):
        frame = session.table("test.ns.table")
        for grants in (None, [], ["s3://fixture-bucket/"]):
            frame._plan["remote"]["storage"]["allowedLocations"] = grants
            before = len(store.s3_requests)
            with pytest.raises(QueryError):
                frame.toArrow()
            assert len(store.s3_requests) == before and clean(scratch)
    with native_remote(tmp_path, monkeypatch, cap=1000) as (session, store, scratch):
        frame = session.table("test.ns.table")
        with pytest.raises(QueryError, match="scratch quota"):
            frame.toArrow()
        assert clean(scratch)


@pytest.mark.parametrize("unsafe", ["insecure-uri", "local-storage", "missing-warehouse", "inline-credential"])
def test_rest_writer_rejects_unsafe_settings_before_network(tmp_path: Path, unsafe: str) -> None:
    uri = "http://example.invalid/" if unsafe == "insecure-uri" else "https://catalog.example/"
    storage = s3_storage(
        endpoint="https://s3.example/",
        region="us-east-1",
        allowed_locations=["s3://fixture-bucket/warehouse/"],
        scratch_directory=tmp_path,
    )
    if unsafe == "local-storage":
        storage = local_storage(tmp_path)
    if unsafe == "inline-credential":
        storage["secretAccessKey"] = "injected-plaintext"
    with pytest.raises((ValueError, PermissionError)):
        NativeCatalog.rest(
            uri,
            warehouse=None if unsafe == "missing-warehouse" else "warehouse",
            storage=storage,
            write_namespaces=["lab"],
        )
