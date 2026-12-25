"""Native projected S3 transfers over independent Java Parquet and loopback HTTP."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path
from typing import Literal

import pytest
from native_test_helpers import clean, data_ranges, native_remote
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F

from tests.iceberg.test_native_iceberg_remote import _Mock

_RangeFault = Literal["Body", "ETag", "VersionId", "ContentRange", "ContentLength"]


@pytest.fixture
def remote(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Session, _Mock, Path]]:
    with native_remote(tmp_path, monkeypatch, ranges=True) as fixture:
        yield fixture


@pytest.mark.parametrize(
    "pred",
    [
        F.col("id") >= 7168,
        F.col("day") >= date(2020, 1, 1) + timedelta(days=7168),
        (F.col("id") >= 7168) & (F.col("id") < 9999),
    ],
)
def test_sparse_transfer_and_residual_filters(remote: tuple[Session, _Mock, Path], pred: F.Column) -> None:
    session, store, scratch = remote
    frame = session.read.iceberg(
        "test.ns.table", columns=["value"], reader="native", predicate=pred, max_stage_bytes=150_000
    )
    assert frame.toArrow().to_pydict() == {"value": [str(i) for i in range(7168, 8192)]}
    assert frame.count() == 1024
    before = len(data_ranges(store))
    profile = frame.profile()
    transfers = data_ranges(store)[before:]
    assert profile["parquetRowGroupsSkipped"] == 7 and profile["parquetColumnChunksRead"] == 2
    assert profile["s3FetchedBytes"] == sum(end - start for start, end in transfers) < 150_000
    assert profile["s3ObjectBytes"] == len(store.objects["contracts/ranges/data.parquet"])
    assert profile["s3GetRequests"] == len(transfers)
    assert clean(scratch)
    node = frame._plan
    while node["op"] != "filter":
        node = node["input"]
    node["predicate"] = (
        (F.col("id") >= 0)._expr if "id" in str(pred._expr) else (F.col("day") >= date(2020, 1, 1))._expr
    )
    with pytest.raises(QueryError, match="max_stage_bytes|scratch quota"):
        frame.toArrow()
    assert clean(scratch)


def test_projection_without_filter_omits_wide_column(remote: tuple[Session, _Mock, Path]) -> None:
    session, store, scratch = remote
    frame = session.read.iceberg("test.ns.table", reader="native", columns=["id"])
    assert frame.toArrow()["id"].to_pylist() == list(range(8192))
    assert (
        sum(end - start for start, end in data_ranges(store))
        < len(store.objects["contracts/ranges/data.parquet"]) // 10
    )
    assert clean(scratch)


@pytest.mark.parametrize("error", ["Body", "ETag", "VersionId", "ContentRange", "ContentLength"])
def test_identity_or_length_failure_rolls_back(remote: tuple[Session, _Mock, Path], error: _RangeFault) -> None:
    session, store, scratch = remote
    store.range_fault = error
    frame = session.read.iceberg("test.ns.table", reader="native", columns=["id"])
    original = dict(session._sources)
    with pytest.raises(QueryError):
        frame.toArrow()
    assert session._sources == original and clean(scratch)


def test_underbudget_stops_after_footer(remote: tuple[Session, _Mock, Path]) -> None:
    session, store, scratch = remote
    frame = session.read.iceberg("test.ns.table", reader="native", columns=["id"], max_stage_bytes=70_000)
    with pytest.raises(QueryError, match="max_stage_bytes|scratch quota"):
        frame.toArrow()
    assert len(data_ranges(store)) == 1 and clean(scratch)
