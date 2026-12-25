"""Exercise the native v2 planner and delete reader using explicit local wire fixtures."""

from __future__ import annotations

import struct
from collections.abc import Iterator, Sequence
from dataclasses import replace
from pathlib import Path
from typing import TypedDict
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _native_delete_fixture import NativeDeleteFixture, NativeFile, descriptor
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.dataframe import DataFrame

NAME = "lab.test.events"
_PositionFixture = tuple[NativeDeleteFixture, list[NativeFile], Path, dict[str, set[NativeFile]]]


class _QueryLimits(TypedDict, total=False):
    max_state_rows: int
    max_memory_bytes: int


@pytest.fixture
def position_fixture(tmp_path: Path) -> Iterator[_PositionFixture]:
    schema = pa.schema([("id", pa.int64()), ("label", pa.string()), ("region", pa.string())])
    store = NativeDeleteFixture(tmp_path, "test", "events", schema)
    files = []
    for start in (0, 12):
        table = pa.Table.from_pylist(
            [{"id": i, "label": str(i), "region": "eu"} for i in range(start, start + 12)], schema=schema
        )
        file = store.data(f"data-{start}.parquet", table, row_group_size=4)
        file.lower_bounds = {1: struct.pack("<q", start)}
        file.upper_bounds = {1: struct.pack("<q", start + 11)}
        files.append(file)
    assert all(pq.ParquetFile(file.file_path).num_row_groups == 3 for file in files)
    directory = store.directory / "deletes"
    directory.mkdir()
    planned: dict[str, set[NativeFile]] = {file.file_path: set() for file in files}
    store.publish(files)
    yield store, files, directory, planned


def write_delete(
    path: Path,
    rows: Sequence[tuple[str, int]],
    *,
    path_id: int = 2147483546,
    reverse_columns: bool = False,
    spec_id: int = 0,
    partition: dict[int, object] | None = None,
) -> NativeFile:
    schema = [
        pa.field("file_path", pa.string(), nullable=False, metadata={"PARQUET:field_id": str(path_id)}),
        pa.field("pos", pa.int64(), nullable=False, metadata={"PARQUET:field_id": "2147483545"}),
    ]
    pq.write_table(
        pa.Table.from_pylist(
            [{"file_path": target, "pos": pos} for target, pos in sorted(rows)],
            schema=pa.schema(schema[::-1] if reverse_columns else schema),
        ),
        path,
        row_group_size=2,
    )
    file = descriptor(path, len(rows), content=1)
    file.spec_id, file.partition = spec_id, partition or {}
    return file


@pytest.mark.parametrize("batch_size", [1, 3])
def test_position_deletes_across_pruned_groups_and_files(position_fixture: _PositionFixture, batch_size: int) -> None:
    store, (first, second), directory, planned = position_fixture
    same_basename = f"{directory.as_uri()}/{Path(first.file_path).name}"
    rows = [(first.file_path, pos) for pos in (1, 4, 7, 7, 9)]
    rows += [(second.file_path, pos) for pos in (0, 5, 11)] + [(same_basename, 6)]
    delete = write_delete(directory / "shared.parquet", rows, reverse_columns=True)
    for deletes in planned.values():
        deletes.add(delete)
    store.publish([first, second], {delete})
    with Session(batch_size=batch_size) as session:
        session.register_catalog("lab", store.catalog)
        all_rows = session.read.iceberg(NAME, reader="native")
        assert all_rows.count() == 17
        assert all_rows.limit(1).count() == 1
        native = session.read.iceberg(NAME, reader="native", columns=["label"], predicate=F.col("id") >= 4)
        reference = session.read.iceberg(NAME, reader="arrow", columns=["label"], predicate=F.col("id") >= 4)
        expected = sorted(str(i) for i in range(4, 24) if i not in (4, 7, 9, 12, 17, 23))
        assert sorted(row["label"] for row in native.collect()) == expected
        assert sorted(row["label"] for row in reference.collect()) == expected
        profile = native.profile()
        assert profile["parquetRowGroupsRead"] == 5 and profile["parquetRowGroupsSkipped"] == 1
        assert profile["peakMemoryBytes"] > 0 and profile["currentMemoryBytes"] == 0


@pytest.mark.parametrize(
    "kind,message",
    [
        ("field_id", "field ID"),
        ("bounds", "outside its data file"),
        ("negative", "path or position"),
        ("missing", "does not exist|No such file|Failed to open|Could not find file"),
    ],
)
def test_required_delete_fails_before_limit_emits_rows(
    position_fixture: _PositionFixture, kind: str, message: str
) -> None:
    store, (first, second), directory, _ = position_fixture
    path = directory / "invalid.parquet"
    rows = [(second.file_path, {"bounds": 12, "negative": -1}.get(kind, 4))]
    delete = write_delete(path, rows, path_id=98 if kind == "field_id" else 2147483546)
    store.publish([first, second], {delete})
    with Session() as session:
        session.register_catalog("lab", store.catalog)
        limited = session.read.iceberg(NAME, reader="native").limit(0)
        if kind == "missing":
            path.unlink()
        with pytest.raises(QueryError, match=message):
            limited.collect()


@pytest.mark.parametrize("options", [{"max_memory_bytes": 256}])
def test_position_delete_index_uses_query_limits(position_fixture: _PositionFixture, options: _QueryLimits) -> None:
    store, (first, second), directory, _ = position_fixture
    delete = write_delete(directory / "positions.parquet", [(first.file_path, 0), (first.file_path, 1)])
    store.publish([first, second], {delete})
    with Session(**options) as session:
        session.register_catalog("lab", store.catalog)
        with pytest.raises(QueryError) as failure:
            session.read.iceberg(NAME, reader="native").count()
        assert failure.value.code == "resource_limit"


def test_position_bitmaps_are_charged_to_memory_not_state_rows(position_fixture: _PositionFixture) -> None:
    # Compressed position bitmaps reserve exact bytes from max_memory_bytes.
    # Only equality delete keys count against max_state_rows.
    store, (first, second), directory, _ = position_fixture
    delete = write_delete(directory / "positions.parquet", [(first.file_path, 0), (first.file_path, 1)])
    store.publish([first, second], {delete})
    with Session() as session:
        session.register_catalog("lab", store.catalog)
        expected = session.read.iceberg(NAME, reader="native").count()
    with Session(max_state_rows=1) as session:
        session.register_catalog("lab", store.catalog)
        assert session.read.iceberg(NAME, reader="native").count() == expected


def test_metadata_count_applies_position_bitmap(position_fixture: _PositionFixture) -> None:
    store, (first, _), directory, _ = position_fixture
    delete = write_delete(directory / "positions.parquet", [(first.file_path, 1), (first.file_path, 7)])
    store.publish([first], {delete})
    with Session(batch_size=1) as session:
        session.register_catalog("lab", store.catalog)
        plan = session.read.iceberg(NAME, reader="native")._plan
        while plan["op"] == "project":
            plan = plan["input"]
        count = DataFrame(session, plan).agg(F.count().alias("n"))
        assert count.collect() == [{"n": 10}]
        assert count.profile()["parquetColumnChunksRead"] == 0


def test_position_deletes_respect_scope_and_location_policy(position_fixture: _PositionFixture, tmp_path: Path) -> None:
    store, files, directory, _ = position_fixture
    store.add_region_spec(3)
    partitioned = [replace(file, spec_id=1, partition={1000: "eu"}) for file in files]
    first = partitioned[0]
    wrong_spec = write_delete(directory / "different-spec.parquet", [(first.file_path, 0)], spec_id=0)
    wrong_partition = write_delete(
        directory / "different-partition.parquet", [(first.file_path, 1)], spec_id=1, partition={1000: "us"}
    )
    store.publish(partitioned, {wrong_spec, wrong_partition})
    with Session() as session:
        session.register_catalog("lab", store.catalog)
        assert session.read.iceberg(NAME, reader="native").count() == 24
        outside = write_delete(tmp_path / "outside.parquet", [(first.file_path, 2)], spec_id=1, partition={1000: "eu"})
        store.publish(partitioned, {wrong_spec, wrong_partition, outside})
        with pytest.raises(QueryError, match="outside the configured warehouse"):
            session.read.iceberg(NAME, reader="native").count()


def test_large_utf8_and_required_physical_field(position_fixture: _PositionFixture) -> None:
    store, (first, _), directory, _ = position_fixture
    data = pq.read_table(Path(unquote(urlsplit(first.file_path).path)))
    schema = pa.schema(
        [
            data.schema.field("id"),
            pa.field("label", pa.large_string(), nullable=False, metadata=data.schema.field("label").metadata),
            data.schema.field("region"),
        ]
    )
    replacement = directory / "large-string.parquet"
    pq.write_table(data.cast(schema), replacement, row_group_size=4)
    file = replace(first, file_path=replacement.as_uri(), file_size_in_bytes=replacement.stat().st_size)
    delete = write_delete(directory / "large-string-delete.parquet", [(file.file_path, 7)])
    store.publish([file], {delete})
    with Session(batch_size=2) as session:
        session.register_catalog("lab", store.catalog)
        actual = session.read.iceberg(NAME, reader="native", columns=["label"]).toArrow()
        assert actual.schema == pa.schema([("label", pa.string())])
        assert actual.column("label").to_pylist() == [str(i) for i in range(12) if i != 7]
