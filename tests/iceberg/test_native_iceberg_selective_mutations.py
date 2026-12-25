"""Local predicate mutations retain immutable files proven outside their scope."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Literal
from uuid import uuid4

import pytest
from repark_dotnet import QueryError
from repark_dotnet.iceberg import IcebergConflict, NativeCatalog, WriteReceipt
from repark_dotnet.iceberg._types import IcebergFileInfo
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql.dataframe import DataFrame

_TABLE = "lab.sales.orders"
_NAME = "sales.orders"
_DDL = "id BIGINT, value STRING"
_Row = tuple[int | None, str]
_Files = dict[str, IcebergFileInfo]
_Mode = Literal["column", "string", "delete"]
_LOW: list[_Row] = [(1, "low"), (1, "low"), (None, "unknown-low"), (None, "unknown-low")]
_MIDDLE: list[_Row] = [
    (100, "match"),
    (100, "match"),
    (150, "false"),
    (150, "false"),
    (None, "unknown-middle"),
    (None, "unknown-middle"),
]
_HIGH: list[_Row] = [(300, "high"), (300, "high")]
_INITIAL = [*_LOW, *_MIDDLE, *_HIGH]


def _files(catalog: NativeCatalog) -> _Files:
    return {file["file_path"]: file for file in catalog.files(_NAME)}


def _rows(frame: DataFrame) -> Counter[tuple[object, ...]]:
    return Counter(map(tuple, frame.collect()))


def _seed(spark: SparkSession, catalog: NativeCatalog, groups: Sequence[Sequence[_Row]]) -> tuple[_Files, ...]:
    files: _Files = {}
    additions: list[_Files] = []
    for index, rows in enumerate(groups):
        writer = spark.createDataFrame(rows, _DDL).writeTo(_TABLE)
        if index == 0:
            writer.create()
        else:
            writer.append()
        current = _files(catalog)
        added = {path: file for path, file in current.items() if path not in files}
        assert len(added) == 1
        additions.append(added)
        files = current
    return tuple(additions)


@pytest.fixture
def split_table(tmp_path: Path) -> Iterator[tuple[SparkSession, NativeCatalog, tuple[_Files, ...]]]:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        groups = _seed(spark, catalog, [_LOW, _MIDDLE, _HIGH])
        yield spark, catalog, groups


@pytest.mark.parametrize("mode", ["column", "string", "delete"])
def test_partial_mutation_preserves_disjoint_files_duplicates_metadata_and_pins(
    split_table: tuple[SparkSession, NativeCatalog, tuple[_Files, ...]], mode: _Mode
) -> None:
    spark, catalog, (low, middle, high) = split_table
    before = catalog.inspect(_NAME)
    historical = catalog.files(_NAME)
    pinned = spark.table(_TABLE)
    incoming: list[_Row] = [] if mode == "delete" else [(100, "replacement"), (100, "replacement")]
    operation = uuid4()
    if mode == "delete":
        result = spark.sql(f"DELETE FROM {_TABLE} WHERE id >= 100 AND id < 150")
        assert result.columns == [] and result.collect() == []
    else:
        predicate = (F.col("id") >= 100) & (F.col("id") < 150) if mode == "column" else "id >= 100 AND id < 150"
        spark.createDataFrame(incoming, _DDL).writeTo(_TABLE).option("repark.commit-id", operation).overwrite(predicate)
    current = _files(catalog)
    untouched = {**low, **high}
    assert {path: current[path] for path in untouched} == untouched
    assert not middle.keys() & current.keys()
    assert current.keys() - untouched.keys()
    expected = [*_LOW, *[row for row in _MIDDLE if row[0] != 100], *_HIGH, *incoming]
    assert _rows(spark.table(_TABLE)) == Counter(expected)
    assert sum(file["record_count"] for file in current.values()) == len(expected)
    after = catalog.inspect(_NAME)
    assert (after["uuid"], after["schema_id"], after["spec_id"]) == (
        before["uuid"],
        before["schema_id"],
        before["spec_id"],
    )
    assert len(after["history"]) == len(before["history"]) + 1
    assert _rows(pinned) == Counter(_INITIAL)
    assert _rows(spark.read.iceberg(_TABLE, snapshot_id=before["snapshot_id"])) == Counter(_INITIAL)
    assert catalog.files(_NAME, snapshot_id=before["snapshot_id"]) == historical
    if mode != "delete":
        receipt = catalog.reconcile(_NAME, operation)
        assert isinstance(receipt, WriteReceipt)
        assert receipt.rows == len(incoming) and receipt.snapshot_id == after["snapshot_id"]


@pytest.mark.parametrize("mode", ["column", "string", "delete"])
def test_disjoint_no_match_preserves_snapshot_files_and_staging(
    split_table: tuple[SparkSession, NativeCatalog, tuple[_Files, ...]], mode: _Mode
) -> None:
    spark, catalog, _ = split_table
    before = catalog.inspect(_NAME)
    files = _files(catalog)
    physical = set(catalog.root.rglob("*.parquet"))
    operation = uuid4()
    if mode == "delete":
        spark.sql(f"DELETE FROM {_TABLE} WHERE id >= 200 AND id < 250")
    else:
        predicate = (F.col("id") >= 200) & (F.col("id") < 250) if mode == "column" else "id >= 200 AND id < 250"
        spark.createDataFrame([], _DDL).writeTo(_TABLE).option("repark.commit-id", operation).overwrite(predicate)
        assert catalog.reconcile(_NAME, operation).status == "unchanged"
    assert catalog.inspect(_NAME) == before
    assert _files(catalog) == files
    assert set(catalog.root.rglob("*.parquet")) == physical
    assert _rows(spark.table(_TABLE)) == Counter(_INITIAL)


def test_add_only_overwrite_preserves_all_files_and_exact_retry_after_append(
    split_table: tuple[SparkSession, NativeCatalog, tuple[_Files, ...]],
) -> None:
    spark, catalog, _ = split_table
    original = _files(catalog)
    pinned = spark.table(_TABLE)
    before = catalog.inspect(_NAME)
    operation = uuid4()
    incoming: list[_Row] = [(220, "added"), (220, "added")]
    writer = spark.createDataFrame(incoming, _DDL).writeTo(_TABLE).option("repark.commit-id", operation)
    writer.overwrite("id >= 200 AND id < 250")
    current = _files(catalog)
    assert {path: current[path] for path in original} == original
    assert len(current.keys() - original.keys()) == 1
    first = catalog.reconcile(_NAME, operation)
    assert isinstance(first, WriteReceipt)
    assert first.rows == 2 and first.snapshot_id != before["snapshot_id"]
    assert len(catalog.inspect(_NAME)["history"]) == len(before["history"]) + 1
    later: list[_Row] = [(225, "later matching row")]
    spark.createDataFrame(later, _DDL).writeTo(_TABLE).append()
    latest = catalog.inspect(_NAME)
    latest_files = _files(catalog)
    physical = set(catalog.root.rglob("*.parquet"))
    writer.overwrite("id >= 200 AND id < 250")
    replay = catalog.reconcile(_NAME, operation)
    assert isinstance(replay, WriteReceipt)
    assert replay.snapshot_id == first.snapshot_id and replay.rows == first.rows
    assert catalog.inspect(_NAME) == latest and _files(catalog) == latest_files
    assert set(catalog.root.rglob("*.parquet")) == physical
    assert _rows(spark.table(_TABLE)) == Counter([*_INITIAL, *incoming, *later])
    assert _rows(pinned) == Counter(_INITIAL)
    with pytest.raises(IcebergConflict):
        writer.overwrite("id >= 200 AND id < 240")
    assert catalog.inspect(_NAME) == latest and _files(catalog) == latest_files


@pytest.mark.parametrize("incoming", [[(0, "outside")], [(220, "valid"), (None, "unknown")]])
def test_disjoint_overwrite_still_validates_every_incoming_row(
    split_table: tuple[SparkSession, NativeCatalog, tuple[_Files, ...]], incoming: list[_Row]
) -> None:
    spark, catalog, _ = split_table
    before = catalog.inspect(_NAME)
    files = _files(catalog)
    physical = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError):
        spark.createDataFrame(incoming, _DDL).writeTo(_TABLE).overwrite("id >= 200 AND id < 250")
    assert catalog.inspect(_NAME) == before and _files(catalog) == files
    assert set(catalog.root.rglob("*.parquet")) == physical
    assert _rows(spark.table(_TABLE)) == Counter(_INITIAL)


def test_selected_delete_needs_no_budget_for_disjoint_file_survivors(
    split_table: tuple[SparkSession, NativeCatalog, tuple[_Files, ...]],
) -> None:
    spark, catalog, (low, middle, high) = split_table
    # The selected file's rows all match. No survivor needs staging; rewriting
    # either disjoint file would exceed the one-byte limit.
    before = catalog.inspect(_NAME)
    receipt = catalog._row_mutation(
        spark.range(0)._frame,
        ("sales", "orders"),
        mode="delete",
        predicate="id >= 300",
        commit_id=uuid4(),
        expected_table_uuid=before["uuid"],
        expected_snapshot_id=before["snapshot_id"],
        expected_schema_id=before["schema_id"],
        expected_spec_id=before["spec_id"],
        require_expected_snapshot=True,
        max_stage_bytes=1,
    )
    assert receipt.status == "committed" and receipt.rows == len(_HIGH)
    assert _files(catalog) == {**low, **middle}
    assert not high.keys() & _files(catalog).keys()
    assert _rows(spark.table(_TABLE)) == Counter([*_LOW, *_MIDDLE])


def test_unsupported_file_expression_falls_back_and_stage_failure_is_atomic(
    split_table: tuple[SparkSession, NativeCatalog, tuple[_Files, ...]],
) -> None:
    spark, catalog, _ = split_table
    before = catalog.inspect(_NAME)
    files = _files(catalog)
    physical = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError, match="stag|byte|limit"):
        catalog._row_mutation(
            spark.range(0)._frame,
            ("sales", "orders"),
            mode="delete",
            predicate="id + 1 = 301",
            commit_id=uuid4(),
            expected_table_uuid=before["uuid"],
            expected_snapshot_id=before["snapshot_id"],
            expected_schema_id=before["schema_id"],
            expected_spec_id=before["spec_id"],
            require_expected_snapshot=True,
            max_stage_bytes=1,
        )
    assert catalog.inspect(_NAME) == before and _files(catalog) == files
    assert set(catalog.root.rglob("*.parquet")) == physical
    spark.sql(f"DELETE FROM {_TABLE} WHERE id + 1 = 301")
    assert _rows(spark.table(_TABLE)) == Counter([*_LOW, *_MIDDLE])
    assert not files.keys() & _files(catalog).keys()


def test_selective_delete_retains_disjoint_files_from_historical_partition_spec(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        (original,) = _seed(spark, catalog, [_LOW])
        head = catalog.inspect(_NAME)
        changed = catalog.evolve_partition(
            _NAME,
            [{"op": "add", "source_column": "value", "transform": "identity", "name": "by_value"}],
            expected_table_uuid=head["uuid"],
            expected_snapshot_id=head["snapshot_id"],
            expected_schema_id=head["schema_id"],
            expected_spec_id=head["spec_id"],
            commit_id=uuid4(),
        )
        spark.createDataFrame([(100, "middle"), (150, "middle"), (300, "high")], _DDL).writeTo(_TABLE).append()
        pinned = spark.table(_TABLE)
        before = catalog.inspect(_NAME)
        files = _files(catalog)
        assert {file["spec_id"] for file in files.values()} == {head["spec_id"], changed.spec_id}
        spark.sql(f"DELETE FROM {_TABLE} WHERE id >= 100 AND id < 200")
        current = _files(catalog)
        assert {path: current[path] for path in original} == original
        assert len(current.keys() & files.keys()) == 2
        assert _rows(spark.table(_TABLE)) == Counter([*_LOW, (300, "high")])
        assert _rows(pinned) == Counter([*_LOW, (100, "middle"), (150, "middle"), (300, "high")])
        assert catalog.inspect(_NAME)["spec_id"] == changed.spec_id
        assert len(catalog.inspect(_NAME)["history"]) == len(before["history"]) + 1
