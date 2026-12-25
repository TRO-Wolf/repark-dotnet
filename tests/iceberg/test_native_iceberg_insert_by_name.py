"""SQL INSERT BY NAME binds native SELECT outputs before guarded publication."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, _transport
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession

_TABLE = "lab.sales.orders"


@pytest.fixture
def mounted(tmp_path: Path) -> Iterator[tuple[SparkSession, NativeCatalog]]:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("left", pa.int64()),
            pa.field("right", pa.int64()),
            pa.field("note", pa.string()),
        ]
    )
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1, 10, 100, "seed")], schema).writeTo(_TABLE).create()
        spark.createDataFrame([(2, 20, 200, "new")], schema).createOrReplaceTempView("source")
        yield spark, catalog


def _refuse_commits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail if an invalid INSERT reaches a host that could commit. The worker must reject it while planning."""
    original = _transport.text_result

    def text_result(request: Mapping[str, Any], **kwargs: Any) -> str:
        if request["action"] == "sqlStatement" and request.get("phase") != "plan":
            raise AssertionError("Invalid INSERT BY NAME reached native publication")
        return original(request, **kwargs)

    monkeypatch.setattr(_transport, "text_result", text_result)


@pytest.mark.parametrize("prefix", ["INSERT INTO", "INSERT INTO TABLE", "INSERT OVERWRITE", "INSERT OVERWRITE TABLE"])
def test_reordered_same_type_fields_bind_by_name_and_return_eager_result(
    mounted: tuple[SparkSession, NativeCatalog], prefix: str
) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    result = spark.sql(f"{prefix} {_TABLE} BY NAME SELECT right, id, left, note FROM source")
    assert result.columns == [] and result.collect() == [] and result.count() == 0
    expected: list[tuple[int, int, int, str | None]] = [(2, 20, 200, "new")]
    if "INTO" in prefix:
        expected.insert(0, (1, 10, 100, "seed"))
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == expected
    assert [tuple(row) for row in pinned.collect()] == [(1, 10, 100, "seed")]
    assert len(catalog.inspect("sales.orders")["history"]) == 2


@pytest.mark.parametrize("mode", ["INTO", "OVERWRITE"])
def test_nullable_omissions_become_null_like_a_column_list(
    mounted: tuple[SparkSession, NativeCatalog], mode: str
) -> None:
    """Spark 4 fills an omitted nullable BY NAME field with NULL. Spark 3.5 rejected the statement."""
    spark, catalog = mounted
    spark.sql(f"INSERT {mode} {_TABLE} BY NAME SELECT right, id FROM source")
    by_name = [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()]
    expected: list[tuple[int, int | None, int | None, str | None]] = [(2, None, 200, None)]
    if mode == "INTO":
        expected.insert(0, (1, 10, 100, "seed"))
    assert by_name == expected
    assert len(catalog.inspect("sales.orders")["history"]) == 2
    spark.sql(f"INSERT {mode} {_TABLE} (right, id) SELECT right, id FROM source")
    if mode == "INTO":
        expected.append((2, None, 200, None))
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == expected
    assert len(catalog.inspect("sales.orders")["history"]) == 3


def test_comments_quoted_names_and_case_insensitive_keywords(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, _ = mounted
    spark.sql(
        "-- INSERT BY NAME\nInSeRt /* envelope */ InTo TaBlE `lab`.`sales`.`orders` "
        "bY /* binding */ NaMe SELECT `right`, `id`, `left`, 'BY NAME; -- literal' AS `note` FROM source; -- tail"
    )
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == [
        (1, 10, 100, "seed"),
        (2, 20, 200, "BY NAME; -- literal"),
    ]


@pytest.mark.parametrize(
    ("select", "message"),
    [
        ("SELECT id, left AS id FROM source", "(?i)duplicate"),
        ("SELECT id, left, left FROM source", "(?i)duplicate"),
        ("SELECT id AS ID FROM source", "absent from the target"),
        ("SELECT id, left AS unknown FROM source", "absent from the target"),
        ("SELECT left, right, note FROM source", "omits a required"),
    ],
)
def test_invalid_output_names_fail_before_native_write_submission(
    mounted: tuple[SparkSession, NativeCatalog], monkeypatch: pytest.MonkeyPatch, select: str, message: str
) -> None:
    spark, catalog = mounted
    before = catalog.inspect("sales.orders")
    files = set(catalog.root.rglob("*.parquet"))

    _refuse_commits(monkeypatch)
    with pytest.raises((ValueError, QueryError), match=message):
        spark.sql(f"INSERT INTO {_TABLE} BY NAME {select}")
    assert catalog.inspect("sales.orders") == before
    assert set(catalog.root.rglob("*.parquet")) == files


@pytest.mark.parametrize(
    "clause",
    [
        "(id) BY NAME SELECT id FROM source",
        "BY NAME (id) SELECT id FROM source",
        "BY SELECT id FROM source",
        "BY NAME NAME SELECT id FROM source",
        "BY NAME VALUES (2, 20, 200, 'new')",
        "PARTITION (id=2) BY NAME SELECT * FROM source",
        "BY NAME SELECT id FROM source; SELECT id FROM source",
        "BY NAME SELECT id FROM source;;",
    ],
)
def test_invalid_binding_syntax_never_submits_a_write(
    mounted: tuple[SparkSession, NativeCatalog], monkeypatch: pytest.MonkeyPatch, clause: str
) -> None:
    spark, catalog = mounted
    before = catalog.inspect("sales.orders")
    files = set(catalog.root.rglob("*.parquet"))

    _refuse_commits(monkeypatch)
    with pytest.raises((ValueError, NotImplementedError, QueryError)):
        spark.sql(f"INSERT INTO {_TABLE} {clause}")
    assert catalog.inspect("sales.orders") == before
    assert set(catalog.root.rglob("*.parquet")) == files


@pytest.mark.parametrize("mode", ["INTO", "OVERWRITE"])
@pytest.mark.parametrize("select", ["note AS id", "CAST(note AS BIGINT) AS id"])
def test_invalid_types_or_source_execution_leave_target_and_files_unchanged(
    mounted: tuple[SparkSession, NativeCatalog], mode: str, select: str
) -> None:
    spark, catalog = mounted
    before = catalog.inspect("sales.orders")
    files = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError):
        spark.sql(f"INSERT {mode} {_TABLE} BY NAME SELECT {select}, left, right, note FROM source")
    assert catalog.inspect("sales.orders") == before
    assert set(catalog.root.rglob("*.parquet")) == files
    assert [tuple(row) for row in spark.table(_TABLE).collect()] == [(1, 10, 100, "seed")]


@pytest.mark.parametrize("mode", ["INTO", "OVERWRITE"])
def test_self_read_is_pinned_before_single_snapshot_publication(
    mounted: tuple[SparkSession, NativeCatalog], mode: str
) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    spark.sql(
        f"INSERT {mode} TABLE {_TABLE} BY NAME SELECT right + 1 AS right, id + 1 AS id, left + 1 AS left, note FROM {_TABLE}"
    )
    expected: list[tuple[int, int, int, str | None]] = [(2, 11, 101, "seed")]
    if mode == "INTO":
        expected.insert(0, (1, 10, 100, "seed"))
    assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == expected
    assert [tuple(row) for row in pinned.collect()] == [(1, 10, 100, "seed")]
    assert len(catalog.inspect("sales.orders")["history"]) == 2


@pytest.mark.parametrize("mode", ["static", "dynamic"])
def test_partition_overwrite_modes_and_empty_input(tmp_path: Path, mode: str) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1, "west"), (2, "east"), (3, "west")], ["id", "region"]).writeTo(_TABLE).partitionedBy(
            "region"
        ).create()
        spark.createDataFrame([("west", 9)], ["region", "id"]).createOrReplaceTempView("replacement")
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", mode)
        spark.sql(f"INSERT OVERWRITE TABLE {_TABLE} BY NAME SELECT * FROM replacement")
        expected = [(2, "east"), (9, "west")] if mode == "dynamic" else [(9, "west")]
        assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == expected
        before = catalog.inspect("sales.orders")
        spark.sql(f"INSERT OVERWRITE {_TABLE} BY NAME SELECT * FROM replacement WHERE id < 0")
        if mode == "dynamic":
            assert catalog.inspect("sales.orders") == before
            assert [tuple(row) for row in spark.table(_TABLE).orderBy("id").collect()] == expected
        else:
            assert spark.table(_TABLE).count() == 0
            assert len(catalog.inspect("sales.orders")["history"]) == len(before["history"]) + 1


# test_concurrent_target_change_after_source_analysis_is_rejected changed the target after the SELECT output
# names were analyzed. The host runs that analysis and the guarded write now, so
# SqlStatementRaceTests.InsertByNameRejectsATargetChangedAfterSourceAnalysis in
# tests/RePark.Tests/SqlStatementDdlInsertWireTests.cs checks it.


def test_unauthorized_by_name_write_fails_before_source_planning(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    before = catalog.inspect("sales.orders")
    with SparkSession.builder.create() as readonly:
        readonly.register_catalog("lab", NativeCatalog.local(catalog.root, name="lab"))
        for mode in ("INTO", "OVERWRITE"):
            with pytest.raises(PermissionError):
                readonly.sql(f"INSERT {mode} {_TABLE} BY NAME SELECT * FROM nonexistent")
    assert catalog.inspect("sales.orders") == before
    assert spark.table(_TABLE).count() == 1
