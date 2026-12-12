"""SQL UPDATE binds and publishes in the native host against disposable local tables."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NoReturn
from urllib.parse import unquote, urlparse
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from qengine import QueryError, _transport
from qengine.iceberg import IcebergConflict, NativeCatalog, WriteReceipt, _dotnet
from qengine.iceberg._types import TableIdentifier, TableInspection
from qengine.session import Session
from qengine.spark.sql import SparkSession
from qengine.spark.sql.dataframe import DataFrame

_TABLE = "lab.sales.orders"
_NAME = "sales.orders"
_DDL = "id LONG, a LONG, b LONG, value STRING, flag BOOLEAN"
_Row = tuple[int | None, int, int, str | None, bool | None]
_INITIAL: list[_Row] = [
    (1, 10, 20, "one", True),
    (2, 30, 40, "two", False),
    (2, 30, 40, "two", False),
    (None, 50, 60, "unknown", None),
]


@pytest.fixture
def mounted(tmp_path: Path) -> Iterator[tuple[SparkSession, NativeCatalog]]:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame(_INITIAL, _DDL).writeTo(_TABLE).create()
        yield spark, catalog


def _rows(frame: DataFrame) -> Counter[tuple[object, ...]]:
    return Counter(map(tuple, frame.collect()))


def _update(
    spark: SparkSession,
    catalog: NativeCatalog,
    clause: str,
    head: TableInspection,
    operation: UUID,
    *,
    max_stage_bytes: int = 1 << 30,
) -> WriteReceipt:
    return catalog._row_mutation(
        spark.range(0)._frame,
        ("sales", "orders"),
        mode="update",
        update_clause=clause,
        commit_id=operation,
        expected_table_uuid=head["uuid"],
        expected_snapshot_id=head["snapshot_id"],
        expected_schema_id=head["schema_id"],
        expected_spec_id=head["spec_id"],
        require_expected_snapshot=True,
        max_stage_bytes=max_stage_bytes,
    )


def test_simultaneous_assignments_are_eager_and_keep_false_unknown_duplicates_and_history(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    before = catalog.inspect(_NAME)
    historical = catalog.files(_NAME)
    result = spark.sql(f"UPDATE {_TABLE} SET a = b, b = a, value = concat('new ', value), flag = NOT flag WHERE id = 2")
    expected = [(1, 10, 20, "one", True), (2, 40, 30, "new two", True), (2, 40, 30, "new two", True), _INITIAL[3]]
    assert _rows(spark.table(_TABLE)) == Counter(expected)
    assert result.columns == [] and result.collect() == []
    assert _rows(pinned) == Counter(_INITIAL)
    assert _rows(spark.read.iceberg(_TABLE, snapshot_id=before["snapshot_id"])) == Counter(_INITIAL)
    assert catalog.files(_NAME, snapshot_id=before["snapshot_id"]) == historical
    after = catalog.inspect(_NAME)
    assert (after["uuid"], after["schema_id"], after["spec_id"]) == (
        before["uuid"],
        before["schema_id"],
        before["spec_id"],
    )
    assert len(after["history"]) == len(before["history"]) + 1


def test_null_assignments_comments_literals_and_update_without_where(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    spark.sql(
        "/* UPDATE denied */ uPdAtE `lab`.`sales`.`orders` /* target */ "
        "SET value = NULL, flag = NULL /* assignments */ WHERE id = 1; -- tail"
    )
    assert _rows(spark.table(_TABLE)) == Counter([(1, 10, 20, None, None), *_INITIAL[1:]])
    text = "semi; UPDATE /* literal */ 'quoted' -- text"
    spark.sql(f"UPDATE {_TABLE} SET value = 'semi; UPDATE /* literal */ ''quoted'' -- text'")
    assert _rows(spark.table(_TABLE)) == Counter(
        (row[0], row[1], row[2], text, None if row[0] == 1 else row[4]) for row in _INITIAL
    )
    assert len(catalog.inspect(_NAME)["history"]) == 3


def test_partition_move_keeps_unaffected_files_and_historical_pin(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        data = [(1, "low"), (2, "middle"), (3, "high")]
        spark.createDataFrame(data, "id LONG, value STRING").writeTo(_TABLE).partitionedBy("value").create()
        before = catalog.inspect(_NAME)
        original = {file["file_path"]: file for file in catalog.files(_NAME)}
        unaffected = {
            path: file
            for path, file in original.items()
            if pq.read_table(unquote(urlparse(path).path), columns=["value"]).column("value").to_pylist() != ["middle"]
        }
        assert len(original) == 3 and len(unaffected) == 2
        pinned = spark.table(_TABLE)
        spark.sql(f"UPDATE {_TABLE} SET value = 'moved' WHERE id = 2")
        current = {file["file_path"]: file for file in catalog.files(_NAME)}
        assert {path: current[path] for path in unaffected} == unaffected
        assert not (original.keys() - unaffected.keys()) & current.keys()
        assert _rows(spark.table(_TABLE)) == Counter([(1, "low"), (2, "moved"), (3, "high")])
        assert _rows(pinned) == Counter(data)
        assert _rows(spark.read.iceberg(_TABLE, snapshot_id=before["snapshot_id"])) == Counter(data)


def test_no_match_is_unchanged_but_identical_matching_assignments_count(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    files = catalog.files(_NAME)
    physical = set(catalog.root.rglob("*.parquet"))
    operation = uuid4()
    first = _update(spark, catalog, "a = 99 WHERE id = -1", before, operation)
    assert first.status == "unchanged" and first.rows == 0
    assert _update(spark, catalog, "a = 99 WHERE id = -1", before, operation).status == "unchanged"
    assert catalog.inspect(_NAME) == before and catalog.files(_NAME) == files
    assert set(catalog.root.rglob("*.parquet")) == physical
    # UNKNOWN does not match either, including a table with rows present.
    spark.sql(f"UPDATE {_TABLE} SET value = 'changed' WHERE id = NULL")
    assert catalog.inspect(_NAME) == before
    receipt = _update(spark, catalog, "a = a WHERE id = 2", before, uuid4())
    assert receipt.status == "committed" and receipt.rows == 2
    assert len(catalog.inspect(_NAME)["history"]) == len(before["history"]) + 1
    assert _rows(spark.table(_TABLE)) == Counter(_INITIAL)


def test_exact_retry_after_later_commit_and_changed_update_clause_conflict(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    head = catalog.inspect(_NAME)
    operation = uuid4()
    clause = "a = b, b = a WHERE id = 2"
    first = _update(spark, catalog, clause, head, operation)
    assert first.status == "committed" and first.rows == 2
    spark.createDataFrame([(8, 80, 90, "later", True)], _DDL).writeTo(_TABLE).append()
    after = catalog.inspect(_NAME)
    replay = _update(spark, catalog, clause, head, operation)
    assert replay.status == "replayed" and replay.snapshot_id == first.snapshot_id and replay.rows == first.rows
    for changed in ("a = a, b = a WHERE id = 2", "a = b, b = a WHERE id = 1"):
        with pytest.raises(IcebergConflict):
            _update(spark, catalog, changed, head, operation)
    assert catalog.inspect(_NAME) == after


def test_stale_target_uuid_snapshot_schema_and_spec_cannot_publish(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    head = catalog.inspect(_NAME)
    assert head["snapshot_id"] is not None
    files = set(catalog.root.rglob("*.parquet"))
    for guard in ("uuid", "snapshot", "schema", "spec"):
        with pytest.raises(IcebergConflict):
            catalog._row_mutation(
                spark.range(0)._frame,
                ("sales", "orders"),
                mode="update",
                update_clause="a = 99 WHERE id = 2",
                commit_id=uuid4(),
                expected_table_uuid=str(uuid4()) if guard == "uuid" else head["uuid"],
                expected_snapshot_id=head["snapshot_id"] + 1 if guard == "snapshot" else head["snapshot_id"],
                expected_schema_id=head["schema_id"] + 1 if guard == "schema" else head["schema_id"],
                expected_spec_id=head["spec_id"] + 1 if guard == "spec" else head["spec_id"],
                require_expected_snapshot=True,
            )
    assert catalog.inspect(_NAME) == head
    assert set(catalog.root.rglob("*.parquet")) == files


def test_sql_update_rejects_concurrent_append_to_explicit_null_snapshot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    catalog.create_table(_NAME, schema=pa.schema([("id", pa.int64()), ("value", pa.string())]))
    original = NativeCatalog.inspect
    changed = False
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)

        def inspect_then_append(self: NativeCatalog, identifier: TableIdentifier) -> TableInspection:
            nonlocal changed
            head = original(self, identifier)
            if self == catalog and not changed:
                assert head["snapshot_id"] is None
                changed = True
                spark.createDataFrame([(1, "later")], "id LONG, value STRING").writeTo(_TABLE).append()
            return head

        monkeypatch.setattr(NativeCatalog, "inspect", inspect_then_append)
        with pytest.raises(IcebergConflict):
            spark.sql(f"UPDATE {_TABLE} SET value = 'stale'")
        assert changed and _rows(spark.table(_TABLE)) == Counter([(1, "later")])


def test_rejected_assignments_predicates_and_overflow_leave_no_publication(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    physical = set(catalog.root.rglob("*.parquet"))
    clauses = [
        "a = 1, a = 2",
        "missing = 1",
        "a = missing",
        "a = 'wrong type'",
        "flag = 1",
        "value = 7",
        "a = CAST('invalid' AS BIGINT)",
        "a = CAST('9223372036854775808' AS BIGINT)",
        "a = 9223372036854775807 + 1",
        "a = a + 9223372036854775807",
        "a = 1 WHERE 1",
        "a = 1 WHERE missing = 1",
        "a = other.a",
        "a.nested = 1",
        "a = (SELECT 1)",
        "a = sum(a)",
        "a = row_number() OVER (ORDER BY id)",
        "a = rand()",
        "a = 1 WHERE EXISTS (SELECT 1)",
        "a = 1 WHERE id IN (SELECT id FROM lab.sales.orders)",
        "a = 1 FROM lab.sales.orders",
        "a = 1 LIMIT 1",
        "a = 1 RETURNING id",
        "a = 1 ORDER BY id",
        "a =",
        "a = 1,",
        "a = 1 WHERE",
    ]
    for clause in clauses:
        with pytest.raises((ValueError, NotImplementedError, QueryError)):
            spark.sql(f"UPDATE {_TABLE} SET {clause}")
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == physical
    assert _rows(spark.table(_TABLE)) == Counter(_INITIAL)


def test_no_file_scan_still_validates_assignments_and_predicate(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    catalog.create_table(_NAME, schema=pa.schema([pa.field("id", pa.int64(), nullable=False), ("value", pa.string())]))
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        before = catalog.inspect(_NAME)
        for clause in ("id = 'bad'", "missing = 1", "id = NULL", "id = 1 WHERE 1", "id = 1, id = 2"):
            with pytest.raises((ValueError, QueryError)):
                spark.sql(f"UPDATE {_TABLE} SET {clause}")
        result = spark.sql(f"UPDATE {_TABLE} SET value = NULL WHERE id < 0")
        assert result.collect() == [] and catalog.inspect(_NAME) == before
        assert not list(catalog.root.rglob("*.parquet"))


def test_stage_budget_failure_is_atomic(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    physical = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError, match="stag|byte|limit"):
        _update(spark, catalog, "value = 'updated' WHERE id = 2", before, uuid4(), max_stage_bytes=1)
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == physical


@pytest.mark.parametrize("snapshot", [None, 42])
def test_update_wire_contains_only_raw_clause_inert_plan_and_exact_guards(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    snapshot: int | None,
) -> None:
    table_uuid = str(uuid4())
    packets: list[dict[str, Any]] = []

    def inspect(self: NativeCatalog, identifier: TableIdentifier) -> TableInspection:
        assert identifier == ("sales", "orders")
        return {
            "uuid": table_uuid,
            "snapshot_id": snapshot,
            "schema_id": 7,
            "spec_id": 9,
            "format_version": 2,
            "history": (),
            "refs": {},
        }

    def receipt(request: dict[str, Any], operation: str, context: str | None = None) -> WriteReceipt:
        packets.append(request)
        return WriteReceipt(table_uuid, snapshot, operation, 0, "committed")

    monkeypatch.setattr(NativeCatalog, "inspect", inspect)
    monkeypatch.setattr(_dotnet, "_receipt", receipt)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path, write_namespaces=["sales"]))
        result = spark.sql(f"UPDATE {_TABLE} SET a = b, b = a /* keep offsets */ WHERE id > 2; -- tail")
        assert result._frame._plan["op"] == "project"
        expected_plan = spark._session._request("icebergRowMutation", result._frame._plan["input"])["plan"]
    assert len(packets) == 1
    packet = packets[0]
    assert packet["action"] == "icebergRowMutation" and packet["mode"] == "update"
    assert packet["updateClause"] == "a = b, b = a                    WHERE id > 2"
    assert not {"predicate", "assignments", "incoming"} & packet.keys()
    assert packet["plan"] == expected_plan and packet["plan"]["stagedRows"] == 0
    assert len(packet["sources"]) == 1
    assert packet["expectedTableUuid"] == table_uuid and packet["expectedSnapshotId"] == snapshot
    assert packet["expectedSchemaId"] == 7 and packet["expectedSpecId"] == 9
    assert packet["requireExpectedSnapshot"] is True
    assert packet["maxStageBytes"] == 1 << 30
    assert packet["root"] == str(tmp_path) and packet["writeNamespaces"] == ["sales"]
    assert UUID(packet["operationId"])


def test_envelope_rejects_aliases_multiple_statements_and_bad_targets_before_request(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("An invalid UPDATE envelope reached native planning or catalog inspection")

    monkeypatch.setattr(NativeCatalog, "inspect", unexpected)
    monkeypatch.setattr(Session, "_request", unexpected)
    queries = [
        f"UPDATE {_TABLE} alias SET a = 1",
        f"UPDATE {_TABLE} AS alias SET a = 1",
        f"UPDATE {_TABLE} SET",
        f"UPDATE {_TABLE} SET a = 1; DELETE FROM {_TABLE}",
        f"UPDATE {_TABLE} SET a = 1;;",
        f"UPDATE {_TABLE} SET a = 1 /* unterminated",
        f"UPDATE {_TABLE} SET a = 1 /* outer /* nested */ */",
        f"UPDATE {_TABLE} SET value = 'unterminated",
        f"UPDATE {_TABLE} SET a = 1 @",
        "UPDATE `lab.sales.orders` SET a = 1",
        "UPDATE sales.orders SET a = 1",
    ]
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path, write_namespaces=["sales"]))
        for query in queries:
            with pytest.raises((ValueError, NotImplementedError)):
                spark.sql(query)
        spark.range(1).createOrReplaceTempView(_TABLE)
        with pytest.raises(NotImplementedError, match="temporary view"):
            spark.sql(f"UPDATE {_TABLE} SET a = 1")


def test_update_rejects_ungranted_and_remote_catalogs_before_network_or_request(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("Unauthorized or remote UPDATE reached native planning, inspection or network")

    monkeypatch.setattr(NativeCatalog, "inspect", unexpected)
    monkeypatch.setattr(Session, "_request", unexpected)
    monkeypatch.setattr(_transport, "text_result", unexpected)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path))
        with pytest.raises(PermissionError):
            spark.sql(f"UPDATE {_TABLE} SET missing = 1")
        remote = NativeCatalog(tmp_path, "remote", write_namespaces=frozenset({"sales"}), _remote_json="{}")
        spark.register_catalog("remote", remote)
        with pytest.raises(NotImplementedError, match="local"):
            spark.sql("UPDATE remote.sales.orders SET id = 1")


def test_update_host_requires_exact_guards_and_forbids_other_mutation_payloads(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    head = catalog.inspect(_NAME)
    base: dict[str, Any] = spark._session._request("icebergRowMutation", spark.range(0)._frame._plan)
    base.update(catalog._write_settings("sales"))
    base.update(
        identifier=["sales", "orders"],
        mode="update",
        updateClause="a = 1 WHERE id = 2",
        expectedTableUuid=head["uuid"],
        expectedSnapshotId=head["snapshot_id"],
        expectedSchemaId=head["schema_id"],
        expectedSpecId=head["spec_id"],
        requireExpectedSnapshot=True,
    )
    malformed = [
        {**base, "version": 2},
        {**base, "updateClause": None},
        {**base, "predicate": "true"},
        {**base, "assignments": []},
        {**base, "requireExpectedSnapshot": False},
        {**base, "remote": {}},
        {**base, "updateClause": "a = 1; DELETE FROM lab.sales.orders"},
    ]
    for missing in (
        "expectedTableUuid",
        "expectedSnapshotId",
        "expectedSchemaId",
        "expectedSpecId",
        "requireExpectedSnapshot",
    ):
        malformed.append({key: value for key, value in base.items() if key != missing})
    physical = set(catalog.root.rglob("*.parquet"))
    for packet in malformed:
        with pytest.raises(QueryError):
            _transport.text_result({**packet, "operationId": str(uuid4())})
    assert catalog.inspect(_NAME) == head
    assert set(catalog.root.rglob("*.parquet")) == physical
