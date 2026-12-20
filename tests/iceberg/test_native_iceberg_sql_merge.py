"""SQL MERGE binds and publishes natively against disposable local Iceberg tables."""

from __future__ import annotations

import sqlite3
from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import closing
from pathlib import Path
from typing import Any, NoReturn
from urllib.parse import unquote, urlparse
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from qengine import QueryError, _transport
from qengine.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, WriteReceipt, _dotnet
from qengine.iceberg._types import TableIdentifier, TableInspection
from qengine.session import Session
from qengine.spark.sql import SparkSession
from qengine.spark.sql.dataframe import DataFrame

_TABLE = "lab.sales.orders"
_NAME = "sales.orders"
_DDL = "id LONG, value STRING"
_INITIAL = [(1, "one"), (2, "two"), (2, "second"), (None, "unknown"), (3, None)]
_UPSERT = (
    "t.id = s.id WHEN MATCHED THEN UPDATE SET t.value = s.value "
    "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)"
)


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


def _merge(
    source: DataFrame,
    catalog: NativeCatalog,
    clause: str,
    head: TableInspection,
    operation: UUID,
    *,
    max_stage_bytes: int = 1 << 30,
) -> WriteReceipt:
    return catalog._row_mutation(
        source._frame,
        ("sales", "orders"),
        mode="sqlMerge",
        merge_clause=clause,
        target_alias="t",
        source_alias="s",
        commit_id=operation,
        expected_table_uuid=head["uuid"],
        expected_snapshot_id=head["snapshot_id"],
        expected_schema_id=head["schema_id"],
        expected_spec_id=head["spec_id"],
        require_expected_snapshot=True,
        max_stage_bytes=max_stage_bytes,
    )


def test_ordered_actions_null_keys_duplicate_targets_and_unmatched_sources_are_eager(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    before = catalog.inspect(_NAME)
    historical_files = catalog.files(_NAME)
    spark.createDataFrame(
        [(1, "drop"), (2, "TWO"), (3, None), (4, "new"), (4, "again"), (None, "null source"), (5, "skip")], _DDL
    ).createOrReplaceTempView("source")
    result = spark.sql(
        f"MERGE INTO {_TABLE} AS t USING source AS s ON t.id = s.id "
        "WHEN MATCHED AND s.value = 'drop' THEN DELETE "
        "WHEN MATCHED AND s.value IS NOT NULL THEN UPDATE SET t.value = s.value "
        "WHEN NOT MATCHED AND s.value <> 'skip' THEN INSERT (value, id) VALUES (s.value, s.id)"
    )
    assert _rows(spark.table(_TABLE)) == Counter(
        [(2, "TWO"), (2, "TWO"), (3, None), (None, "unknown"), (4, "new"), (4, "again"), (None, "null source")]
    )
    assert result.columns == [] and result.collect() == [] and result.count() == 0
    assert _rows(pinned) == Counter(_INITIAL)
    assert _rows(spark.read.iceberg(_TABLE, snapshot_id=before["snapshot_id"])) == Counter(_INITIAL)
    assert catalog.files(_NAME, snapshot_id=before["snapshot_id"]) == historical_files
    after = catalog.inspect(_NAME)
    assert (after["uuid"], after["schema_id"], after["spec_id"]) == (
        before["uuid"],
        before["schema_id"],
        before["spec_id"],
    )
    assert len(after["history"]) == len(before["history"]) + 1


def test_first_matching_action_and_case_branches_are_lazy(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    spark.createDataFrame([(1, "safe")], _DDL).createOrReplaceTempView("source")
    spark.sql(
        f"MERGE INTO {_TABLE} t USING source s ON t.id = s.id "
        "WHEN MATCHED AND s.value = NULL THEN DELETE "
        "WHEN MATCHED AND s.id = 1 THEN UPDATE SET t.id = CASE WHEN s.id = 1 THEN s.id "
        "ELSE s.id + 9223372036854775807 END, t.value = s.value "
        "WHEN MATCHED THEN DELETE "
        "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id + 9223372036854775807, s.value)"
    )
    assert _rows(spark.table(_TABLE)) == Counter([(1, "safe"), *_INITIAL[1:]])
    assert len(catalog.inspect(_NAME)["history"]) == 2


def test_multiple_sources_matching_one_target_fail_before_publication(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    spark.createDataFrame([(1, "first"), (1, "second"), (9, "new")], _DDL).createOrReplaceTempView("source")
    before = catalog.inspect(_NAME)
    physical = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError, match="(?i)multiple|ambig|more than one"):
        spark.sql(f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT}")
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == physical
    assert _rows(spark.table(_TABLE)) == Counter(_INITIAL)


def test_partition_moves_delete_insert_and_disjoint_file_paths_keep_history(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        data = [(1, "move"), (2, "delete"), (3, "keep"), (4, "untouched")]
        spark.createDataFrame(data, _DDL).writeTo(_TABLE).partitionedBy("value").create()
        spark.createDataFrame([(1, "moved"), (2, "drop"), (5, "inserted")], _DDL).createOrReplaceTempView("source")
        pinned = spark.table(_TABLE)
        head = catalog.inspect(_NAME)
        original = {file["file_path"]: file for file in catalog.files(_NAME)}
        unaffected = {
            path: file
            for path, file in original.items()
            if pq.read_table(unquote(urlparse(path).path), columns=["id"]).column("id").to_pylist()[0] in (3, 4)
        }
        assert len(original) == 4 and len(unaffected) == 2
        spark.sql(
            f"MERGE INTO {_TABLE} t USING source s ON t.id = s.id "
            "WHEN MATCHED AND s.value = 'drop' THEN DELETE "
            "WHEN MATCHED THEN UPDATE SET t.value = s.value "
            "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)"
        )
        current = {file["file_path"]: file for file in catalog.files(_NAME)}
        assert original.keys() & current.keys() == unaffected.keys()
        assert {path: current[path] for path in unaffected} == unaffected
        assert len(current.keys() - original.keys()) == 2
        assert _rows(spark.table(_TABLE)) == Counter([(1, "moved"), (3, "keep"), (4, "untouched"), (5, "inserted")])
        assert _rows(pinned) == Counter(data)
        assert _rows(spark.read.iceberg(_TABLE, snapshot_id=head["snapshot_id"])) == Counter(data)
        assert {file["file_path"]: file for file in catalog.files(_NAME, snapshot_id=head["snapshot_id"])} == original


def test_named_native_source_is_pinned_and_default_final_names_are_bound(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    spark.createDataFrame([(1, "native"), (8, "eight")], _DDL).writeTo("lab.sales.incoming").create()
    source_pin = spark.table("lab.sales.incoming")
    spark.sql(
        f"MERGE INTO {_TABLE} USING lab.sales.incoming ON orders.id = incoming.id "
        "WHEN MATCHED THEN UPDATE SET orders.value = incoming.value "
        "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (incoming.id, incoming.value)"
    )
    assert _rows(spark.table(_TABLE)) == Counter([(1, "native"), *_INITIAL[1:], (8, "eight")])
    assert _rows(source_pin) == Counter([(1, "native"), (8, "eight")])
    # Reading the target itself uses the snapshot pin taken before its rewrite.
    spark.sql(
        f"MERGE INTO {_TABLE} t USING {_TABLE} s ON t.value = s.value "
        "WHEN MATCHED AND t.id = 1 THEN UPDATE SET t.value = concat(s.value, ' self')"
    )
    assert _rows(spark.table(_TABLE)) == Counter([(1, "native self"), *_INITIAL[1:], (8, "eight")])
    assert len(catalog.inspect(_NAME)["history"]) == 3


@pytest.mark.parametrize("key_type, key", [("INT", 7), ("BIGINT", 2**40), ("STRING", "key")])
def test_single_equikey_accepts_exact_integer_bigint_and_string_types(
    tmp_path: Path, key_type: str, key: int | str
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        ddl = f"id {key_type}, value STRING"
        spark.createDataFrame([(key, "old")], ddl).writeTo(_TABLE).create()
        spark.createDataFrame([(key, "new")], ddl).createOrReplaceTempView("source")
        spark.sql(f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT}")
        assert _rows(spark.table(_TABLE)) == Counter([(key, "new")])


def test_exact_retry_after_later_commit_rejects_changed_clause_and_typed_input(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    source = spark.createDataFrame([(1, "changed"), (9, "new")], _DDL)
    head, operation = catalog.inspect(_NAME), uuid4()
    first = _merge(source, catalog, _UPSERT, head, operation)
    assert first.status == "committed" and first.rows == 2
    spark.createDataFrame([(10, "later")], _DDL).writeTo(_TABLE).append()
    after = catalog.inspect(_NAME)
    replay = _merge(source, catalog, _UPSERT, head, operation)
    assert replay.status == "replayed" and (replay.snapshot_id, replay.rows) == (first.snapshot_id, first.rows)
    for changed_source, changed_clause in (
        (source, _UPSERT.replace("t.value = s.value", "t.value = t.value")),
        (spark.createDataFrame([(1, "different"), (9, "new")], _DDL), _UPSERT),
        (spark.createDataFrame([(1, "changed"), (9, "new")], "id INT, value STRING"), _UPSERT),
    ):
        with pytest.raises(IcebergConflict):
            _merge(changed_source, catalog, changed_clause, head, operation)
    assert catalog.inspect(_NAME) == after


def test_replay_requires_original_native_source_snapshot_even_with_identical_values(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    source_name = "lab.sales.incoming"
    source = spark.createDataFrame([(1, "changed"), (9, "new")], _DDL)
    source.writeTo(source_name).create()
    source.createOrReplaceTempView("replacement")
    pinned = spark.table(source_name)
    original_source = catalog.inspect("sales.incoming")
    head, operation = catalog.inspect(_NAME), uuid4()
    first = _merge(pinned, catalog, _UPSERT, head, operation)
    assert first.status == "committed"
    spark.sql(f"INSERT OVERWRITE {source_name} SELECT * FROM replacement")
    assert catalog.inspect("sales.incoming")["snapshot_id"] != original_source["snapshot_id"]
    changed_pin = spark.table(source_name)
    assert _rows(changed_pin) == _rows(pinned)
    after = catalog.inspect(_NAME)
    with pytest.raises(IcebergConflict):
        _merge(changed_pin, catalog, _UPSERT, head, operation)
    replay = _merge(pinned, catalog, _UPSERT, head, operation)
    assert replay.status == "replayed" and (replay.snapshot_id, replay.rows) == (first.snapshot_id, first.rows)
    assert catalog.inspect(_NAME) == after


def test_stale_uuid_snapshot_schema_and_spec_guards_cannot_publish(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    source = spark.createDataFrame([(1, "new")], _DDL)
    head = catalog.inspect(_NAME)
    assert head["snapshot_id"] is not None
    physical = set(catalog.root.rglob("*.parquet"))
    for guard in ("uuid", "snapshot_id", "schema_id", "spec_id"):
        changed = head.copy()
        if guard == "uuid":
            changed["uuid"] = str(uuid4())
        elif guard == "snapshot_id":
            changed["snapshot_id"] = head["snapshot_id"] + 1
        elif guard == "schema_id":
            changed["schema_id"] = head["schema_id"] + 1
        else:
            changed["spec_id"] = head["spec_id"] + 1
        with pytest.raises(IcebergConflict):
            _merge(source, catalog, _UPSERT, changed, uuid4())
    assert catalog.inspect(_NAME) == head and set(catalog.root.rglob("*.parquet")) == physical


def test_sql_merge_rejects_concurrent_append_to_explicit_null_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    catalog.create_table(_NAME, schema=pa.schema([("id", pa.int64()), ("value", pa.string())]))
    original = NativeCatalog.inspect
    changed = False
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1, "stale")], _DDL).createOrReplaceTempView("source")

        def inspect_then_append(self: NativeCatalog, identifier: TableIdentifier) -> TableInspection:
            nonlocal changed
            head = original(self, identifier)
            if self == catalog and not changed:
                assert head["snapshot_id"] is None
                changed = True
                spark.createDataFrame([(1, "later")], _DDL).writeTo(_TABLE).append()
            return head

        monkeypatch.setattr(NativeCatalog, "inspect", inspect_then_append)
        with pytest.raises(IcebergConflict):
            spark.sql(f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT}")
        assert changed and _rows(spark.table(_TABLE)) == Counter([(1, "later")])


def test_noop_and_empty_source_preserve_snapshot_and_physical_files(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    before, operation = catalog.inspect(_NAME), uuid4()
    physical = set(catalog.root.rglob("*.parquet"))
    source = spark.createDataFrame([(1, None), (9, "unmatched")], _DDL)
    clause = "t.id = s.id WHEN MATCHED AND s.value = 'never' THEN UPDATE SET t.value = s.value"
    receipt = _merge(source, catalog, clause, before, operation)
    assert receipt.status == "unchanged" and receipt.rows == 0
    assert _merge(source, catalog, clause, before, operation).status == "unchanged"
    empty = spark.createDataFrame([], _DDL)
    assert _merge(empty, catalog, _UPSERT, before, uuid4()).status == "unchanged"
    assert catalog.inspect(_NAME) == before and set(catalog.root.rglob("*.parquet")) == physical


def test_stage_and_memory_budget_failures_are_atomic(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    physical = set(catalog.root.rglob("*.parquet"))
    source = spark.createDataFrame([(1, "changed"), (9, "new")], _DDL)
    with pytest.raises(QueryError, match="stag|byte|limit"):
        _merge(source, catalog, _UPSERT, before, uuid4(), max_stage_bytes=1)
    oversized = spark.createDataFrame([(id_, "x" * 128) for id_ in range(512)], _DDL)
    original_memory = spark._session._options["maxMemoryBytes"]
    spark._session._options["maxMemoryBytes"] = 4 << 10
    try:
        with pytest.raises(QueryError, match="(?i)memory|budget|limit"):
            _merge(oversized, catalog, _UPSERT, before, uuid4())
    finally:
        spark._session._options["maxMemoryBytes"] = original_memory
    assert catalog.inspect(_NAME) == before and set(catalog.root.rglob("*.parquet")) == physical


def test_invalid_on_actions_types_and_expressions_leave_no_publication(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    spark.createDataFrame([(1, "new")], _DDL).createOrReplaceTempView("source")
    before = catalog.inspect(_NAME)
    physical = set(catalog.root.rglob("*.parquet"))
    clauses = [
        "id = s.id WHEN MATCHED THEN DELETE",
        "t.id = id WHEN MATCHED THEN DELETE",
        "t.id > s.id WHEN MATCHED THEN DELETE",
        "t.id = s.id OR t.value = s.value WHEN MATCHED THEN DELETE",
        "t.value = s.id WHEN MATCHED THEN DELETE",
        "t.id = s.id WHEN MATCHED AND 1 THEN DELETE",
        "t.id = s.id WHEN MATCHED THEN UPDATE SET s.value = t.value",
        "t.id = s.id WHEN MATCHED THEN UPDATE SET t.value = 1",
        "t.id = s.id WHEN MATCHED THEN UPDATE SET t.value = s.value, t.value = 'again'",
        "t.id = s.id WHEN MATCHED THEN UPDATE SET t.missing = s.value",
        "t.id = s.id WHEN MATCHED THEN UPDATE SET t.value = rand()",
        "t.id = s.id WHEN MATCHED THEN UPDATE SET t.value = (SELECT 'nested')",
        "t.id = s.id WHEN NOT MATCHED THEN INSERT (id, id) VALUES (s.id, s.id)",
        "t.id = s.id WHEN NOT MATCHED THEN INSERT (id, value) VALUES (t.id, s.value)",
        "t.id = s.id WHEN NOT MATCHED BY SOURCE THEN INSERT *",
        "t.id = s.id WHEN MATCHED THEN DELETE LIMIT 1",
        "t.id = s.id",
    ]
    for clause in clauses:
        with pytest.raises((ValueError, NotImplementedError, QueryError)):
            spark.sql(f"MERGE INTO {_TABLE} t USING source s ON {clause}")
    spark.createDataFrame([(1, "new")], "id INT, value STRING").createOrReplaceTempView("source")
    with pytest.raises(QueryError):
        spark.sql(f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT}")
    assert catalog.inspect(_NAME) == before and set(catalog.root.rglob("*.parquet")) == physical


@pytest.mark.parametrize("snapshot", [None, 42])
@pytest.mark.parametrize("alias_form", ["AS", "bare", "default"])
def test_wire_carries_untouched_merge_clause_actual_source_and_exact_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, snapshot: int | None, alias_form: str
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
        source = spark.createDataFrame([(1, "incoming")], _DDL).select("id", "value")
        source.createOrReplaceTempView("source")
        expected = spark._session._request("icebergRowMutation", source._frame._plan)
        target_alias, source_alias = ("orders", "source") if alias_form == "default" else ("t", "s")
        target = _TABLE if alias_form == "default" else f"{_TABLE} {'AS ' if alias_form == 'AS' else ''}t"
        using = "source" if alias_form == "default" else f"source {'AS ' if alias_form == 'AS' else ''}s"
        clause = f"{target_alias}.id = {source_alias}.id /* keep this */ WHEN MATCHED THEN DELETE"
        result = spark.sql(f"/* envelope */ MERGE INTO {target} USING {using} ON {clause}; -- tail")
        assert result._frame._plan["op"] == "project"
    assert len(packets) == 1
    packet = packets[0]
    assert packet["action"] == "icebergRowMutation" and packet["mode"] == "sqlMerge"
    assert packet["mergeClause"] == clause.replace("/* keep this */", " " * len("/* keep this */"))
    assert packet["targetAlias"] == target_alias and packet["sourceAlias"] == source_alias
    assert not {"predicate", "updateClause", "assignments", "incoming"} & packet.keys()
    assert packet["plan"] == expected["plan"] and packet["sources"] == expected["sources"]
    assert packet["plan"]["op"] == "project"
    assert packet["expectedTableUuid"] == table_uuid and packet["expectedSnapshotId"] == snapshot
    assert packet["expectedSchemaId"] == 7 and packet["expectedSpecId"] == 9
    assert packet["requireExpectedSnapshot"] is True and packet["maxStageBytes"] == 1 << 30
    assert packet["root"] == str(tmp_path) and packet["writeNamespaces"] == ["sales"]
    assert UUID(packet["operationId"])


def test_envelope_rejects_query_sources_shadowed_targets_and_multiple_statements_before_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("An invalid MERGE envelope reached source binding or catalog inspection")

    monkeypatch.setattr(NativeCatalog, "inspect", unexpected)
    monkeypatch.setattr(Session, "table", unexpected)
    queries = [
        f"MERGE INTO {_TABLE} t USING (SELECT * FROM source) s ON {_UPSERT}",
        f"MERGE INTO {_TABLE} t USING source s ON",
        f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT}; DELETE FROM {_TABLE}",
        f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT};;",
        f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT} /* unterminated",
        f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT} /* outer /* nested */ */",
        "MERGE INTO `lab.sales.orders` t USING source s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "MERGE INTO sales.orders t USING source s ON t.id = s.id WHEN MATCHED THEN DELETE",
        f"MERGE INTO {_TABLE} t USING sales.source s ON {_UPSERT}",
    ]
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path, write_namespaces=["sales"]))
        for query in queries:
            with pytest.raises((ValueError, NotImplementedError)):
                spark.sql(query)
        spark.range(1).createOrReplaceTempView(_TABLE)
        with pytest.raises(NotImplementedError, match="temporary view"):
            spark.sql(f"MERGE INTO {_TABLE} t USING source s ON {_UPSERT}")


def test_grant_and_remote_rejections_precede_source_binding_inspection_or_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("Unauthorized or remote MERGE reached source binding, inspection or network")

    monkeypatch.setattr(NativeCatalog, "inspect", unexpected)
    monkeypatch.setattr(Session, "table", unexpected)
    monkeypatch.setattr(_transport, "text_result", unexpected)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path))
        with pytest.raises(PermissionError):
            spark.sql(f"MERGE INTO {_TABLE} t USING missing s ON {_UPSERT}")
        remote = NativeCatalog(tmp_path, "remote", write_namespaces=frozenset({"sales"}), _remote_json="{}")
        spark.register_catalog("remote", remote)
        with pytest.raises(NotImplementedError, match="local"):
            spark.sql(f"MERGE INTO remote.sales.orders t USING missing s ON {_UPSERT}")
        readonly_remote = NativeCatalog(tmp_path, "remote_ro", _remote_json="{}")
        spark.register_catalog("remote_ro", readonly_remote)
        with pytest.raises(PermissionError):
            spark.sql(f"MERGE INTO remote_ro.sales.orders t USING missing s ON {_UPSERT}")
        spark.register_catalog("local", NativeCatalog.local(tmp_path, write_namespaces=["sales"]))
        with pytest.raises(ValueError):
            spark.sql(f"MERGE INTO local.sales.orders t USING unknown.sales.incoming s ON {_UPSERT}")


def test_host_rejects_malformed_merge_protocol_without_receipts_or_new_files(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    source = spark.createDataFrame([(1, "new")], _DDL)
    head = catalog.inspect(_NAME)
    base: dict[str, Any] = spark._session._request("icebergRowMutation", source._frame._plan)
    base.update(catalog._write_settings("sales"))
    base.update(
        identifier=["sales", "orders"],
        mode="sqlMerge",
        mergeClause=_UPSERT,
        targetAlias="t",
        sourceAlias="s",
        expectedTableUuid=head["uuid"],
        expectedSnapshotId=head["snapshot_id"],
        expectedSchemaId=head["schema_id"],
        expectedSpecId=head["spec_id"],
        requireExpectedSnapshot=True,
    )
    malformed = [
        {**base, "version": 2},
        {**base, "mergeClause": None},
        {**base, "targetAlias": ""},
        {**base, "sourceAlias": "t"},
        {**base, "predicate": "true"},
        {**base, "updateClause": "value = 'bad'"},
        {**base, "assignments": []},
        {**base, "requireExpectedSnapshot": False},
        {**base, "remote": {}},
        {**base, "mergeClause": _UPSERT + "; DELETE FROM lab.sales.orders"},
        {**base, "action": "icebergWrite", "mode": "overwrite"},
        {**base, "action": "icebergWriteChecked", "mode": "overwrite"},
    ]
    for missing in (
        "mergeClause",
        "targetAlias",
        "sourceAlias",
        "expectedTableUuid",
        "expectedSnapshotId",
        "expectedSchemaId",
        "expectedSpecId",
        "requireExpectedSnapshot",
    ):
        malformed.append({key: value for key, value in base.items() if key != missing})
    physical = set(catalog.root.rglob("*.parquet"))
    for packet in malformed:
        operation = uuid4()
        with pytest.raises(QueryError):
            _transport.text_result({**packet, "operationId": str(operation)})
        with pytest.raises(CommitUnknown, match="No matching Iceberg receipt"):
            catalog.reconcile(_NAME, operation)
    assert catalog.inspect(_NAME) == head and set(catalog.root.rglob("*.parquet")) == physical


def test_sql_merge_scheduler_id_recovers_after_lost_response(
    mounted: tuple[SparkSession, NativeCatalog], monkeypatch: pytest.MonkeyPatch
) -> None:
    spark, catalog = mounted
    operation = uuid4()
    spark.createDataFrame([(1, "updated")], _DDL).createOrReplaceTempView("incoming")
    statement = f"MERGE INTO {_TABLE} t USING incoming s ON {_UPSERT}"
    head = catalog.inspect(_NAME)
    original = _transport.text_result

    def lose_reply(request: Mapping[str, Any], **kwargs: Any) -> str:
        reply = original(request, **kwargs)
        # The statement host commits the MERGE under the caller's ID; lose its acknowledgement.
        if request["action"] == "sqlStatement" and request.get("phase") == "execute":
            assert request["operationId"] == str(operation)
            raise QueryError("host_failed", "Lost MERGE acknowledgement")
        return reply

    with monkeypatch.context() as context:
        context.setattr(_transport, "text_result", lose_reply)
        with pytest.raises(CommitUnknown, match=str(operation)):
            spark.sql(statement, commit_id=operation)
    current = catalog.inspect(_NAME)
    receipt = catalog.reconcile(_NAME, operation)
    assert isinstance(receipt, WriteReceipt)
    assert receipt.commit_id == str(operation) and receipt.snapshot_id == current["snapshot_id"]
    assert receipt.snapshot_id != head["snapshot_id"] and len(current["history"]) == len(head["history"]) + 1
    assert ("updated",) in _rows(spark.table(_TABLE).select("value"))


def test_sql_merge_commit_id_validation_precedes_publication(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    operation = uuid4()
    head = catalog.inspect(_NAME)
    for statement in ("SELECT 1", f"DELETE FROM {_TABLE} WHERE true"):
        with pytest.raises(ValueError, match="commit_id"):
            spark.sql(statement, commit_id=operation)
    for invalid in ("missing-uuid", str(UUID(int=0))):
        with pytest.raises(ValueError):
            spark.sql(f"MERGE INTO {_TABLE} t USING unknown_source s ON {_UPSERT}", commit_id=invalid)
    assert catalog.inspect(_NAME) == head


def test_fence_before_registration_preserves_a_later_guarded_submission(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    operation = uuid4()
    head = catalog.inspect(_NAME)
    spark.createDataFrame([(1, "updated")], _DDL).createOrReplaceTempView("incoming")
    statement = f"MERGE INTO {_TABLE} t USING incoming s ON {_UPSERT}"
    with pytest.raises(IcebergConflict):
        spark.sql(statement, commit_id=operation, expected_table_uuid=uuid4())
    assert catalog.inspect(_NAME) == head
    unknown = catalog.fence_merge(_NAME, operation, expected_table_uuid=head["uuid"])
    assert unknown.status == "unknown" and unknown.receipt is None
    spark.sql(statement, commit_id=operation, expected_table_uuid=UUID(head["uuid"]))
    committed = catalog.inspect(_NAME)
    for _ in range(2):
        outcome = catalog.fence_merge(_NAME, operation, expected_table_uuid=head["uuid"])
        assert outcome.status == "already-committed"
        assert outcome.table_uuid == head["uuid"] and outcome.operation_id == str(operation)
        assert outcome.receipt == catalog.reconcile(_NAME, operation)
        assert outcome.receipt is not None and outcome.receipt.snapshot_id == committed["snapshot_id"]
    assert committed["snapshot_id"] != head["snapshot_id"] and catalog.inspect(_NAME) == committed


@pytest.mark.parametrize("fence_first", [True, False], ids=["fenced", "published"])
def test_reserved_merge_recovers_the_same_operation_after_restart(
    mounted: tuple[SparkSession, NativeCatalog], fence_first: bool
) -> None:
    spark, catalog = mounted
    head = catalog.inspect(_NAME)
    table, operation = UUID(head["uuid"]), uuid4()
    reservation = catalog.reserve_merge(_NAME, operation, expected_table_uuid=table)
    assert (reservation.status, reservation.receipt) == ("reserved", None)
    assert (reservation.table_uuid, reservation.operation_id) == (str(table), str(operation))
    assert catalog.reserve_merge(_NAME, operation, expected_table_uuid=table).status == "already-reserved"
    assert catalog.inspect(_NAME) == head

    spark.createDataFrame([(1, "updated")], _DDL).createOrReplaceTempView("incoming")
    sql = f"MERGE INTO {_TABLE} t USING incoming s ON {_UPSERT}"
    if fence_first:
        assert catalog.fence_merge(_NAME, operation, expected_table_uuid=table).status == "fenced"
        with pytest.raises(CommitUnknown):
            spark.sql(sql, commit_id=operation, expected_table_uuid=table)
        assert catalog.inspect(_NAME) == head
        assert catalog.reserve_merge(_NAME, operation, expected_table_uuid=table).status == "already-fenced"
    else:
        spark.sql(sql, commit_id=operation, expected_table_uuid=table)
        assert catalog.inspect(_NAME)["snapshot_id"] != head["snapshot_id"]
        completed = catalog.reserve_merge(_NAME, operation, expected_table_uuid=table)
        assert completed.status == "already-committed" and completed.receipt == catalog.reconcile(_NAME, operation)
        assert catalog.fence_merge(_NAME, operation, expected_table_uuid=table).receipt == completed.receipt


def test_lost_recovery_marker_never_acknowledges_a_merge(
    mounted: tuple[SparkSession, NativeCatalog], tmp_path: Path
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    table, seed, operation = UUID(before["uuid"]), uuid4(), uuid4()
    assert catalog.reserve_merge(_NAME, seed, expected_table_uuid=table).status == "reserved"
    assert catalog.fence_merge(_NAME, seed, expected_table_uuid=table).status == "fenced"

    def execute(sql: str) -> None:
        with closing(sqlite3.connect(tmp_path / "catalog.db")) as db, db:
            db.execute(sql)

    execute("CREATE TRIGGER lost BEFORE INSERT ON qengine_iceberg_merge_reservations BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(CommitUnknown):
        catalog.reserve_merge(_NAME, operation, expected_table_uuid=table)
    execute("DROP TRIGGER lost")
    assert catalog.lookup_merge(_NAME, operation, expected_table_uuid=table).status == "absent"
    assert catalog.reserve_merge(_NAME, operation, expected_table_uuid=table).status == "reserved"
    execute(
        "CREATE TRIGGER lost AFTER INSERT ON qengine_iceberg_merge_fences "
        "BEGIN DELETE FROM qengine_iceberg_merge_fences WHERE rowid=NEW.rowid; END"
    )
    with pytest.raises(CommitUnknown):
        catalog.fence_merge(_NAME, operation, expected_table_uuid=table)
    execute("DROP TRIGGER lost")
    assert catalog.lookup_merge(_NAME, operation, expected_table_uuid=table).status == "reserved"
    assert catalog.fence_merge(_NAME, operation, expected_table_uuid=table).status == "fenced"

    spark.createDataFrame([(1, "late")], _DDL).createOrReplaceTempView("incoming")
    with pytest.raises(CommitUnknown):
        spark.sql(
            f"MERGE INTO {_TABLE} t USING incoming s ON {_UPSERT}",
            commit_id=operation,
            expected_table_uuid=table,
        )
    assert catalog.inspect(_NAME) == before
    assert catalog.lookup_merge(_NAME, operation, expected_table_uuid=table).status == "fenced"


def test_reservation_cannot_replace_the_writer_attempt_at_publication(
    mounted: tuple[SparkSession, NativeCatalog], tmp_path: Path
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    table, operation = UUID(before["uuid"]), uuid4()
    pinned = spark.table(_TABLE)
    files = set(catalog.root.rglob("*.parquet"))
    assert catalog.reserve_merge(_NAME, operation, expected_table_uuid=table).status == "reserved"
    with closing(sqlite3.connect(tmp_path / "catalog.db")) as db, db:
        db.execute(
            "CREATE TRIGGER redirect AFTER INSERT ON qengine_iceberg_commits "
            "BEGIN UPDATE qengine_iceberg_merge_staging SET table_name='another' "
            "WHERE operation_id=NEW.operation_id; END"
        )
    spark.createDataFrame([(1, "changed"), (4, "added")], _DDL).createOrReplaceTempView("incoming")
    with pytest.raises(IcebergConflict, match="receipt or staging registration"):
        spark.sql(
            f"MERGE INTO {_TABLE} t USING incoming s ON {_UPSERT}",
            commit_id=operation,
            expected_table_uuid=table,
        )
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == files
    assert _rows(spark.table(_TABLE)) == _rows(pinned) == Counter(_INITIAL)
    with pytest.raises(CommitUnknown, match="No matching Iceberg receipt"):
        catalog.reconcile(_NAME, operation)
    assert catalog.lookup_merge(_NAME, operation, expected_table_uuid=table).status == "reserved"
    assert catalog.fence_merge(_NAME, operation, expected_table_uuid=table).status == "fenced"
