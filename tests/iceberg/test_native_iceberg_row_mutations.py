"""Predicate overwrite and SQL DELETE publish only through the local native engine."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, NoReturn, cast
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from qengine import QueryError
from qengine.functions import Column
from qengine.iceberg import IcebergConflict, NativeCatalog, WriteReceipt, _dotnet
from qengine.iceberg._types import TableIdentifier, TableInspection
from qengine.session import Session
from qengine.spark.sql import SparkSession
from qengine.spark.sql import functions as F
from qengine.spark.sql.dataframe import DataFrame

_TABLE = "lab.sales.orders"
_NAME = "sales.orders"
_DDL = "id LONG, value STRING"
_INITIAL = [(1, "one"), (2, "two"), (3, "three"), (None, "unknown")]


@pytest.fixture
def mounted(tmp_path: Path) -> Iterator[tuple[SparkSession, NativeCatalog]]:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame(_INITIAL, _DDL).writeTo(_TABLE).create()
        yield spark, catalog


def _rows(spark: SparkSession) -> set[tuple[object, ...]]:
    return set(map(tuple, spark.table(_TABLE).collect()))


def _empty(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([], _DDL)


def test_overwrite_column_rewrites_partial_file_retains_null_and_pins_history(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    before = catalog.inspect(_NAME)
    old_files = {file["file_path"] for file in catalog.files(_NAME)}
    assert len(old_files) == 1
    operation = uuid4()
    incoming = spark.createDataFrame([("new two", 2), ("new four", 4)], "value STRING, id LONG")
    incoming.writeTo(_TABLE).option("qengine.commit-id", operation).overwrite((F.col("id") >= 2) & (F.col("id") < 5))
    assert _rows(spark) == {(1, "one"), (None, "unknown"), (2, "new two"), (4, "new four")}
    assert set(map(tuple, pinned.collect())) == set(_INITIAL)
    assert set(map(tuple, spark.read.iceberg(_TABLE, snapshot_id=before["snapshot_id"]).collect())) == set(_INITIAL)
    after = catalog.inspect(_NAME)
    assert len(after["history"]) == len(before["history"]) + 1
    assert not old_files & {file["file_path"] for file in catalog.files(_NAME)}
    proof = catalog.reconcile(_NAME, operation)
    assert isinstance(proof, WriteReceipt)
    assert proof.rows == 2 and proof.status == "replayed" and proof.snapshot_id == after["snapshot_id"]


@pytest.mark.parametrize(
    ("predicate", "removed"),
    [
        (F.col("id") == 2, {2}),
        (F.col("id") != 2, {1, 3}),
        (~(F.col("id") >= 2), {1}),
        (F.col("id").between(1, 2), {1, 2}),
        (F.col("id").isin(1, 3, None), {1, 3}),
        (F.col("id").isNull(), {None}),
        ((F.col("id") + 1) > 3, {3}),
        ((F.col("value").startswith("t")) & F.col("id").isNotNull(), {2, 3}),
        ("id = 2", {2}),
        ("NOT (id >= 2)", {1}),
        ("id BETWEEN 1 AND 2", {1, 2}),
        ("id IN (1, 3, NULL)", {1, 3}),
        ("id IS NULL OR value = 'two'", {None, 2}),
        ("id + 1 > 3 AND value LIKE 't%'", {3}),
    ],
)
def test_overwrite_uses_native_predicate_truth(
    mounted: tuple[SparkSession, NativeCatalog], predicate: Column | str, removed: set[int | None]
) -> None:
    spark, _ = mounted
    _empty(spark).writeTo(_TABLE).overwrite(predicate)
    assert _rows(spark) == {row for row in _INITIAL if row[0] not in removed}


@pytest.mark.parametrize("incoming", [[(0, "outside")], [(2, "valid"), (None, "unknown")]])
def test_every_incoming_row_must_match_before_any_publication(
    mounted: tuple[SparkSession, NativeCatalog], incoming: list[tuple[int | None, str]]
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    files = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError):
        spark.createDataFrame(incoming, _DDL).writeTo(_TABLE).overwrite(F.col("id") >= 2)
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == files
    assert _rows(spark) == set(_INITIAL)


def test_predicate_overwrite_replay_after_later_commit_and_conflicting_reuse(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    operation = uuid4()
    incoming = spark.createDataFrame([(2, "replacement")], _DDL)
    writer = incoming.writeTo(_TABLE).option("qengine.commit-id", operation)
    writer.overwrite("id >= 2")
    proof = catalog.reconcile(_NAME, operation)
    spark.createDataFrame([(9, "later")], _DDL).writeTo(_TABLE).append()
    before = catalog.inspect(_NAME)
    writer.overwrite("id >= 2")
    assert catalog.inspect(_NAME) == before
    assert _rows(spark) == {(1, "one"), (None, "unknown"), (2, "replacement"), (9, "later")}
    assert catalog.reconcile(_NAME, operation).snapshot_id == proof.snapshot_id
    with pytest.raises(IcebergConflict):
        writer.overwrite("id = 2")
    with pytest.raises(IcebergConflict):
        spark.createDataFrame([(2, "different")], _DDL).writeTo(_TABLE).option(
            "qengine.commit-id", operation
        ).overwrite("id >= 2")
    with pytest.raises(IcebergConflict):
        writer.append()
    assert catalog.inspect(_NAME) == before


def test_overwrite_native_plan_reads_pinned_target(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    source = pinned.filter(F.col("id") >= 2).select((F.col("id") + 10).alias("id"), "value")
    source.writeTo(_TABLE).overwrite("id >= 2")
    assert _rows(spark) == {(1, "one"), (None, "unknown"), (12, "two"), (13, "three")}
    assert set(map(tuple, pinned.collect())) == set(_INITIAL)
    assert len(catalog.inspect(_NAME)["history"]) == 2


def test_sql_delete_partial_file_eager_empty_result_and_history(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    pinned = spark.table(_TABLE)
    before = catalog.inspect(_NAME)
    result = spark.sql(f"DELETE FROM {_TABLE} WHERE id >= 2 AND value LIKE 't%'")
    assert result.columns == [] and result.collect() == [] and result.count() == 0
    assert _rows(spark) == {(1, "one"), (None, "unknown")}
    assert set(map(tuple, pinned.collect())) == set(_INITIAL)
    assert len(catalog.inspect(_NAME)["history"]) == len(before["history"]) + 1
    assert set(map(tuple, spark.read.iceberg(_TABLE, snapshot_id=before["snapshot_id"]).collect())) == set(_INITIAL)


def test_delete_no_matches_does_not_add_snapshot_and_delete_all_retains_table(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    files = set(catalog.root.rglob("*.parquet"))
    spark.sql(f"DELETE FROM {_TABLE} WHERE id < 0")
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == files
    spark.sql(f"DELETE FROM {_TABLE}")
    assert catalog.table_exists(_NAME) and spark.table(_TABLE).count() == 0
    assert spark.table(_TABLE).columns == ["id", "value"]
    assert len(catalog.inspect(_NAME)["history"]) == len(before["history"]) + 1
    empty_head = catalog.inspect(_NAME)
    spark.sql(f"DELETE FROM {_TABLE} WHERE true")
    assert catalog.inspect(_NAME) == empty_head


def test_delete_keeps_unaffected_partition_rows_and_pin(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.createDataFrame([(1, "west"), (2, "west"), (3, "east")], _DDL).writeTo(_TABLE).partitionedBy(
            "value"
        ).create()
        pinned = spark.table(_TABLE)
        spark.sql(f"DELETE FROM {_TABLE} WHERE id = 2")
        assert _rows(spark) == {(1, "west"), (3, "east")}
        assert set(map(tuple, pinned.collect())) == {(1, "west"), (2, "west"), (3, "east")}


def test_sql_delete_quoted_tokens_and_comments(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, _ = mounted
    text = "semi; DELETE /* literal */ 'quoted' -- text"
    spark.createDataFrame([(7, text)], _DDL).writeTo(_TABLE).append()
    result = spark.sql(
        "/* DELETE FROM denied */ dElEtE /* target */ FROM `lab`.`sales`.`orders` "
        "WHERE /* predicate */ value = 'semi; DELETE /* literal */ ''quoted'' -- text'; -- tail"
    )
    assert result.collect() == [] and _rows(spark) == set(_INITIAL)


@pytest.mark.parametrize("change", ["snapshot", "schema", "spec"])
def test_delete_fails_if_bound_target_changes(
    mounted: tuple[SparkSession, NativeCatalog], monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    spark, catalog = mounted
    original = NativeCatalog.inspect
    changed = False

    def inspect_then_change(self: NativeCatalog, identifier: TableIdentifier) -> TableInspection:
        nonlocal changed
        head = original(self, identifier)
        if self == catalog and not changed:
            changed = True
            if change == "snapshot":
                spark.createDataFrame([(9, "later")], _DDL).writeTo(_TABLE).append()
            elif change == "schema":
                self.evolve_schema(
                    _NAME,
                    [{"op": "move_first", "column": "value"}],
                    expected_table_uuid=head["uuid"],
                    expected_snapshot_id=head["snapshot_id"],
                    expected_schema_id=head["schema_id"],
                    commit_id=uuid4(),
                )
            else:
                self.evolve_partition(
                    _NAME,
                    [{"op": "add", "name": "id_bucket", "source_column": "id", "transform": "bucket[8]"}],
                    expected_table_uuid=head["uuid"],
                    expected_snapshot_id=head["snapshot_id"],
                    expected_schema_id=head["schema_id"],
                    expected_spec_id=head["spec_id"],
                    commit_id=uuid4(),
                )
        return head

    monkeypatch.setattr(NativeCatalog, "inspect", inspect_then_change)
    with pytest.raises(IcebergConflict):
        spark.sql(f"DELETE FROM {_TABLE} WHERE id >= 2")
    assert changed
    assert spark.table(_TABLE).count() == (5 if change == "snapshot" else 4)
    assert len(catalog.inspect(_NAME)["history"]) == (2 if change == "snapshot" else 1)


def test_delete_precondition_checks_explicit_null_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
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
                spark.createDataFrame([(1, "later")], _DDL).writeTo(_TABLE).append()
            return head

        monkeypatch.setattr(NativeCatalog, "inspect", inspect_then_append)
        with pytest.raises(IcebergConflict):
            spark.sql(f"DELETE FROM {_TABLE}")
        assert _rows(spark) == {(1, "later")}


def test_native_delete_exact_guards_and_retry_after_later_commit(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    head = catalog.inspect(_NAME)
    operation = uuid4()

    def delete(predicate: str, expected_uuid: str = head["uuid"]) -> WriteReceipt:
        return catalog._row_mutation(
            spark.range(0)._frame,
            ("sales", "orders"),
            mode="delete",
            predicate=predicate,
            commit_id=operation,
            expected_table_uuid=expected_uuid,
            expected_snapshot_id=head["snapshot_id"],
            expected_schema_id=head["schema_id"],
            expected_spec_id=head["spec_id"],
            require_expected_snapshot=True,
        )

    with pytest.raises(IcebergConflict):
        delete("id = 2", str(uuid4()))
    receipt = delete("id = 2")
    assert isinstance(receipt, WriteReceipt) and receipt.status == "committed"
    spark.createDataFrame([(8, "later")], _DDL).writeTo(_TABLE).append()
    before = catalog.inspect(_NAME)
    replay = delete("id = 2")
    assert replay.status == "replayed" and replay.snapshot_id == receipt.snapshot_id
    assert catalog.inspect(_NAME) == before
    with pytest.raises(IcebergConflict):
        delete("id = 3")


@pytest.mark.parametrize(
    "query",
    [
        f"DELETE FROM {_TABLE} WHERE",
        f"DELETE FROM {_TABLE} WHERE id =",
        f"DELETE FROM {_TABLE} WHERE missing = 1",
        f"DELETE FROM {_TABLE} WHERE 1",
        f"DELETE FROM {_TABLE} WHERE id >= 2 LIMIT 1",
        f"DELETE FROM {_TABLE} WHERE id >= 2 ORDER BY id",
        f"DELETE FROM {_TABLE} WHERE id >= 2 RETURNING id",
        f"DELETE FROM {_TABLE} WHERE EXISTS (SELECT 1)",
        f"DELETE FROM {_TABLE} WHERE id IN (SELECT id FROM {_TABLE})",
        f"DELETE FROM {_TABLE} alias extra WHERE id = 1",
        f"DELETE FROM {_TABLE} USING {_TABLE} WHERE id = 1",
        f"DELETE FROM {_TABLE} WHERE id = 1; DELETE FROM {_TABLE}",
        f"DELETE FROM {_TABLE} WHERE id = 1;;",
        f"DELETE FROM {_TABLE} WHERE id = 1 /* unterminated",
        f"DELETE FROM {_TABLE} WHERE id = 1 /* outer /* nested */ */",
        f"DELETE FROM {_TABLE} WHERE value = 'unterminated",
        f"DELETE FROM {_TABLE} WHERE id = 1 @",
        "DELETE FROM `lab.sales.orders`",
    ],
)
def test_bad_delete_syntax_and_clause_injection_never_publish(
    mounted: tuple[SparkSession, NativeCatalog], query: str
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    files = set(catalog.root.rglob("*.parquet"))
    with pytest.raises((ValueError, NotImplementedError, QueryError)):
        spark.sql(query)
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == files


@pytest.mark.parametrize("predicate", ["id =", "missing = 1", "id = 2; DELETE FROM lab.sales.orders", "1"])
def test_bad_overwrite_predicate_never_publishes(mounted: tuple[SparkSession, NativeCatalog], predicate: str) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    files = set(catalog.root.rglob("*.parquet"))
    with pytest.raises((ValueError, QueryError)):
        _empty(spark).writeTo(_TABLE).overwrite(predicate)
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == files


def test_flat_primitive_data_and_typed_predicates_round_trip(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    day = date(2025, 1, 2)
    stamp = datetime(2025, 1, 2, 12, 30, tzinfo=timezone.utc)
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("small", pa.int32()),
            ("flag", pa.bool_()),
            ("real", pa.float32()),
            ("wide", pa.float64()),
            ("amount", pa.decimal128(10, 2)),
            ("day", pa.date32()),
            ("stamp", pa.timestamp("us", "UTC")),
            ("local_stamp", pa.timestamp("us")),
            ("payload", pa.binary()),
            ("value", pa.string()),
        ]
    )
    first = (1, 10, True, 1.5, 1.5, Decimal("12.34"), day, stamp, stamp.replace(tzinfo=None), b"\x00\xff", "one")
    second = (2, 20, False, 2.5, 2.5, Decimal("56.78"), day, stamp, stamp.replace(tzinfo=None), b"two", "two")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        # Spark's createDataFrame excludes top-level float32 input. Seed that
        # existing native Iceberg type directly, then mutate through Spark.
        data = pa.Table.from_pylist(
            [dict(zip(schema.names, row, strict=True)) for row in (first, second)], schema=schema
        )
        spark._session.createDataFrame(data).write.iceberg(
            _TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        before = catalog.inspect(_NAME)
        with pytest.raises(QueryError, match="Float32 scalar"):
            spark.table(_TABLE).filter(F.lit(False)).writeTo(_TABLE).overwrite(F.col("real") > 1)
        assert catalog.inspect(_NAME) == before
        predicate = (
            F.col("flag")
            & (F.col("small") == 10)
            & (F.col("wide") > 1)
            & (F.col("amount") == Decimal("12.34"))
            & (F.col("day") == day)
            & (F.col("stamp") == F.lit(stamp))
            & (F.col("local_stamp") == F.lit(stamp.replace(tzinfo=None)))
            & F.col("payload").isNotNull()
        )
        spark.table(_TABLE).filter(F.lit(False)).writeTo(_TABLE).overwrite(predicate)
        assert spark.table(_TABLE).toArrow().select(schema.names).equals(data.slice(1))
        assert catalog.inspect(_NAME)["format_version"] == 2


def test_row_mutations_require_permission_before_inspection_or_plan_submission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("Unauthorized mutation reached native planning or catalog inspection")

    monkeypatch.setattr(NativeCatalog, "inspect", unexpected)
    monkeypatch.setattr(Session, "_request", unexpected)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path))
        with pytest.raises(PermissionError):
            spark.range(1).writeTo(_TABLE).overwrite("missing > 0")
        with pytest.raises(PermissionError):
            spark.sql(f"DELETE FROM {_TABLE} WHERE missing > 0")


def test_remote_row_mutations_reject_before_network_or_plan_submission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("Remote row mutation reached native planning or network")

    monkeypatch.setattr(NativeCatalog, "inspect", unexpected)
    monkeypatch.setattr(Session, "_request", unexpected)
    monkeypatch.setattr(_dotnet._transport, "text_result", unexpected)
    remote = NativeCatalog(tmp_path, "remote", write_namespaces=frozenset({"sales"}), _remote_json="{}")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", remote)
        with pytest.raises(NotImplementedError, match="native S3"):
            spark.range(1).writeTo(_TABLE).overwrite(F.col("id") == 1)
        with pytest.raises(NotImplementedError, match="native S3"):
            spark.sql(f"UPDATE {_TABLE} SET id = 2 WHERE id = 1")
    readonly_remote = NativeCatalog(tmp_path, "remote", _remote_json="{}")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", readonly_remote)
        with pytest.raises(PermissionError):
            spark.range(1).writeTo(_TABLE).overwrite(F.col("id") == 1)
        with pytest.raises(PermissionError):
            spark.sql(f"UPDATE {_TABLE} SET id = 2 WHERE id = 1")
        with pytest.raises(PermissionError):
            spark.sql(f"DELETE FROM {_TABLE} WHERE id = 1")


@pytest.mark.parametrize("condition", ["true", " TrUe ", F.lit(True)])
def test_literal_true_keeps_existing_whole_table_path_including_remote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, condition: Column | str
) -> None:
    calls: list[dict[str, Any]] = []

    def publish(self: NativeCatalog, frame: object, identifier: tuple[str, ...], **kwargs: object) -> WriteReceipt:
        calls.append(kwargs)
        return WriteReceipt(str(uuid4()), None, str(kwargs["commit_id"]), 1, "committed")

    monkeypatch.setattr(NativeCatalog, "_write_from_spark", publish)
    remote = NativeCatalog(tmp_path, "remote", write_namespaces=frozenset({"sales"}), _remote_json="{}")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", remote)
        spark.range(1).writeTo(_TABLE).overwrite(condition)
    assert len(calls) == 1 and calls[0]["mode"] == "overwrite"


@pytest.mark.parametrize("condition", [True, False, 1, None, object()])
def test_overwrite_requires_column_or_sql_string(condition: object) -> None:
    with SparkSession.builder.create() as spark:
        with pytest.raises(TypeError, match="Column or SQL"):
            spark.range(1).writeTo(_TABLE).overwrite(cast(Column | str, condition))


@pytest.mark.parametrize("snapshot", [None, 42])
def test_sql_delete_wire_has_exact_guards_including_null(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, snapshot: int | None
) -> None:
    table_uuid = str(uuid4())
    requests: list[dict[str, Any]] = []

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
        requests.append(request)
        return WriteReceipt(table_uuid, snapshot, operation, 0, "committed")

    monkeypatch.setattr(NativeCatalog, "inspect", inspect)
    monkeypatch.setattr(_dotnet, "_receipt", receipt)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path, write_namespaces=["sales"]))
        spark.sql(f"DELETE FROM {_TABLE} WHERE id > 2; -- trailing comment")
    assert len(requests) == 1
    packet = requests[0]
    assert packet["action"] == "icebergRowMutation" and packet["mode"] == "delete"
    assert packet["predicate"] == "id > 2"
    assert packet["expectedTableUuid"] == table_uuid and packet["expectedSnapshotId"] == snapshot
    assert packet["expectedSchemaId"] == 7 and packet["expectedSpecId"] == 9
    assert packet["requireExpectedSnapshot"] is True
    assert packet["maxStageBytes"] == 1 << 30
    assert packet["root"] == str(tmp_path) and packet["writeNamespaces"] == ["sales"]
    assert UUID(packet["operationId"])


@pytest.mark.parametrize("predicate", [F.col("id") > 2, "id > 2"])
def test_overwrite_wire_keeps_source_plan_and_native_base_capture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, predicate: Column | str
) -> None:
    requests: list[dict[str, Any]] = []
    operation = uuid4()

    def receipt(request: dict[str, Any], op: str, context: str | None = None) -> WriteReceipt:
        requests.append(request)
        return WriteReceipt(str(uuid4()), 1, op, 3, "committed")

    def unexpected(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("WriterV2 captured the table base in Python")

    monkeypatch.setattr(_dotnet, "_receipt", receipt)
    monkeypatch.setattr(NativeCatalog, "inspect", unexpected)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", NativeCatalog.local(tmp_path, write_namespaces=["sales"]))
        frame = spark.range(3, 6)
        frame.writeTo(_TABLE).option("qengine.commit-id", operation).overwrite(predicate)
        expected_plan = spark._session._request("icebergRowMutation", frame._frame._plan)["plan"]
    packet = requests[0]
    assert packet["action"] == "icebergRowMutation" and packet["mode"] == "overwriteWhere"
    assert packet["plan"] == expected_plan
    assert packet["predicate"] == (predicate if isinstance(predicate, str) else predicate._expr)
    assert packet["operationId"] == str(operation) and packet["identifier"] == ("sales", "orders")
    assert packet["expectedTableUuid"] is None and packet["expectedSnapshotId"] is None
    assert packet["expectedSchemaId"] is None and packet["expectedSpecId"] is None
    assert packet["requireExpectedSnapshot"] is False


def test_row_mutation_stage_limit_cannot_publish(mounted: tuple[SparkSession, NativeCatalog]) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    files = set(catalog.root.rglob("*.parquet"))
    with pytest.raises(QueryError, match="stag|byte|limit"):
        catalog._row_mutation(
            spark.range(0)._frame,
            ("sales", "orders"),
            mode="delete",
            predicate="id >= 2",
            commit_id=uuid4(),
            expected_table_uuid=before["uuid"],
            expected_snapshot_id=before["snapshot_id"],
            expected_schema_id=before["schema_id"],
            expected_spec_id=before["spec_id"],
            require_expected_snapshot=True,
            max_stage_bytes=1,
        )
    assert catalog.inspect(_NAME) == before
    assert set(catalog.root.rglob("*.parquet")) == files


def test_writer_partition_declaration_and_invalid_operation_id_fail_before_publication(
    mounted: tuple[SparkSession, NativeCatalog],
) -> None:
    spark, catalog = mounted
    before = catalog.inspect(_NAME)
    with pytest.raises(ValueError, match="creation"):
        _empty(spark).writeTo(_TABLE).partitionedBy("id").overwrite("id = 1")
    with pytest.raises(ValueError):
        _empty(spark).writeTo(_TABLE).option("qengine.commit-id", "not-a-uuid").overwrite("id = 1")
    assert catalog.inspect(_NAME) == before
