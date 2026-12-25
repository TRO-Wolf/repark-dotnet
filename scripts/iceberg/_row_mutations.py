"""Small independent Spark/Iceberg reference checks for native row mutations."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from typing import Any, cast

from py4j.protocol import Py4JJavaError
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from repark_dotnet import QueryError
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession
from repark_dotnet.spark.sql import functions as NF

Row = tuple[int | None, str | None, int | None]
DDL = "id BIGINT, label STRING, amount BIGINT"
FIRST: list[Row] = [
    (1, "keep", 10),
    (2, "remove", 20),
    (2, "remove", 20),
    (3, None, 30),
    (4, "other", None),
    (5, "keep", None),
]


@dataclass(frozen=True)
class _Head:
    snapshot_id: int
    parent_id: int | None
    sequence: int
    operation: str
    snapshots: int


def _head(spark: SparkSession, name: str) -> _Head:
    assert spark._jvm is not None
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    snapshot = table.currentSnapshot()
    assert snapshot is not None
    parent = snapshot.parentId()
    snapshots = table.snapshots().iterator()
    count = 0
    while snapshots.hasNext():
        snapshots.next()
        count += 1
    return _Head(
        int(snapshot.snapshotId()),
        None if parent is None else int(parent),
        int(snapshot.sequenceNumber()),
        str(snapshot.operation()),
        count,
    )


def _data_files(spark: SparkSession, name: str) -> dict[str, int]:
    """Read Java Iceberg's live inventory without starting another Spark job."""
    assert spark._jvm is not None
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    tasks = table.newScan().planFiles()
    try:
        files: dict[str, int] = {}
        iterator = tasks.iterator()
        while iterator.hasNext():
            task = iterator.next()
            assert task.deletes().isEmpty(), "Native row mutations must publish copy-on-write data files"
            data = task.file()
            assert data.content().id() == 0
            files[str(data.path())] = int(data.recordCount())
        return files
    finally:
        tasks.close()


def _advance(before: _Head, after: _Head) -> None:
    assert after.snapshot_id != before.snapshot_id
    assert after.parent_id == before.snapshot_id
    assert after.sequence == before.sequence + 1
    assert after.snapshots == before.snapshots + 1


def _assert_rows(expected: Iterable[Row], actual: Iterable[Iterable[object]]) -> None:
    assert Counter(expected) == Counter(tuple(row) for row in actual)


def verify_row_mutations(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Compare native COW rows with Spark; preserve the known WriterV2 differences."""
    target, control = "lab.ns.native_row_mutations", "lab.ns.spark_row_mutations_control"
    spark = spark.newSession()
    for name in (target, control):
        spark.sql(
            f"CREATE TABLE {name} ({DDL}) USING iceberg "
            "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='copy-on-write', "
            "'write.distribution-mode'='none')"
        )
        spark.createDataFrame(FIRST, DDL).coalesce(1).writeTo(name).append()
        assert list(_data_files(spark, name).values()) == [len(FIRST)]

    deleted = [row for row in FIRST if row[1] != "remove"]
    replacement: list[Row] = [(7, "keep", 70), (7, "keep", 70)]
    partial = [row for row in deleted if row[1] != "keep"] + replacement
    string_rows: list[Row] = [(8, "other", 80)]
    after_string = [row for row in partial if row[1] != "other"] + string_rows
    whole: list[Row] = [(9, "all", 90), (10, None, None)]
    outside: list[Row] = [(-1, "outside", -10)]
    native_revisions = [("initial", _head(spark, target), FIRST)]
    spark_revisions = [("initial", _head(spark, control), FIRST)]
    rejection_errors: dict[str, str] = {}

    with NativeSparkSession.builder.appName("iceberg-native-row-mutations").create() as native:
        native.register_catalog("lab", catalog)
        pins = [native.table(target)]

        def native_revision(label: str, expected: list[Row], *, rewrites: dict[str, int] | None = None) -> None:
            nonlocal spark
            # Drop JDBC readers held before the foreign native commit.
            spark = spark.newSession()
            after = _head(spark, target)
            _advance(native_revisions[-1][1], after)
            files = _data_files(spark, target)
            assert sum(files.values()) == len(expected)
            if rewrites is not None:
                assert files.keys().isdisjoint(rewrites), "The mixed source file must be replaced"
            native_revisions.append((label, after, expected))
            pins.append(native.table(target))

        old_files = _data_files(spark, target)
        native.sql(f"DELETE FROM {target} WHERE label = 'remove'")
        native_revision("delete_where", deleted, rewrites=old_files)
        spark.sql(f"DELETE FROM {control} WHERE label = 'remove'")
        after = _head(spark, control)
        _advance(spark_revisions[-1][1], after)
        spark_revisions.append(("delete_where", after, deleted))
        delete_reference = f"SELECT id, label, amount FROM {control} VERSION AS OF {after.snapshot_id}"

        # Iceberg's filter overwrite cannot replace only part of one data file.
        # Native COW deliberately supports it, retaining SQL UNKNOWN/null rows.
        before = _head(spark, control)
        try:
            spark.createDataFrame(replacement, DDL).coalesce(1).writeTo(control).overwrite(F.col("label") == "keep")
        except Py4JJavaError as exc:
            marker = "Cannot delete file where some, but not all, rows match filter"
            assert marker in str(exc)
            rejection_errors["spark_partial_file"] = marker
        else:
            raise AssertionError("Spark/Iceberg must reject a partial-file filter overwrite")
        assert _head(spark, control) == before
        old_files = _data_files(spark, target)
        assert len(old_files) == 1
        native.createDataFrame(replacement, DDL).writeTo(target).overwrite(NF.col("label") == "keep")
        native_revision("column_partial_overwrite", partial, rewrites=old_files)

        # PySpark resolves a raw string as a column name, whereas native accepts
        # a SQL predicate. Use Spark SQL below as the independent row reference.
        try:
            spark.createDataFrame(string_rows, DDL).writeTo(control).overwrite(cast(Any, "label = 'other'"))
        except AnalysisException as exc:
            error_class = exc.getErrorClass()
            assert error_class == "UNRESOLVED_COLUMN.WITH_SUGGESTION"
            rejection_errors["spark_sql_string"] = error_class
        else:
            raise AssertionError("PySpark must interpret the raw predicate string as a column name")
        assert _head(spark, control) == before
        native.createDataFrame(string_rows, DDL).writeTo(target).overwrite("label = 'other'")
        native_revision("string_partial_overwrite", after_string)

        # A whole-file predicate is supported by both writers and converges the
        # two tables after the native-only partial replacements.
        native.createDataFrame(whole, DDL).writeTo(target).overwrite(NF.col("id") >= 0)
        native_revision("whole_file_overwrite", whole)
        spark.createDataFrame(whole, DDL).coalesce(1).writeTo(control).overwrite(F.col("id") >= 0)
        after = _head(spark, control)
        _advance(spark_revisions[-1][1], after)
        spark_revisions.append(("whole_file_overwrite", after, whole))
        current = spark.sql(
            f"SELECT 0 AS writer, * FROM {target} UNION ALL SELECT 1 AS writer, * FROM {control}"
        ).collect()
        for writer in (0, 1):
            _assert_rows(whole, (tuple(row)[1:] for row in current if row.writer == writer))

        unchanged = _head(spark, target)
        for label, invalid in (("false", outside), ("unknown", [(None, "null-key", 11)])):
            try:
                native.createDataFrame(invalid, DDL).writeTo(target).overwrite(NF.col("id") >= 0)
            except QueryError as exc:
                assert exc.code == "invalid_query"
                assert "predicate" in str(exc).lower()
                rejection_errors[f"native_incoming_{label}"] = str(exc)
            else:
                raise AssertionError("Every incoming row must satisfy the native overwrite predicate")
            spark = spark.newSession()
            assert _head(spark, target) == unchanged
            _assert_rows(whole, native.table(target).collect())

        # Spark 4.1.4/Iceberg 1.12.0 accepts incoming data outside the predicate.
        # Record that behavior rather than incorrectly claiming API parity.
        spark.createDataFrame(outside, DDL).coalesce(1).writeTo(control).overwrite(F.col("id") >= 0)
        after = _head(spark, control)
        _advance(spark_revisions[-1][1], after)
        spark_revisions.append(("outside_incoming_accepted", after, outside))

        native.sql(f"DELETE FROM {target}")
        native_revision("delete_all", [])
        spark.sql(f"DELETE FROM {control}")
        after = _head(spark, control)
        _advance(spark_revisions[-1][1], after)
        spark_revisions.append(("delete_all", after, []))
        for pin, (_, _, expected) in zip(pins, native_revisions, strict=True):
            _assert_rows(expected, pin.collect())

    partial_reference = (
        f"SELECT * FROM ({delete_reference}) WHERE NOT (label = 'keep') OR (label = 'keep') IS NULL "
        "UNION ALL SELECT * FROM VALUES (7, 'keep', 70), (7, 'keep', 70) AS incoming(id, label, amount)"
    )
    string_reference = (
        f"SELECT * FROM ({partial_reference}) WHERE NOT (label = 'other') OR (label = 'other') IS NULL "
        "UNION ALL SELECT * FROM VALUES (8, 'other', 80) AS incoming(id, label, amount)"
    )
    checks: list[tuple[str, str, list[Row]]] = []
    for name, revisions in ((target, native_revisions), (control, spark_revisions)):
        for label, head, expected in revisions:
            checks.append((f"{name}/{label}", f"SELECT * FROM {name} VERSION AS OF {head.snapshot_id}", expected))
        checks.append((f"{name}/current", f"SELECT * FROM {name}", []))
    checks.extend(
        [
            ("spark_logical_partial", partial_reference, partial),
            ("spark_logical_string", string_reference, after_string),
        ]
    )
    # One Spark action checks both complete histories, current heads, and the
    # SQL reference for the replacements that WriterV2 cannot perform.
    actual: dict[int, list[Row]] = {index: [] for index in range(len(checks))}
    rows = spark.sql(
        " UNION ALL ".join(
            f"SELECT {index} AS probe, id, label, amount FROM ({query})" for index, (_, query, _) in enumerate(checks)
        )
    ).collect()
    for row in rows:
        actual[row.probe].append((row.id, row.label, row.amount))
    for index, (label, _, expected) in enumerate(checks):
        assert Counter(actual[index]) == Counter(expected), label

    return {
        "table": target,
        "spark_control": control,
        "initial_mixed_file_rows": len(FIRST),
        "native_snapshots": [
            {"case": label, **asdict(head), "rows": len(expected)} for label, head, expected in native_revisions
        ],
        "spark_snapshots": [
            {"case": label, **asdict(head), "rows": len(expected)} for label, head, expected in spark_revisions
        ],
        "expected_rows": {label: expected for label, _, expected in native_revisions},
        "spark_logical_reference": {"partial_overwrite": partial_reference, "string_overwrite": string_reference},
        "rejections": rejection_errors,
        "differences": {
            "partial_file_overwrite": "Spark rejects; native rewrites matching rows and retains nonmatching/null rows",
            "sql_string_predicate": "PySpark resolves strings as column names; native parses a SQL predicate",
            "outside_incoming": "Spark accepts; native rejects FALSE and UNKNOWN predicate results atomically",
        },
        "copy_on_write": True,
        "pinned_and_spark_historical_readback": True,
        "snapshot_operation_names_compared": False,
    }
