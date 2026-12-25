"""Independent Spark SQL reference for native Iceberg MERGE INTO."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession

Row = tuple[int | str | None, int | None, int]
SourceRow = tuple[int | str | None, int | None, int, str]
TOTALS = ("total-data-files", "total-records", "total-files-size", "total-delete-files")
DELTAS = (
    "added-data-files",
    "deleted-data-files",
    "added-records",
    "deleted-records",
    "added-files-size",
    "removed-files-size",
)
MIXED = (
    "MERGE INTO {target} AS t USING {source} AS s ON t.id = s.id "
    "WHEN MATCHED AND s.action = 'delete' THEN DELETE "
    "WHEN MATCHED AND s.action = 'update' THEN UPDATE SET part = t.part + s.part, value = t.part + s.value "
    "WHEN NOT MATCHED AND s.action = 'insert' THEN INSERT (id, value, part) VALUES (s.id, s.value, s.part)"
)
SIMPLE = (
    "MERGE INTO {target} AS t USING {source} AS s ON t.id = s.id "
    "WHEN MATCHED THEN UPDATE SET part = s.part, value = s.value "
    "WHEN NOT MATCHED THEN INSERT (id, value, part) VALUES (s.id, s.value, s.part)"
)
FIRST: list[Row] = [
    (None, 90, 1),
    (1, 10, 1),
    (2, 20, 1),
    (3, 30, 1),
    (101, 1010, 2),
    (102, 1020, 2),
    (102, 1020, 2),
    (104, 1040, 2),
    (201, 2010, 3),
    (202, 2020, 3),
    (203, 2030, 3),
    (204, 2040, 3),
]
INCOMING: list[SourceRow] = [
    (1, 100, 11, "delete"),
    (2, 200, 12, "update"),
    (3, 300, 13, "ignore"),
    (4, 400, 4, "insert"),
    (5, 500, 5, "ignore"),
    (None, 900, 4, "insert"),
]
MERGED: list[Row] = [row for row in FIRST if row[0] not in (1, 2)] + [(2, 201, 13), (4, 400, 4), (None, 900, 4)]


@dataclass(frozen=True)
class _File:
    rows: int
    bytes: int
    partition: int
    sha256: str


@dataclass(frozen=True)
class _State:
    snapshot_id: int
    parent_id: int | None
    sequence: int
    operation: str
    history: list[int]
    summary: dict[str, int]
    files: dict[str, _File]


def _inspect(catalog: NativeCatalog, spark: SparkSession, name: str) -> _State:
    """Inventory Java Iceberg files and lineage without scheduling Spark jobs."""
    assert spark._jvm is not None
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    assert table.operations().current().formatVersion() == 2
    spec = table.spec()
    assert spec.specId() == 0 and spec.fields().size() == 1
    field = spec.fields().get(0)
    assert (field.sourceId(), field.fieldId(), field.name(), str(field.transform())) == (3, 1000, "part", "identity")
    snapshot = table.currentSnapshot()
    assert snapshot is not None
    parent = snapshot.parentId()
    history: list[int] = []
    entries = table.history().iterator()
    while entries.hasNext():
        history.append(int(entries.next().snapshotId()))
    summary = {key: int(snapshot.summary().get(key) or 0) for key in TOTALS + DELTAS}
    long_class = spark._jvm.java.lang.Class.forName("java.lang.Long")
    files: dict[str, _File] = {}
    tasks = table.newScan().planFiles()
    try:
        iterator = tasks.iterator()
        while iterator.hasNext():
            task = iterator.next()
            assert task.deletes().isEmpty(), "MERGE must publish copy-on-write data files"
            data = task.file()
            assert data.content().id() == 0 and data.specId() == 0
            location = str(data.path())
            parsed = urlsplit(location)
            assert parsed.scheme == "file" and not parsed.netloc and not parsed.query and not parsed.fragment
            path = Path(unquote(parsed.path)).resolve(strict=True)
            assert path.is_relative_to((catalog.root / "warehouse").resolve())
            assert path.stat().st_size == int(data.fileSizeInBytes())
            files[location] = _File(
                int(data.recordCount()),
                int(data.fileSizeInBytes()),
                int(data.partition().get(0, long_class)),
                sha256(path.read_bytes()).hexdigest(),
            )
    finally:
        tasks.close()
    assert summary["total-data-files"] == len(files)
    assert summary["total-records"] == sum(file.rows for file in files.values())
    assert summary["total-files-size"] == sum(file.bytes for file in files.values())
    assert summary["total-delete-files"] == 0
    return _State(
        int(snapshot.snapshotId()),
        None if parent is None else int(parent),
        int(snapshot.sequenceNumber()),
        str(snapshot.operation()),
        history,
        summary,
        files,
    )


def _advance(before: _State, after: _State, rows: int, *, empty: bool = False) -> None:
    assert after.snapshot_id != before.snapshot_id and after.parent_id == before.snapshot_id
    assert after.sequence == before.sequence + 1 and after.operation == "overwrite"
    assert after.history == [*before.history, after.snapshot_id]
    assert after.summary["total-records"] == rows
    for path in before.files.keys() & after.files.keys():
        assert before.files[path] == after.files[path], "Retained file bytes must be unchanged"
    removed = [before.files[path] for path in before.files.keys() - after.files.keys()]
    added = [after.files[path] for path in after.files.keys() - before.files.keys()]
    if empty:
        assert not removed and not added
    else:
        assert removed and added
    assert after.summary["added-data-files"] == len(added)
    assert after.summary["deleted-data-files"] == len(removed)
    assert after.summary["added-records"] == sum(file.rows for file in added)
    assert after.summary["deleted-records"] == sum(file.rows for file in removed)
    assert after.summary["added-files-size"] == sum(file.bytes for file in added)
    assert after.summary["removed-files-size"] == sum(file.bytes for file in removed)


def _create(spark: SparkSession, name: str, key_type: str, rows: list[Row], *, ranges: int = 1) -> None:
    ddl = f"id {key_type}, value BIGINT, part BIGINT"
    spark.sql(
        f"CREATE TABLE {name} ({ddl}) USING iceberg PARTITIONED BY (part) "
        "TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='copy-on-write', 'write.distribution-mode'='none')"
    )
    spark.createDataFrame(rows, ddl).repartitionByRange(ranges, "part").writeTo(name).append()


def _source(spark: SparkSession, name: str, key_type: str, rows: list[SourceRow]) -> None:
    ddl = f"id {key_type}, value BIGINT, part BIGINT, action STRING"
    spark.sql(f"CREATE TABLE {name} ({ddl}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    spark.createDataFrame(rows, ddl).coalesce(1).writeTo(name).append()


def _metadata(spark: SparkSession, revisions: dict[str, list[tuple[str, _State, list[Row]]]]) -> None:
    queries = []
    for writer, name in enumerate(revisions):
        queries.extend(
            [
                f"SELECT {writer} AS writer, 'snapshots' AS kind, snapshot_id, parent_id, operation, summary, "
                "CAST(NULL AS STRING) AS file_path, CAST(NULL AS BIGINT) AS record_count, "
                "CAST(NULL AS BIGINT) AS file_size_in_bytes, CAST(NULL AS INT) AS content, "
                f"CAST(NULL AS BIGINT) AS partition_value FROM {name}.snapshots",
                f"SELECT {writer}, 'history', snapshot_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL "
                f"FROM {name}.history",
                f"SELECT {writer}, 'files', NULL, NULL, NULL, NULL, file_path, record_count, file_size_in_bytes, "
                f"content, partition.part FROM {name}.files",
            ]
        )
    rows = spark.sql(" UNION ALL ".join(queries)).collect()
    for writer, states in enumerate(revisions.values()):
        own = [row for row in rows if row.writer == writer]
        snapshots = {row.snapshot_id: row for row in own if row.kind == "snapshots"}
        assert snapshots.keys() == {state.snapshot_id for _, state, _ in states}
        assert Counter(row.snapshot_id for row in own if row.kind == "history") == Counter(snapshots.keys())
        for _, state, _ in states:
            row = snapshots[state.snapshot_id]
            assert row.parent_id == state.parent_id and row.operation == state.operation
            assert {key: int(row.summary.get(key, 0)) for key in TOTALS + DELTAS} == state.summary
        assert {
            row.file_path: (row.record_count, row.file_size_in_bytes, row.content, row.partition_value)
            for row in own
            if row.kind == "files"
        } == {path: (file.rows, file.bytes, 0, file.partition) for path, file in states[-1][1].files.items()}


def verify_sql_merge(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Execute identical MERGE SQL through Spark JDBC and native C# targets."""
    spark = spark.newSession()
    target, control, source = "lab.ns.native_sql_merge", "lab.ns.spark_sql_merge_control", "lab.ns.sql_merge_source"
    cases = [("bigint", target, control, source, "BIGINT", FIRST, INCOMING, MERGED, MIXED)]
    for kind, one, two in (("int", 1, 2), ("string", "a", "b")):
        first: list[Row] = [(one, 10, 1), (None, 20, 1)]
        incoming: list[SourceRow] = [(one, 100, 2, "update"), (None, 200, 3, "insert"), (two, 300, 4, "insert")]
        expected: list[Row] = [(one, 100, 2), (None, 20, 1), (None, 200, 3), (two, 300, 4)]
        cases.append(
            (
                kind,
                f"{target}_{kind}",
                f"{control}_{kind}",
                f"{source}_{kind}",
                kind.upper(),
                first,
                incoming,
                expected,
                SIMPLE,
            )
        )
    revisions: dict[str, list[tuple[str, _State, list[Row]]]] = {}
    for kind, own, reference, incoming_name, key_type, first, incoming, _, _ in cases:
        _source(spark, incoming_name, key_type, incoming)
        for name in (own, reference):
            _create(spark, name, key_type, first, ranges=3 if kind == "bigint" else 1)
            state = _inspect(catalog, spark, name)
            assert state.sequence == 1 and state.parent_id is None and state.history == [state.snapshot_id]
            revisions[name] = [("initial", state, first)]
        if kind == "bigint":
            assert sorted((file.partition, file.rows) for file in state.files.values()) == [(1, 4), (2, 4), (3, 4)]
    duplicate_source, no_match_source = f"{source}_duplicate", f"{source}_no_match"
    _source(spark, duplicate_source, "BIGINT", [(2, 21, 1, "update"), (2, 22, 1, "update")])
    _source(spark, no_match_source, "BIGINT", [(999, 0, 0, "ignore")])
    duplicate_sql = (
        "MERGE INTO {target} AS t USING " + duplicate_source + " AS s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET value = s.value"
    )
    failures: dict[str, str] = {}
    differences: dict[str, str] = {}
    with NativeSparkSession.builder.appName("iceberg-native-sql-merge").create() as native:
        native.register_catalog("lab", catalog)
        pins = {own: [native.table(own)] for _, own, _, _, _, _, _, _, _ in cases}
        for _, own, reference, incoming_name, _, _, _, expected, statement in cases:
            native.sql(statement.format(target=own, source=incoming_name))
            spark = spark.newSession()
            spark.sql(statement.format(target=reference, source=incoming_name))
            for name in (own, reference):
                after = _inspect(catalog, spark, name)
                _advance(revisions[name][-1][1], after, len(expected))
                revisions[name].append(("merge", after, expected))
            pins[own].append(native.table(own))

        for writer, name in (("native", target), ("spark", control)):
            before = _inspect(catalog, spark, name)
            try:
                if writer == "native":
                    native.sql(duplicate_sql.format(target=name))
                else:
                    spark.sql(duplicate_sql.format(target=name))
            except Exception as error:
                message = str(error)
                marker = "Multiple MERGE source rows" if writer == "native" else "[MERGE_CARDINALITY_VIOLATION]"
                assert marker in message, message
                failures[writer] = message[message.index(marker) :].splitlines()[0]
            else:
                raise AssertionError(f"{writer} must reject multiple source matches for one target row")
            spark = spark.newSession()
            assert _inspect(catalog, spark, name) == before, "Rejected MERGE must preserve the complete target state"

        no_match_sql = MIXED.format(target="{target}", source=no_match_source)
        native.sql(no_match_sql.format(target=target))
        spark = spark.newSession()
        spark.sql(no_match_sql.format(target=control))
        assert _inspect(catalog, spark, target) == revisions[target][-1][1]
        after = _inspect(catalog, spark, control)
        if after != revisions[control][-1][1]:
            _advance(revisions[control][-1][1], after, len(MERGED), empty=True)
            revisions[control].append(("no_match_empty_overwrite", after, MERGED))
            differences["no_match"] = "Spark publishes an empty overwrite snapshot; native preserves its head"
        for _, own, _, _, _, _, _, expected, _ in cases:
            for pin, (_, _, historical) in zip(pins[own], revisions[own], strict=True):
                assert Counter(tuple(row) for row in pin.collect()) == Counter(historical)
            assert Counter(tuple(row) for row in native.sql(f"SELECT * FROM {own}").collect()) == Counter(expected)

    _metadata(spark, revisions)
    checks = []
    for name, states in revisions.items():
        for label, state, expected in states:
            checks.append((name, label, state, expected, f"{name} VERSION AS OF {state.snapshot_id}"))
        checks.append((name, "current", states[-1][1], states[-1][2], name))
    actual: dict[int, list[tuple[str | None, int | None, int]]] = {index: [] for index in range(len(checks))}
    physical: dict[int, dict[str, list[tuple[str | None, int | None, int]]]] = {
        index: {} for index in range(len(checks))
    }
    # Cast only the combined proof projection, so INT/BIGINT/STRING keys can
    # share one Spark action while the MERGE itself compares exact key types.
    for row in spark.sql(
        " UNION ALL ".join(
            f"SELECT {index} AS probe, CAST(id AS STRING) AS id, value, part, _file AS file_path FROM {query}"
            for index, (_, _, _, _, query) in enumerate(checks)
        )
    ).collect():
        item = (row.id, row.value, row.part)
        actual[row.probe].append(item)
        physical[row.probe].setdefault(row.file_path, []).append(item)
    for index, (name, label, state, expected, _) in enumerate(checks):
        assert Counter(actual[index]) == Counter(
            (None if key is None else str(key), value, part) for key, value, part in expected
        ), f"{name}/{label}"
        assert {path: len(rows) for path, rows in physical[index].items()} == {
            path: file.rows for path, file in state.files.items()
        }
        for path, rows in physical[index].items():
            assert all(row[2] == state.files[path].partition for row in rows)
        if name in (target, control) and label == "initial":
            touched = {path for path, file in state.files.items() if file.partition == 1}
            after = revisions[name][1][1]
            assert state.files.keys() - after.files.keys() == touched, (
                "Only the matching partition file may be replaced"
            )
            assert len(state.files.keys() & after.files.keys()) == 2

    return {
        "table": target,
        "spark_control": control,
        "source": source,
        "sql": {
            "conditional": MIXED,
            "unconditional_insert": SIMPLE,
            "duplicate": duplicate_sql,
            "no_match": no_match_sql,
        },
        "key_types": [kind for kind, *_ in cases],
        "native_snapshots": [
            {"case": label, **asdict(state), "rows": len(rows)} for label, state, rows in revisions[target]
        ],
        "spark_snapshots": [
            {"case": label, **asdict(state), "rows": len(rows)} for label, state, rows in revisions[control]
        ],
        "expected_rows": {label: rows for label, _, rows in revisions[target]},
        "preserved_files": sorted(revisions[target][0][1].files.keys() & revisions[target][1][1].files.keys()),
        "same_spark_and_native_sql": True,
        "conditional_update_delete_insert": True,
        "simultaneous_original_row_assignments": True,
        "null_key_does_not_match": True,
        "identity_partition_move": True,
        "disjoint_files_preserved": True,
        "duplicate_source_rejected_without_commit": failures,
        "native_no_match_preserves_head": True,
        "java_inventory_and_metadata_totals": True,
        "spark_sql_current_and_historical_rows": True,
        "physical_rows_match_manifest_partitions": True,
        "pinned_native_rows": True,
        "differences": differences,
    }
