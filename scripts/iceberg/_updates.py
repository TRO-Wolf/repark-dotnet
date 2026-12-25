"""Independent Spark SQL reference for file-preserving native Iceberg UPDATE."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession

Row = tuple[int, int | None, int | None, str | None, int]
DDL = "id BIGINT, amount BIGINT, other BIGINT, label STRING, part BIGINT"
FIRST: list[Row] = [
    (1, 10, 100, "keep", 1),
    (2, 20, 200, "swap", 1),
    (3, None, 300, None, 1),
    (4, 40, None, "keep", 1),
    (101, 1010, 10100, "keep", 2),
    (102, 1020, 10200, "swap", 2),
    (102, 1020, 10200, "swap", 2),
    (104, None, 10400, None, 2),
    (201, 2010, 20100, "high", 3),
    (202, None, 20200, None, 3),
    (203, 2030, None, "high", 3),
    (204, 2040, 20400, "high", 3),
]
TOTALS = ("total-data-files", "total-records", "total-files-size", "total-delete-files")
DELTAS = (
    "added-data-files",
    "deleted-data-files",
    "added-records",
    "deleted-records",
    "added-files-size",
    "removed-files-size",
)


@dataclass(frozen=True)
class _File:
    rows: int
    bytes: int
    partition: int
    lower_id: int
    upper_id: int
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
    """Inventory Java Iceberg files, partitions, bytes, and lineage without Spark jobs."""
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = ice.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    assert table.operations().current().formatVersion() == 2
    spec = table.spec()
    assert spec.specId() == 0 and spec.fields().size() == 1
    field = spec.fields().get(0)
    assert (field.sourceId(), field.fieldId(), field.name(), str(field.transform())) == (5, 1000, "part", "identity")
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
    tasks = table.newScan().includeColumnStats().planFiles()
    try:
        iterator = tasks.iterator()
        while iterator.hasNext():
            task = iterator.next()
            assert task.deletes().isEmpty(), "UPDATE must publish copy-on-write data files"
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
                int(ice.types.Conversions.fromByteBuffer(ice.types.Types.LongType.get(), data.lowerBounds().get(1))),
                int(ice.types.Conversions.fromByteBuffer(ice.types.Types.LongType.get(), data.upperBounds().get(1))),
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


def _advance(before: _State, after: _State, *, empty: bool = False) -> None:
    assert after.snapshot_id != before.snapshot_id and after.parent_id == before.snapshot_id
    assert after.sequence == before.sequence + 1 and after.operation == "overwrite"
    assert after.history == [*before.history, after.snapshot_id]
    assert after.summary["total-records"] == before.summary["total-records"] == len(FIRST)
    for path in before.files.keys() & after.files.keys():
        assert before.files[path] == after.files[path], "Retained files and their bytes must be unchanged"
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


def _metadata(spark: SparkSession, revisions: dict[str, list[tuple[str, _State, list[Row]]]]) -> None:
    """Check both tables' complete metadata histories in one Spark action."""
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


def _matches_swap(row: Row) -> bool:
    return (row[3] == "swap" or row[0] == 4) and row[0] < 200


def _matches_move(row: Row) -> bool:
    return row[0] in (2, 3)


def verify_updates(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Run identical UPDATE SQL on independent native and Spark JDBC tables."""
    target, control = "lab.ns.native_updates", "lab.ns.spark_updates_control"
    spark = spark.newSession()
    revisions: dict[str, list[tuple[str, _State, list[Row]]]] = {}
    for name in (target, control):
        spark.sql(
            f"CREATE TABLE {name} ({DDL}) USING iceberg PARTITIONED BY (part) "
            "TBLPROPERTIES ('format-version'='2', 'write.update.mode'='copy-on-write', "
            "'write.distribution-mode'='none')"
        )
        spark.createDataFrame(FIRST, DDL).repartitionByRange(3, "id").writeTo(name).append()
        initial = _inspect(catalog, spark, name)
        assert sorted((file.lower_id, file.upper_id, file.rows, file.partition) for file in initial.files.values()) == [
            (1, 4, 4, 1),
            (101, 104, 4, 2),
            (201, 204, 4, 3),
        ]
        assert initial.sequence == 1 and initial.parent_id is None and initial.history == [initial.snapshot_id]
        revisions[name] = [("initial", initial, FIRST)]

    swapped: list[Row] = [(row[0], row[2], row[1], "swapped", row[4]) if _matches_swap(row) else row for row in FIRST]
    moved: list[Row] = [
        (row[0], None if row[1] is None else row[1] + 5, row[2], None, row[4] + 10) if _matches_move(row) else row
        for row in swapped
    ]
    steps = [
        (
            "simultaneous_swap",
            "UPDATE {target} SET amount = other, other = amount, label = 'swapped' "
            "WHERE (label = 'swap' OR id = 4) AND id < 200",
            swapped,
        ),
        (
            "arithmetic_identity_partition_move",
            "UPDATE {target} SET part = part + 10, amount = amount + 5, label = NULL WHERE id = 2 OR id = 3",
            moved,
        ),
    ]
    no_match = "UPDATE {target} SET amount = amount + 1, label = 'no-match' WHERE id = 999 AND label IS NULL"
    with NativeSparkSession.builder.appName("iceberg-native-updates").create() as native:
        native.register_catalog("lab", catalog)
        pins = [native.table(target)]
        for label, statement, expected in steps:
            native.sql(statement.format(target=target))
            # Release JDBC readers before inspecting the foreign native commit.
            spark = spark.newSession()
            spark.sql(statement.format(target=control))
            for name in (target, control):
                after = _inspect(catalog, spark, name)
                _advance(revisions[name][-1][1], after)
                revisions[name].append((label, after, expected))
            pins.append(native.table(target))

        native.sql(no_match.format(target=target))
        spark = spark.newSession()
        spark.sql(no_match.format(target=control))
        assert _inspect(catalog, spark, target) == revisions[target][-1][1], (
            "Native no-match UPDATE must preserve head, history, files, and totals"
        )
        # Spark 4.1/Iceberg 1.12 publishes an empty overwrite for this same SQL.
        # Its rows/files/totals agree; native deliberately avoids that snapshot.
        after_no_match = _inspect(catalog, spark, control)
        _advance(revisions[control][-1][1], after_no_match, empty=True)
        revisions[control].append(("no_match_empty_overwrite", after_no_match, moved))
        for pin, (_, _, expected) in zip(pins, revisions[target], strict=True):
            assert Counter(tuple(row) for row in pin.collect()) == Counter(expected)
        assert Counter(tuple(row) for row in native.sql(f"SELECT * FROM {target}").collect()) == Counter(moved)

    _metadata(spark, revisions)
    checks = []
    for name, states in revisions.items():
        for label, state, expected in states:
            checks.append((name, label, state, expected, f"{name} VERSION AS OF {state.snapshot_id}"))
        checks.append((name, "current", states[-1][1], moved, name))
    # One action checks both complete histories and associates physical rows
    # with Java's manifest partition and file inventory for every snapshot.
    actual: dict[int, list[Row]] = {index: [] for index in range(len(checks))}
    physical: dict[int, dict[str, list[Row]]] = {index: {} for index in range(len(checks))}
    for row in spark.sql(
        " UNION ALL ".join(
            f"SELECT {index} AS probe, id, amount, other, label, part, _file AS file_path FROM {source}"
            for index, (_, _, _, _, source) in enumerate(checks)
        )
    ).collect():
        item = (row.id, row.amount, row.other, row.label, row.part)
        actual[row.probe].append(item)
        physical[row.probe].setdefault(row.file_path, []).append(item)
    for index, (name, label, state, expected, _) in enumerate(checks):
        assert Counter(actual[index]) == Counter(expected), f"{name}/{label}"
        assert {path: len(rows) for path, rows in physical[index].items()} == {
            path: file.rows for path, file in state.files.items()
        }
        for path, rows in physical[index].items():
            assert all(row[4] == state.files[path].partition for row in rows)
        if label in ("initial", "simultaneous_swap"):
            step = 0 if label == "initial" else 1
            matches = (_matches_swap, _matches_move)[step]
            touched = {path for path, rows in physical[index].items() if any(matches(row) for row in rows)}
            after = revisions[name][step + 1][1]
            assert state.files.keys() - after.files.keys() == touched, "Only files with matching rows may be replaced"
            assert state.files.keys() - touched, "Each UPDATE must retain disjoint files"

    return {
        "table": target,
        "spark_control": control,
        "sql": {label: statement for label, statement, _ in steps} | {"no_match": no_match},
        "partition_transform": "identity",
        "partition_field": "part",
        "initial_disjoint_file_ranges": [[1, 4], [101, 104], [201, 204]],
        "native_snapshots": [
            {"case": label, **asdict(state), "rows": len(rows)} for label, state, rows in revisions[target]
        ],
        "spark_snapshots": [
            {"case": label, **asdict(state), "rows": len(rows)} for label, state, rows in revisions[control]
        ],
        "expected_rows": {label: rows for label, _, rows in revisions[target]},
        "preserved_files": {
            label: sorted(before.files.keys() & after.files.keys())
            for (_, before, _), (label, after, _) in zip(revisions[target], revisions[target][1:])
        },
        "no_match_snapshot_ids": {name: states[-1][1].snapshot_id for name, states in revisions.items()},
        "same_spark_and_native_sql": True,
        "simultaneous_assignments_and_nulls": True,
        "identity_partition_move": True,
        "java_inventory_and_metadata_totals": True,
        "spark_sql_current_and_historical_rows": True,
        "physical_rows_match_manifest_partitions": True,
        "pinned_native_rows": True,
        "native_no_match_preserves_head": True,
        "spark_no_match_empty_overwrite": True,
        "differences": {"no_match": "Spark publishes an empty overwrite snapshot; native preserves its head"},
    }
