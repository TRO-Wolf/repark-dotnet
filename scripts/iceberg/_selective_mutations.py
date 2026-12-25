"""Independent Java/Spark proof of file-preserving native row mutations."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession
from repark_dotnet.spark.sql import functions as NF

Row = tuple[int | None, str | None, int | None]
DDL = "id BIGINT, label STRING, amount BIGINT"
FIRST: list[Row] = [
    (1, "low", 10),
    (2, "low", 20),
    (3, None, 30),
    (4, "low", None),
    (101, "middle", 1010),
    (102, "middle", 1020),
    (102, "middle", 1020),
    (104, None, 1040),
    (201, "high", 2010),
    (202, "high", 2020),
    (203, "high", 2030),
    (204, "high", 2040),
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
    """Use the Java Iceberg scan, snapshot, and history APIs without Spark jobs."""
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = ice.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    snapshot = table.currentSnapshot()
    assert snapshot is not None
    parent = snapshot.parentId()
    history: list[int] = []
    entries = table.history().iterator()
    while entries.hasNext():
        history.append(int(entries.next().snapshotId()))
    summary = {key: int(snapshot.summary().get(key) or 0) for key in TOTALS + DELTAS}
    files: dict[str, _File] = {}
    tasks = table.newScan().includeColumnStats().planFiles()
    try:
        iterator = tasks.iterator()
        while iterator.hasNext():
            task = iterator.next()
            assert task.deletes().isEmpty(), "Native mutations must publish copy-on-write files"
            data = task.file()
            assert data.content().id() == 0
            location = str(data.path())
            parsed = urlsplit(location)
            assert parsed.scheme == "file" and not parsed.netloc and not parsed.query and not parsed.fragment
            path = Path(unquote(parsed.path)).resolve(strict=True)
            assert path.is_relative_to((catalog.root / "warehouse").resolve())
            assert path.stat().st_size == int(data.fileSizeInBytes())
            files[location] = _File(
                int(data.recordCount()),
                int(data.fileSizeInBytes()),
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


def _advance(before: _State, after: _State, *, removed: set[str], added: int) -> None:
    assert after.snapshot_id != before.snapshot_id
    assert after.parent_id == before.snapshot_id
    assert after.sequence == before.sequence + 1
    assert after.history == [*before.history, after.snapshot_id]
    assert before.files.keys() - after.files.keys() == removed
    assert len(after.files.keys() - before.files.keys()) == added
    for path in before.files.keys() & after.files.keys():
        assert before.files[path] == after.files[path], "Retained files and their bytes must be unchanged"
    new = [after.files[path] for path in after.files.keys() - before.files.keys()]
    old = [before.files[path] for path in removed]
    assert after.summary["added-data-files"] == added
    assert after.summary["deleted-data-files"] == len(removed)
    assert after.summary["added-records"] == sum(file.rows for file in new)
    assert after.summary["deleted-records"] == sum(file.rows for file in old)
    assert after.summary["added-files-size"] == sum(file.bytes for file in new)
    assert after.summary["removed-files-size"] == sum(file.bytes for file in old)


def _metadata(spark: SparkSession, name: str, revisions: list[tuple[str, _State, list[Row]]]) -> None:
    """Read Spark's metadata tables in one action and compare the complete lineage."""
    rows = spark.sql(
        f"SELECT 'snapshots' AS kind, snapshot_id, parent_id, operation, summary, "
        f"CAST(NULL AS STRING) AS file_path, CAST(NULL AS BIGINT) AS record_count, "
        f"CAST(NULL AS BIGINT) AS file_size_in_bytes, CAST(NULL AS INT) AS content FROM {name}.snapshots "
        f"UNION ALL SELECT 'history', snapshot_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL FROM {name}.history "
        f"UNION ALL SELECT 'files', NULL, NULL, NULL, NULL, file_path, record_count, file_size_in_bytes, content "
        f"FROM {name}.files"
    ).collect()
    states = {state.snapshot_id: state for _, state, _ in revisions}
    snapshots = {row.snapshot_id: row for row in rows if row.kind == "snapshots"}
    assert snapshots.keys() == states.keys()
    assert Counter(row.snapshot_id for row in rows if row.kind == "history") == Counter(states.keys())
    for snapshot_id, state in states.items():
        row = snapshots[snapshot_id]
        assert row.parent_id == state.parent_id and row.operation == state.operation
        assert {key: int(row.summary.get(key, 0)) for key in TOTALS + DELTAS} == state.summary
    current_files = {
        row.file_path: (row.record_count, row.file_size_in_bytes, row.content) for row in rows if row.kind == "files"
    }
    assert current_files == {path: (file.rows, file.bytes, 0) for path, file in revisions[-1][1].files.items()}


def verify_selective_mutations(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Prove partial COW, retained paths, add-only publication, and a no-op after tombstones."""
    name = "lab.ns.native_selective_mutations"
    spark = spark.newSession()
    spark.sql(
        f"CREATE TABLE {name} ({DDL}) USING iceberg "
        "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='copy-on-write', 'write.distribution-mode'='none')"
    )
    # One Spark write creates three independently bounded source files.
    spark.createDataFrame(FIRST, DDL).repartitionByRange(3, "id").writeTo(name).append()
    initial = _inspect(catalog, spark, name)
    assert sorted((file.lower_id, file.upper_id, file.rows) for file in initial.files.values()) == [
        (1, 4, 4),
        (101, 104, 4),
        (201, 204, 4),
    ]
    assert initial.sequence == 1 and initial.parent_id is None and initial.history == [initial.snapshot_id]
    middle = {path for path, file in initial.files.items() if file.lower_id == 101}
    low = {path for path, file in initial.files.items() if file.lower_id == 1}
    replacement: list[Row] = [(102, "replacement", 999)]
    overwritten = [row for row in FIRST if row[0] != 102] + replacement
    deleted = [row for row in overwritten if row[0] != 2]
    incoming: list[Row] = [(301, "add-only", 3010)]
    final = deleted + incoming
    revisions = [("initial", initial, FIRST)]
    with NativeSparkSession.builder.appName("iceberg-native-selective-mutations").create() as native:
        native.register_catalog("lab", catalog)
        pins = [native.table(name)]

        native.createDataFrame(replacement, DDL).writeTo(name).overwrite(NF.col("id") == 102)
        spark = spark.newSession()
        after_overwrite = _inspect(catalog, spark, name)
        _advance(initial, after_overwrite, removed=middle, added=2)
        revisions.append(("partial_predicate_overwrite", after_overwrite, overwritten))
        pins.append(native.table(name))

        # A second mutation reads manifests that contain the prior file tombstone.
        native.sql(f"DELETE FROM {name} WHERE id = 2")
        spark = spark.newSession()
        after_delete = _inspect(catalog, spark, name)
        _advance(after_overwrite, after_delete, removed=low, added=1)
        revisions.append(("partial_sql_delete_after_tombstones", after_delete, deleted))
        pins.append(native.table(name))

        # Every live file is disjoint from this predicate, but incoming rows match it.
        native.createDataFrame(incoming, DDL).writeTo(name).overwrite("id >= 300")
        spark = spark.newSession()
        after_add = _inspect(catalog, spark, name)
        _advance(after_delete, after_add, removed=set(), added=1)
        revisions.append(("add_only_predicate_overwrite", after_add, final))
        pins.append(native.table(name))

        native.sql(f"DELETE FROM {name} WHERE id = 999")
        spark = spark.newSession()
        assert _inspect(catalog, spark, name) == after_add, (
            "No-match DELETE must preserve head, history, files, and totals"
        )
        for pin, (_, _, expected) in zip(pins, revisions, strict=True):
            assert Counter(tuple(row) for row in pin.collect()) == Counter(expected)
        assert Counter(tuple(row) for row in native.sql(f"SELECT * FROM {name}").collect()) == Counter(final)

    _metadata(spark, name, revisions)
    # One Spark SQL action checks current and historical rows plus a logical
    # reference for partial overwrite, which Java WriterV2 rejects for mixed files.
    reference = (
        f"SELECT * FROM {name} VERSION AS OF {initial.snapshot_id} WHERE id <> 102 "
        "UNION ALL SELECT * FROM VALUES (CAST(102 AS BIGINT), 'replacement', CAST(999 AS BIGINT)) "
        "AS incoming(id, label, amount)"
    )
    delete_reference = f"SELECT * FROM ({reference}) WHERE id <> 2"
    add_reference = (
        f"{delete_reference} UNION ALL SELECT * FROM VALUES (CAST(301 AS BIGINT), 'add-only', CAST(3010 AS BIGINT)) "
        "AS incoming(id, label, amount)"
    )
    checks = [
        (label, f"SELECT * FROM {name} VERSION AS OF {state.snapshot_id}", rows) for label, state, rows in revisions
    ]
    checks.extend(
        [
            ("current", f"SELECT * FROM {name}", final),
            ("spark_logical_overwrite", reference, overwritten),
            ("spark_logical_delete", delete_reference, deleted),
            ("spark_logical_add_only", add_reference, final),
        ]
    )
    actual: dict[int, list[Row]] = {index: [] for index in range(len(checks))}
    for row in spark.sql(
        " UNION ALL ".join(
            f"SELECT {index} AS probe, id, label, amount FROM ({query})" for index, (_, query, _) in enumerate(checks)
        )
    ).collect():
        actual[row.probe].append((row.id, row.label, row.amount))
    for index, (label, _, expected) in enumerate(checks):
        assert Counter(actual[index]) == Counter(expected), label
    return {
        "table": name,
        "initial_disjoint_file_ranges": [[1, 4], [101, 104], [201, 204]],
        "snapshots": [{"case": label, **asdict(state), "rows": len(rows)} for label, state, rows in revisions],
        "expected_rows": {label: rows for label, _, rows in revisions},
        "preserved_files": {
            "partial_predicate_overwrite": sorted(initial.files.keys() - middle),
            "partial_sql_delete": sorted(after_overwrite.files.keys() - low),
            "add_only_predicate_overwrite": sorted(after_delete.files),
        },
        "no_match_delete_snapshot_id": after_add.snapshot_id,
        "java_inventory_and_metadata_totals": True,
        "spark_sql_current_and_historical_rows": True,
        "pinned_native_rows": True,
        "spark_logical_references": {"overwrite": reference, "delete": delete_reference, "add_only": add_reference},
    }
