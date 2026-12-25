"""Independent Spark/Java Iceberg proof of MERGE across historical writer specs."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from _sql_merge import DELTAS, TOTALS
from py4j.java_gateway import JavaObject
from pyspark.sql import SparkSession
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession

Row = tuple[int | None, int]
TARGET = "lab.ns.native_merge_spec_evolution"
CONTROL = "lab.ns.spark_merge_spec_evolution"
SOURCE = "lab.ns.merge_spec_evolution_source"
MOVE_SOURCE = f"{SOURCE}_move"
DDL = "id BIGINT, value BIGINT"
MERGE = (
    "MERGE INTO {target} AS t USING {source} AS s ON t.id = s.id "
    "WHEN MATCHED AND s.value <> 0 THEN UPDATE SET id = t.id + s.value, value = t.value + s.value "
    "WHEN NOT MATCHED AND s.value <> 0 THEN INSERT *"
)
SEEDS: list[list[Row]] = [
    [(11, 100), (99, 200)],
    [(11, 300), (1001, 500), (None, 600)],
    [(11, 700), (12, 701), (2001, 800), (None, 900)],
]


@dataclass(frozen=True)
class _File:
    rows: int
    bytes: int
    spec_id: int
    partition: dict[str, int | None]
    data_sequence: int
    file_sequence: int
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


Revisions = dict[str, list[tuple[str, _State, list[Row]]]]


def _path(catalog: NativeCatalog, location: str) -> Path:
    parsed = urlsplit(location)
    assert parsed.scheme == "file" and not parsed.netloc and not parsed.query and not parsed.fragment
    path = Path(unquote(parsed.path)).resolve(strict=True)
    assert path.is_relative_to((catalog.root / "warehouse").resolve())
    return path


def _table(spark: SparkSession, name: str) -> JavaObject:
    assert spark._jvm is not None
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    return table


def _inspect(catalog: NativeCatalog, spark: SparkSession, name: str, *, no_metrics: bool = False) -> _State:
    """Inventory independent Java file specs, partitions, sequences, bytes and lineage."""
    table = _table(spark, name)
    assert table.operations().current().formatVersion() == 2
    assert spark._jvm is not None
    long_class = spark._jvm.java.lang.Class.forName("java.lang.Long")
    expected_specs = {0: [], 1: [("id", "identity")], 2: [("id_tens", "truncate[10]")]}
    for spec_id in range(int(table.spec().specId()) + 1):
        spec = table.specs().get(spark._jvm.java.lang.Integer.valueOf(spec_id))
        assert [
            (str(spec.fields().get(i).name()), str(spec.fields().get(i).transform()))
            for i in range(spec.fields().size())
        ] == expected_specs[spec_id]
    snapshot = table.currentSnapshot()
    assert snapshot is not None
    parent = snapshot.parentId()
    history: list[int] = []
    entries = table.history().iterator()
    while entries.hasNext():
        history.append(int(entries.next().snapshotId()))
    files: dict[str, _File] = {}
    tasks = table.newScan().planFiles()
    try:
        iterator = tasks.iterator()
        while iterator.hasNext():
            task = iterator.next()
            assert task.deletes().isEmpty(), "MERGE must remain copy-on-write"
            data, spec = task.file(), task.spec()
            assert data.content().id() == 0 and data.specId() == spec.specId()
            if no_metrics:
                assert data.lowerBounds() is None and data.upperBounds() is None
                assert data.valueCounts() is None and data.nullValueCounts() is None
            location = str(data.path())
            path = _path(catalog, location)
            assert path.stat().st_size == int(data.fileSizeInBytes())
            partition: dict[str, int | None] = {}
            for index in range(spec.fields().size()):
                value = data.partition().get(index, long_class)
                partition[str(spec.fields().get(index).name())] = None if value is None else int(value)
            files[location] = _File(
                int(data.recordCount()),
                int(data.fileSizeInBytes()),
                int(data.specId()),
                partition,
                int(data.dataSequenceNumber()),
                int(data.fileSequenceNumber()),
                sha256(path.read_bytes()).hexdigest(),
            )
    finally:
        tasks.close()
    summary = {key: int(snapshot.summary().get(key) or 0) for key in TOTALS + DELTAS}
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


def _advance(before: _State, after: _State, rows: int) -> None:
    assert after.snapshot_id != before.snapshot_id and after.parent_id == before.snapshot_id
    assert after.sequence == before.sequence + 1 and after.operation == "overwrite"
    assert after.history == [*before.history, after.snapshot_id]
    assert after.summary["total-records"] == rows
    for path in before.files.keys() & after.files.keys():
        assert before.files[path] == after.files[path], (
            "Retained writer spec, partition, sequences and bytes must agree"
        )
    removed = [before.files[path] for path in before.files.keys() - after.files.keys()]
    added = [after.files[path] for path in after.files.keys() - before.files.keys()]
    assert removed and added
    assert after.summary["added-data-files"] == len(added)
    assert after.summary["deleted-data-files"] == len(removed)
    assert after.summary["added-records"] == sum(file.rows for file in added)
    assert after.summary["deleted-records"] == sum(file.rows for file in removed)
    assert after.summary["added-files-size"] == sum(file.bytes for file in added)
    assert after.summary["removed-files-size"] == sum(file.bytes for file in removed)


def _seed(catalog: NativeCatalog, spark: SparkSession, name: str) -> list[tuple[str, _State, list[Row]]]:
    """Java commits explicit Parquet files without optional statistics under three specs."""
    spark.sql(
        f"CREATE TABLE {name} ({DDL}) USING iceberg "
        "TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='copy-on-write', 'write.distribution-mode'='none')"
    )
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = _table(spark, name)
    directory = _path(catalog, str(table.location())) / "data"
    directory.mkdir(exist_ok=True)
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={"PARQUET:field_id": "1"}),
            pa.field("value", pa.int64(), metadata={"PARQUET:field_id": "2"}),
        ]
    )
    states: list[tuple[str, _State, list[Row]]] = []
    all_rows: list[Row] = []
    for spec_id, rows in enumerate(SEEDS):
        if spec_id == 1:
            table.updateSpec().addField("id").commit()
        elif spec_id == 2:
            table.updateSpec().removeField("id").addField(
                "id_tens", ice.expressions.Expressions.truncate("id", 10)
            ).commit()
        table.refresh()
        assert table.spec().specId() == spec_id
        groups: dict[int | None, list[Row]] = {}
        for row in rows:
            key = None if spec_id == 0 or row[0] is None else row[0] if spec_id == 1 else row[0] - row[0] % 10
            groups.setdefault(key, []).append(row)
        append = table.newAppend()
        for index, (partition, group) in enumerate(groups.items()):
            path = directory / f"spec-{spec_id}-{index}.parquet"
            pq.write_table(
                pa.Table.from_pylist([dict(zip(schema.names, row)) for row in group], schema=schema),
                path,
                row_group_size=1,
            )
            builder = (
                ice.DataFiles.builder(table.spec())
                .withPath(path.as_uri())
                .withFormat("parquet")
                .withRecordCount(len(group))
                .withFileSizeInBytes(path.stat().st_size)
            )
            if spec_id:
                if partition is None:
                    builder = builder.withPartition(ice.PartitionData(table.spec().partitionType()))
                else:
                    builder = builder.withPartitionPath(f"{'id' if spec_id == 1 else 'id_tens'}={partition}")
            append.appendFile(builder.build())
        append.commit()
        all_rows += rows
        state = _inspect(catalog, spark, name, no_metrics=True)
        assert state.sequence == spec_id + 1 and state.operation == "append"
        assert {file.spec_id for file in state.files.values()} == set(range(spec_id + 1))
        states.append((f"spec_{spec_id}", state, list(all_rows)))
    return states


def _verify_rows(catalog: NativeCatalog, spark: SparkSession, revisions: Revisions) -> None:
    """Check each file's actual rows, each historical snapshot, and Spark metadata tables."""
    checks = [
        (name, label, state, expected, f"{name} VERSION AS OF {state.snapshot_id}")
        for name, states in revisions.items()
        for label, state, expected in states
    ]
    checks += [(name, "current", states[-1][1], states[-1][2], name) for name, states in revisions.items()]
    actual: dict[int, dict[str, list[Row]]] = {index: {} for index in range(len(checks))}
    for row in spark.sql(
        " UNION ALL ".join(
            f"SELECT {index} AS probe, id, value, _file AS file_path FROM {query}"
            for index, (_, _, _, _, query) in enumerate(checks)
        )
    ).collect():
        actual[row.probe].setdefault(row.file_path, []).append((row.id, row.value))
    for index, (name, label, state, expected, _) in enumerate(checks):
        assert Counter(row for rows in actual[index].values() for row in rows) == Counter(expected), f"{name}/{label}"
        assert actual[index].keys() == state.files.keys()
        for path, rows in actual[index].items():
            file = state.files[path]
            physical = [(row["id"], row["value"]) for row in pq.ParquetFile(_path(catalog, path)).read().to_pylist()]
            assert Counter(rows) == Counter(physical) and len(physical) == file.rows
            for key, _ in physical:
                assert file.partition == (
                    {}
                    if file.spec_id == 0
                    else {
                        "id" if file.spec_id == 1 else "id_tens": None
                        if key is None
                        else key
                        if file.spec_id == 1
                        else key - key % 10
                    }
                )
    for name, states in revisions.items():
        snapshots = {row.snapshot_id: row for row in spark.sql(f"SELECT * FROM {name}.snapshots").collect()}
        assert snapshots.keys() == {state.snapshot_id for _, state, _ in states}
        assert [
            row.snapshot_id for row in spark.sql(f"SELECT * FROM {name}.history ORDER BY made_current_at").collect()
        ] == states[-1][1].history
        for _, state, _ in states:
            row = snapshots[state.snapshot_id]
            assert (row.parent_id, row.operation) == (state.parent_id, state.operation)
            assert {key: int(row.summary.get(key, 0)) for key in TOTALS + DELTAS} == state.summary
        files = {row.file_path: row for row in spark.sql(f"SELECT * FROM {name}.files").collect()}
        assert files.keys() == states[-1][1].files.keys()
        for path, file in states[-1][1].files.items():
            row = files[path]
            assert (row.spec_id, row.record_count, row.file_size_in_bytes, row.content) == (
                file.spec_id,
                file.rows,
                file.bytes,
                0,
            )
            assert {key: row.partition[key] for key in file.partition} == file.partition


def verify_merge_spec_evolution(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Run the same MERGE SQL through C# and Spark after two Java partition-spec changes."""
    spark = spark.newSession()
    revisions = {name: _seed(catalog, spark, name) for name in (TARGET, CONTROL)}
    first = [row for rows in SEEDS for row in rows]
    incoming: list[Row] = [(11, 14), (None, 9), (81, 5)]
    # More than 64 complete source keys exercises the bounded range fallback as well.
    incoming += [(key, 0) for key in range(12, 76)]
    for name, rows in ((SOURCE, incoming), (MOVE_SOURCE, [(25, -37), (None, 8)])):
        spark.sql(f"CREATE TABLE {name} ({DDL}) USING iceberg TBLPROPERTIES ('format-version'='2')")
        spark.createDataFrame(rows, DDL).coalesce(1).writeTo(name).append()
    merged: list[Row] = [row for row in first if row[0] != 11] + [(25, 114), (25, 314), (25, 714), (None, 9), (81, 5)]
    moved: list[Row] = [row for row in merged if row[0] != 25] + [(-12, 77), (-12, 277), (-12, 677), (None, 8)]
    preserved: dict[str, list[str]] = {}
    with NativeSparkSession.builder.appName("iceberg-native-merge-spec-evolution").create() as native:
        native.register_catalog("lab", catalog)
        pins = [
            (native.sql(f"SELECT * FROM {TARGET} VERSION AS OF {state.snapshot_id}"), expected)
            for _, state, expected in revisions[TARGET]
        ]
        for label, source, expected in (("merge", SOURCE, merged), ("move", MOVE_SOURCE, moved)):
            before = revisions[TARGET][-1][1]
            retained = {
                path: file
                for path, file in before.files.items()
                if file.spec_id != 0 and any(value is None or value >= 1000 for value in file.partition.values())
            }
            assert len(retained) == (4 if label == "merge" else 5)
            saved = {path: _path(catalog, path).read_bytes() for path in retained}
            try:
                for path, contents in saved.items():
                    _path(catalog, path).write_bytes(bytes(len(contents)))
                native.sql(MERGE.format(target=TARGET, source=source))
            finally:
                for path, contents in saved.items():
                    _path(catalog, path).write_bytes(contents)
            spark = spark.newSession()
            spark.sql(MERGE.format(target=CONTROL, source=source))
            for name in (TARGET, CONTROL):
                before = revisions[name][-1][1]
                after = _inspect(catalog, spark, name)
                _advance(before, after, len(expected))
                revisions[name].append((label, after, expected))
                assert all(file.spec_id == 2 for path, file in after.files.items() if path not in before.files)
                original = revisions[name][2][1]
                keep = sorted(
                    path
                    for path, file in original.files.items()
                    if file.spec_id != 0 and any(value is None or value >= 1000 for value in file.partition.values())
                )
                assert all(after.files[path] == original.files[path] for path in keep)
                preserved[name] = keep
                if label == "merge":
                    assert original.files.keys() & after.files.keys() == set(keep)
            pins.append((native.table(TARGET), expected))
        for pin, expected in pins:
            assert Counter(tuple(row) for row in pin.collect()) == Counter(expected)
        assert Counter(tuple(row) for row in native.table(TARGET).collect()) == Counter(moved)
    _verify_rows(catalog, spark, revisions)
    return {
        "target": TARGET,
        "spark_control": CONTROL,
        "writer_specs": ["unpartitioned", "identity(id)", "truncate[10](id)"],
        "same_spark_and_native_sql": True,
        "sql": MERGE,
        "source_keys": len(incoming),
        "range_candidate_fallback": True,
        "initial_optional_metrics_absent": True,
        "old_and_current_spec_matches_updated": 3,
        "unknown_unpartitioned_file_evaluated": True,
        "null_keys_never_match": True,
        "corrupt_disjoint_and_null_files_never_opened": True,
        "preserved_files": preserved,
        "retained_sequences_and_bytes_unchanged": True,
        "new_files_use_current_spec": True,
        "negative_truncate_partition_move": True,
        "pinned_native_rows": True,
        "spark_current_historical_and_per_file_rows": True,
        "java_inventory_and_spark_metadata_totals": True,
        "expected_rows": moved,
        "snapshots": {
            name: [dict(case=label, **asdict(state)) for label, state, _ in states]
            for name, states in revisions.items()
        },
    }
