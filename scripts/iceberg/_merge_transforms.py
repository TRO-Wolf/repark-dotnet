"""Independent Java Iceberg qualification of bucket and temporal MERGE routing."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict
from datetime import date
from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq
from _merge_spec_evolution import _advance, _File, _path, _State, _table
from _sql_merge import DELTAS, TOTALS
from py4j.java_gateway import JavaObject
from pyspark.sql import SparkSession
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession

Row = tuple[int | None, int, date | None]
DDL = "id BIGINT, value BIGINT, event DATE"
MERGE = (
    "MERGE INTO {target} AS t USING {source} AS s ON t.id = s.id "
    "WHEN MATCHED AND s.value <> 0 THEN UPDATE SET id = t.id + s.value, value = t.value + s.value, event = s.event "
    "WHEN NOT MATCHED AND s.value <> 0 THEN INSERT *"
)


def _project(spark: SparkSession, table: JavaObject, spec_id: int, row: Row) -> dict[str, int | None]:
    """Use Java transforms; no Python copy of the bucket hash or calendar algorithm."""
    assert spark._jvm is not None
    spec = table.specs().get(spark._jvm.java.lang.Integer.valueOf(spec_id))
    partition: dict[str, int | None] = {}
    for index in range(spec.fields().size()):
        field = spec.fields().get(index)
        source = "id" if int(field.sourceId()) == 1 else "event"
        value = row[0] if source == "id" else row[2]
        if value is None:
            partition[str(field.name())] = None
        elif source == "event":
            # Inclusive temporal projection can deliberately include legacy negative-date
            # partitions. Physical routing requires the exact bound Java transform.
            assert isinstance(value, date)
            days = (value - date(1970, 1, 1)).days
            partition[str(field.name())] = int(field.transform().bind(table.schema().findType(source)).apply(days))
        else:
            ice = spark._jvm.org.apache.iceberg
            projected = ice.expressions.Projections.inclusive(spec).project(
                ice.expressions.Expressions.equal(source, value)
            )
            partition[str(field.name())] = int(projected.literal().value())
    return partition


def _inspect(catalog: NativeCatalog, spark: SparkSession, name: str, kind: str, *, no_metrics: bool = False) -> _State:
    table = _table(spark, name)
    assert table.operations().current().formatVersion() == 2
    assert spark._jvm is not None
    expected = (
        [[], [("id_bucket8", "bucket[8]")], [("id_bucket16", "bucket[16]")]]
        if kind == "bucket"
        else [[], [("event_day", "day")], [("event_month", "month")]]
    )
    for spec_id in range(int(table.spec().specId()) + 1):
        spec = table.specs().get(spark._jvm.java.lang.Integer.valueOf(spec_id))
        assert [
            (str(spec.fields().get(i).name()), str(spec.fields().get(i).transform()))
            for i in range(spec.fields().size())
        ] == expected[spec_id]
    snapshot = table.currentSnapshot()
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
                value = data.partition().get(index, spark._jvm.java.lang.Class.forName("java.lang.Integer"))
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


def _seed(
    catalog: NativeCatalog, spark: SparkSession, name: str, kind: str
) -> tuple[list[tuple[str, _State, list[Row]]], int]:
    spark.sql(
        f"CREATE TABLE {name} ({DDL}) USING iceberg TBLPROPERTIES "
        "('format-version'='2', 'write.merge.mode'='copy-on-write', 'write.distribution-mode'='none')"
    )
    assert spark._jvm is not None
    ice = spark._jvm.org.apache.iceberg
    table = _table(spark, name)
    directory = _path(catalog, str(table.location())) / "data"
    directory.mkdir(exist_ok=True)
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("value", pa.int64()), pa.field("event", pa.date32())])
    schema = pa.schema([field.with_metadata({"PARQUET:field_id": str(i)}) for i, field in enumerate(schema, 1)])
    safe = 1000
    states: list[tuple[str, _State, list[Row]]] = []
    all_rows: list[Row] = []
    for spec_id in range(3):
        if spec_id:
            change = table.updateSpec()
            if spec_id == 2:
                change = change.removeField("id_bucket8" if kind == "bucket" else "event_day")
            transform = (
                ice.expressions.Expressions.bucket("id", 8 if spec_id == 1 else 16)
                if kind == "bucket"
                else (
                    ice.expressions.Expressions.day("event")
                    if spec_id == 1
                    else ice.expressions.Expressions.month("event")
                )
            )
            change.addField(
                ("id_bucket8" if spec_id == 1 else "id_bucket16")
                if kind == "bucket"
                else ("event_day" if spec_id == 1 else "event_month"),
                transform,
            ).commit()
            table.refresh()
        if spec_id == 1 and kind == "bucket":
            # Distinct from all keys probed by both moves. Bucket[16] refines bucket[8].
            safe = next(
                key
                for key in range(1000, 2000)
                if all(
                    _project(spark, table, 1, (key, 0, None)) != _project(spark, table, 1, (probe, 0, None))
                    for probe in (11, 81, 25)
                )
            )
        rows: list[Row] = (
            [(11, 100, date(1969, 12, 31)), (99, 200, date(1970, 1, 1))]
            if spec_id == 0
            else [(11, 300, date(2024, 2, 29)), (safe, 500, date(2030, 1, 1)), (None, 600, None)]
            if spec_id == 1
            else [(11, 700, date(2024, 3, 1)), (safe, 800, date(2031, 1, 1)), (None, 900, None)]
        )
        groups: dict[tuple[tuple[str, int | None], ...], list[Row]] = {}
        for row in rows:
            groups.setdefault(tuple(_project(spark, table, spec_id, row).items()), []).append(row)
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
            if partition:
                data = ice.PartitionData(table.spec().partitionType())
                for i, (_, value) in enumerate(partition):
                    data.set(i, value)
                builder = builder.withPartition(data)
            append.appendFile(builder.build())
        append.commit()
        all_rows += rows
        state = _inspect(catalog, spark, name, kind, no_metrics=True)
        assert state.sequence == spec_id + 1 and state.operation == "append"
        assert {file.spec_id for file in state.files.values()} == set(range(spec_id + 1))
        states.append((f"spec_{spec_id}", state, list(all_rows)))
    return states, safe


def _required(
    catalog: NativeCatalog,
    spark: SparkSession,
    native: NativeSparkSession,
    name: str,
    source: str,
    path: str,
    before: _State,
) -> None:
    """A deliberately invalid footer proves unknown evidence was evaluated, with no commit."""
    physical = _path(catalog, path)
    saved = physical.read_bytes()
    try:
        physical.write_bytes(bytes(len(saved)))
        try:
            native.sql(MERGE.format(target=name, source=source))
        except Exception as error:
            assert "parquet" in str(error).lower(), str(error)
        else:
            raise AssertionError("A file with unknown key evidence was incorrectly pruned")
    finally:
        physical.write_bytes(saved)
    assert int(_table(spark, name).currentSnapshot().snapshotId()) == before.snapshot_id


def _verify_rows(
    catalog: NativeCatalog, spark: SparkSession, revisions: dict[str, list[tuple[str, _State, list[Row]]]]
) -> None:
    checks = [
        (name, label, state, expected, f"{name} VERSION AS OF {state.snapshot_id}")
        for name, states in revisions.items()
        for label, state, expected in states
    ]
    checks += [(name, "current", states[-1][1], states[-1][2], name) for name, states in revisions.items()]
    actual: dict[int, dict[str, list[Row]]] = {i: {} for i in range(len(checks))}
    for row in spark.sql(
        " UNION ALL ".join(
            f"SELECT {i} AS probe, id, value, event, _file AS file_path FROM {query}"
            for i, (_, _, _, _, query) in enumerate(checks)
        )
    ).collect():
        actual[row.probe].setdefault(row.file_path, []).append((row.id, row.value, row.event))
    partitions: dict[tuple[str, int, Row], dict[str, int | None]] = {}
    for i, (name, label, state, expected, _) in enumerate(checks):
        assert Counter(row for rows in actual[i].values() for row in rows) == Counter(expected), f"{name}/{label}"
        assert actual[i].keys() == state.files.keys()
        table = _table(spark, name)
        for path, rows in actual[i].items():
            file = state.files[path]
            physical = [
                (row["id"], row["value"], row["event"])
                for row in pq.ParquetFile(_path(catalog, path)).read().to_pylist()
            ]
            assert Counter(rows) == Counter(physical) and len(physical) == file.rows
            for physical_row in physical:
                key = (name, file.spec_id, physical_row)
                if key not in partitions:
                    partitions[key] = _project(spark, table, file.spec_id, physical_row)
                assert file.partition == partitions[key], (name, label, path, file.partition, partitions[key])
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
            partition = {
                key: (value - date(1970, 1, 1)).days if isinstance(value := row.partition[key], date) else value
                for key in file.partition
            }
            assert partition == file.partition, (name, path, partition, file.partition)


def _case(catalog: NativeCatalog, spark: SparkSession, kind: str, ranges: bool) -> dict[str, object]:
    label = f"{kind}_{'ranges' if ranges else 'exact'}"
    target, control, source, move_source = (
        f"lab.ns.merge_transform_{label}_{suffix}" for suffix in ("native", "spark", "source", "move_source")
    )
    revisions: dict[str, list[tuple[str, _State, list[Row]]]] = {}
    for name in (target, control):
        revisions[name], safe = _seed(catalog, spark, name, kind)
    first = revisions[target][-1][2]
    incoming: list[Row] = [(11, 14, date(1969, 12, 1)), (None, 9, None), (81, 5, date(2024, 2, 29))]
    if ranges:
        incoming += [(key, 0, None) for key in range(12, 76)]
    for name, rows in ((source, incoming), (move_source, [(25, -37, date(1970, 1, 1)), (None, 8, None)])):
        spark.sql(f"CREATE TABLE {name} ({DDL}) USING iceberg TBLPROPERTIES ('format-version'='2')")
        spark.createDataFrame(rows, DDL).coalesce(1).writeTo(name).append()
    merged: list[Row] = [row for row in first if row[0] != 11] + [
        (25, 114, date(1969, 12, 1)),
        (25, 314, date(1969, 12, 1)),
        (25, 714, date(1969, 12, 1)),
        (None, 9, None),
        (81, 5, date(2024, 2, 29)),
    ]
    moved: list[Row] = [row for row in merged if row[0] != 25] + [
        (-12, 77, date(1970, 1, 1)),
        (-12, 277, date(1970, 1, 1)),
        (-12, 677, date(1970, 1, 1)),
        (None, 8, None),
    ]
    initial = revisions[target][-1][1]
    retained = {
        path: file
        for path, file in initial.files.items()
        if kind == "bucket"
        and file.spec_id != 0
        and (
            next(iter(file.partition.values())) is None
            or not ranges
            and next(iter(file.partition.values()))
            == next(iter(_project(spark, _table(spark, target), file.spec_id, (safe, 0, None)).values()))
        )
    }
    assert len(retained) == (2 if ranges else 4) if kind == "bucket" else not retained
    required = [next(path for path, file in initial.files.items() if file.spec_id == 0)]
    if ranges or kind == "temporal":
        required.append(
            next(
                path
                for path, file in initial.files.items()
                if file.spec_id == 1
                and any(row["id"] == safe for row in pq.read_table(_path(catalog, path)).to_pylist())
            )
        )
    with NativeSparkSession.builder.appName(f"iceberg-merge-transform-{label}").create() as native:
        native.register_catalog("lab", catalog)
        pins = [
            (native.sql(f"SELECT * FROM {target} VERSION AS OF {state.snapshot_id}"), expected)
            for _, state, expected in revisions[target]
        ]
        for path in required:
            _required(catalog, spark, native, target, source, path, initial)
        for action, from_source, expected in (("merge", source, merged), ("move", move_source, moved)):
            saved = {path: _path(catalog, path).read_bytes() for path in retained}
            try:
                for path, contents in saved.items():
                    _path(catalog, path).write_bytes(bytes(len(contents)))
                native.sql(MERGE.format(target=target, source=from_source))
            finally:
                for path, contents in saved.items():
                    _path(catalog, path).write_bytes(contents)
            spark = spark.newSession()
            spark.sql(MERGE.format(target=control, source=from_source))
            for name in (target, control):
                before = revisions[name][-1][1]
                after = _inspect(catalog, spark, name, kind)
                _advance(before, after, len(expected))
                assert all(file.spec_id == 2 for path, file in after.files.items() if path not in before.files)
                revisions[name].append((action, after, expected))
            if action == "merge":
                assert initial.files.keys() & revisions[target][-1][1].files.keys() == retained.keys()
            for path, file in retained.items():
                assert revisions[target][-1][1].files[path] == file
            pins.append((native.table(target), expected))
        for pin, expected in pins:
            assert Counter(tuple(row) for row in pin.collect()) == Counter(expected)
    _verify_rows(catalog, spark, revisions)
    return {
        "target": target,
        "spark_control": control,
        "writer_specs": ["unpartitioned", "bucket[8](id)", "bucket[16](id)"]
        if kind == "bucket"
        else ["unpartitioned", "day(event)", "month(event)"],
        "source_keys": len(incoming),
        "range_candidate_fallback": ranges,
        "initial_optional_metrics_absent": True,
        "unknown_files_required_open": required,
        "failed_unknown_probes_leave_snapshot_unchanged": True,
        "corrupt_disjoint_files_never_opened": sorted(retained),
        "retained_writer_spec_partition_sequences_and_bytes_unchanged": True,
        "new_files_use_current_spec": True,
        "null_keys_never_match": True,
        "same_spark_and_native_sql": True,
        "pinned_native_rows": True,
        "spark_current_historical_and_actual_per_file_rows": True,
        "java_transform_projection_and_metadata_totals": True,
        "partition_moves": "bucket key 11 -> 25 -> -12"
        if kind == "bucket"
        else "leap-day and March -> pre-epoch December -> epoch January",
        "expected_rows": moved,
        "snapshots": {
            name: [dict(case=label, **asdict(state)) for label, state, _ in states]
            for name, states in revisions.items()
        },
    }


def verify_merge_transforms(catalog: NativeCatalog, spark: SparkSession) -> dict[str, object]:
    """Compare native and Spark MERGE under exact/range bucket pruning and temporal moves."""
    return {
        "sql": MERGE,
        "cases": {
            f"{kind}_{'ranges' if ranges else 'exact'}": _case(catalog, spark.newSession(), kind, ranges)
            for kind, ranges in (("bucket", False), ("bucket", True), ("temporal", False))
        },
    }
