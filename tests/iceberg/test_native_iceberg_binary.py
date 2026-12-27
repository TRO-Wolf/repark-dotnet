"""Native binary payloads use only local catalogs and synthetic opaque bytes."""

from __future__ import annotations

import sys
from pathlib import Path
from uuid import UUID, uuid4

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as QF
from repark_dotnet.iceberg import IcebergConflict, MergeReceipt, NativeCatalog
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F
from repark_dotnet.spark.sql import types as T

_TABLE = "lab.sales.binary_data"
_SCHEMA = pa.schema([("id", pa.int64()), ("zone", pa.int32()), ("payload", pa.binary()), ("label", pa.string())])


def _table(start: int, count: int) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "id": row,
                "zone": row % 3,
                "payload": None if row % 11 == 0 else b"" if row % 7 == 0 else bytes([0, 255, 128]) * (row % 37 + 1),
                "label": None if row % 5 == 0 else "é😀" * (row % 19),
            }
            for row in range(start, start + count)
        ],
        schema=_SCHEMA,
    )


@pytest.mark.parametrize("partitioned", [False, True])
def test_spark_binary_create_append_projection_filter_and_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, partitioned: bool
) -> None:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    first, extra = _table(0, 75), _table(75, 38)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        initial = spark.createDataFrame(first.to_reader(max_chunksize=7))
        assert isinstance(initial.schema["payload"].dataType, T.BinaryType)
        writer = initial.writeTo(_TABLE).using("iceberg")
        if partitioned:
            writer = writer.partitionedBy("zone")
        writer.create()
        before = spark.table(_TABLE)
        operation = str(uuid4())
        # Bind reordered source fields by name, then replay with different chunk boundaries.
        source = spark.createDataFrame(extra.select(["payload", "zone", "label", "id"]).to_reader(max_chunksize=3))
        source.writeTo(_TABLE).option("repark.commit-id", operation).append()
        committed = catalog.inspect("sales.binary_data")
        spark.createDataFrame(extra.select(["payload", "zone", "label", "id"]).combine_chunks()).writeTo(_TABLE).option(
            "repark.commit-id", operation
        ).append()
        assert catalog.inspect("sales.binary_data")["snapshot_id"] == committed["snapshot_id"]
        expected = pa.concat_tables([first, extra])
        result = spark.table(_TABLE).orderBy("id").toArrow()
        assert result.select(_SCHEMA.names).equals(expected)
        assert before.orderBy("id").toArrow().select(_SCHEMA.names).equals(first)
        projected = spark.table(_TABLE).filter(F.col("zone") == 1).orderBy("id").select("payload").toArrow()
        assert projected.column("payload").to_pylist() == [
            row["payload"] for row in expected.to_pylist() if row["zone"] == 1
        ]
        assert spark.table(_TABLE).filter(F.col("payload").isNull()).count() == sum(
            value is None for value in expected.column("payload").to_pylist()
        )
        changed = extra.set_column(2, "payload", pa.array([b"different"] * extra.num_rows, type=pa.binary()))
        with pytest.raises(IcebergConflict):
            spark.createDataFrame(changed.select(["payload", "zone", "label", "id"])).writeTo(_TABLE).option(
                "repark.commit-id", operation
            ).append()
        assert len(catalog.files("sales.binary_data")) >= (6 if partitioned else 2)


def test_native_binary_schema_null_fill_empty_and_append_reads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with Session(batch_size=2) as engine:
        engine.register_catalog("lab", catalog)
        empty = engine.createDataFrame(pa.Table.from_batches([], schema=_SCHEMA))
        empty.write.iceberg(_TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4())
        assert engine.table(_TABLE).toArrow().schema.field("payload").type == pa.binary()
        data = _table(0, 8)
        receipt = engine.createDataFrame(data).write.iceberg(
            _TABLE,
            mode="append",
            expected_snapshot_id=catalog.inspect("sales.binary_data")["snapshot_id"],
            commit_id=uuid4(),
        )
        engine.createDataFrame(pa.table({"id": [8], "zone": pa.array([2], type=pa.int32())})).write.iceberg(
            _TABLE, mode="append", expected_snapshot_id=receipt.snapshot_id, commit_id=uuid4()
        )
        assert engine.table(_TABLE).orderBy("id").collect() == data.to_pylist() + [
            {"id": 8, "zone": 2, "payload": None, "label": None}
        ]
        assert receipt.rows == 8


def test_native_binary_merge_payload_retries_stamps_scope_and_conflicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    schema = pa.schema([("id", pa.int64()), ("payload", pa.binary()), ("stamp", pa.int64())])
    initial = pa.Table.from_pylist(
        [
            {"id": 1, "payload": None, "stamp": 1},
            {"id": 2, "payload": b"", "stamp": 1},
            {"id": 3, "payload": bytes(range(256)), "stamp": 1},
            {"id": 4, "payload": b"\x00\xff\x80", "stamp": 1},
            {"id": 5, "payload": b"delete", "stamp": 1},
            {"id": 99, "payload": None, "stamp": 1},
        ],
        schema=schema,
    )
    source = pa.Table.from_pylist(
        [
            {"id": 6, "payload": b"\xff\x00\x80\xc0", "stamp": 2},
            {"id": 4, "payload": b"\x00\xfe\x80", "stamp": 2},
            {"id": 3, "payload": bytes(range(256)), "stamp": 2},
            {"id": 2, "payload": b"", "stamp": 2},
            {"id": 1, "payload": None, "stamp": 2},
        ],
        schema=schema,
    )
    with Session(batch_size=2) as engine:
        engine.register_catalog("lab", catalog)
        created = engine.createDataFrame(initial).write.iceberg(
            _TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        pinned = engine.table(_TABLE)
        operation = uuid4()

        def merge(table: pa.Table, commit_id: UUID, expected: int | None, chunk_rows: int = 1) -> MergeReceipt:
            assert expected is not None
            return engine.createDataFrame(table.to_reader(max_chunksize=chunk_rows)).write.merge_iceberg(
                _TABLE,
                keys=["id"],
                stamp_columns=["stamp"],
                expected_snapshot_id=expected,
                expected_table_uuid=created.table_uuid,
                commit_id=commit_id,
                delete_missing_in=QF.col("id") < 10,
            )

        result = merge(source, operation, created.snapshot_id)
        assert result.write.snapshot_id is not None
        assert (result.inserted, result.updated, result.deleted, result.unchanged) == (1, 1, 1, 4)
        expected_rows = [
            {"id": 1, "payload": None, "stamp": 1},
            {"id": 2, "payload": b"", "stamp": 1},
            {"id": 3, "payload": bytes(range(256)), "stamp": 1},
            {"id": 4, "payload": b"\x00\xfe\x80", "stamp": 2},
            {"id": 6, "payload": b"\xff\x00\x80\xc0", "stamp": 2},
            {"id": 99, "payload": None, "stamp": 1},
        ]
        assert engine.table(_TABLE).orderBy("id").collect() == expected_rows
        assert pinned.orderBy("id").toArrow().equals(initial)
        replay = merge(source.take(list(reversed(range(source.num_rows)))), operation, created.snapshot_id, 3)
        assert replay.write.status == "replayed" and replay.write.snapshot_id == result.write.snapshot_id
        assert (replay.inserted, replay.updated, replay.deleted, replay.unchanged) == (1, 1, 1, 4)
        altered = source.set_column(
            1, "payload", pa.array([b"\xff\x00\x81\xc0", *source.column("payload").to_pylist()[1:]], type=pa.binary())
        )
        with pytest.raises(IcebergConflict):
            merge(altered, operation, created.snapshot_id)
        restamped = source.set_column(2, "stamp", pa.array([999] * source.num_rows, type=pa.int64()))
        noop = merge(restamped, uuid4(), result.write.snapshot_id, 2)
        assert noop.write.status == "unchanged" and noop.write.snapshot_id == result.write.snapshot_id
        assert (noop.inserted, noop.updated, noop.deleted, noop.unchanged) == (0, 0, 0, 6)
        assert engine.table(_TABLE).orderBy("id").collect() == expected_rows
        with pytest.raises((QueryError, ValueError), match="non-null"):
            engine.createDataFrame(source).write.merge_iceberg(
                _TABLE, keys=["payload"], expected_snapshot_id=result.write.snapshot_id, commit_id=uuid4()
            )
        empty = merge(pa.Table.from_batches([], schema=schema), uuid4(), result.write.snapshot_id)
        assert (empty.inserted, empty.updated, empty.deleted, empty.unchanged) == (0, 0, 5, 1)
        assert engine.table(_TABLE).collect() == [{"id": 99, "payload": None, "stamp": 1}]


@pytest.mark.parametrize("empty", [False, True])
def test_binary_unsupported_operations_fail_explicitly(tmp_path: Path, empty: bool) -> None:
    with SparkSession.builder.create() as spark:
        frame = spark.createDataFrame(_table(0, 0 if empty else 5))
        # Binary keys, comparisons, casts, length/octet_length, and min/max are supported; numeric-only ops fail cleanly.
        assert len(frame.groupBy("payload").count().collect()) == (0 if empty else 5)
        assert len(frame.select("payload").distinct().collect()) == (0 if empty else 5)
        assert len(frame.filter(F.col("payload") == F.col("payload")).collect()) == (0 if empty else 4)
        assert len(frame.select(F.col("payload").cast("string")).collect()) == (0 if empty else 5)
        len_rows = frame.select(F.length("payload").alias("l"), F.octet_length("payload").alias("o")).collect()
        assert len(len_rows) == (0 if empty else 5)
        assert all(r.l == r.o for r in len_rows)
        assert len(frame.agg(F.min("payload")).collect()) == 1
        right_frame = frame.select(F.col("id").alias("rid"), "payload")
        assert len(frame.select("id", "payload").join(right_frame, "payload").collect()) == (0 if empty else 4)
        unsupported = [
            lambda: frame.agg(F.sum("payload")).collect(),
            lambda: frame.agg(F.avg("payload")).collect(),
        ]
        for operation in unsupported:
            with pytest.raises(
                (QueryError, TypeError, NotImplementedError), match="[Bb]inary|numeric|string|supported"
            ):
                operation()
        catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
        catalog.create_namespace("sales")
        spark.register_catalog("lab", catalog)
        frame.writeTo(_TABLE).partitionedBy("payload").create()
        assert catalog.table_exists("sales.binary_data")
        assert spark.table(_TABLE).orderBy("id").toArrow().select(_SCHEMA.names).equals(_table(0, 0 if empty else 5))


@pytest.mark.parametrize("dtype", [pa.large_binary()])
def test_other_binary_widths_are_rejected(dtype: pa.DataType) -> None:
    with Session() as engine:
        with pytest.raises(QueryError, match="[Uu]nsupported Arrow type"):
            engine.createDataFrame(pa.table({"payload": pa.array([b"\x00\xff\x80\x01"], type=dtype)})).collect()


def test_fixed_size_binary_roundtrips() -> None:
    expected = pa.table({"payload": pa.array([b"\x00\xff\x80\x01", None], type=pa.binary(4))})
    with Session() as engine:
        actual = engine.createDataFrame(expected).toArrow()
        assert actual.equals(expected)


@pytest.mark.parametrize(
    "descending,nulls_first", [(False, None), (True, None), (False, True), (False, False), (True, True), (True, False)]
)
def test_binary_sort_unsigned_ordering_null_placement_and_limits(descending: bool, nulls_first: bool | None) -> None:
    values = [None, b"", b"\x00", b"\x00\x00", b"\x00\xff", b"\x7f", b"\x80", b"\xff", b"\xff\x00", bytes(range(256))]
    data = pa.table(
        {"id": list(range(80)), "key": pa.array(values * 8, type=pa.binary()), "part": [i % 3 for i in range(80)]}
    )
    rows = data.to_pylist()
    first = not descending if nulls_first is None else nulls_first
    expected = sorted(rows, key=lambda row: row["part"], reverse=True)
    expected = sorted(expected, key=lambda row: row["key"] or b"", reverse=descending)
    expected = sorted(expected, key=lambda row: (row["key"] is not None) if first else (row["key"] is None))
    with SparkSession.builder.create() as spark:
        frame = spark.createDataFrame(data.to_reader(max_chunksize=3))
        column = F.col("key")
        if nulls_first is None:
            key = column.desc() if descending else column.asc()
        elif descending:
            key = column.desc_nulls_first() if nulls_first else column.desc_nulls_last()
        else:
            key = column.asc_nulls_first() if nulls_first else column.asc_nulls_last()
        ordered = frame.orderBy(key, F.col("part").desc())
        assert ordered.toArrow().to_pylist() == expected
        assert ordered.limit(31).toArrow().to_pylist() == expected[:31]
        assert ordered.limit(0).count() == 0
        assert frame.filter(F.col("key").isNull()).count() == 8


def test_native_binary_key_merge_composites_retries_and_rejections(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("key", pa.binary()),
            ("region", pa.int32()),
            ("value", pa.string()),
            ("stamp", pa.binary()),
        ]
    )
    initial = pa.Table.from_pylist(
        [
            {"id": 1, "key": b"", "region": 0, "value": "empty", "stamp": b"\x01"},
            {"id": 2, "key": b"\x00", "region": 0, "value": "zero", "stamp": b"\x02"},
            {"id": 3, "key": b"\x00", "region": 1, "value": "composite", "stamp": None},
            {"id": 4, "key": b"\x80", "region": 0, "value": "high", "stamp": b"\x04"},
            {"id": 5, "key": b"\xff", "region": 0, "value": "delete", "stamp": b"\x05"},
            {"id": 99, "key": b"\x00", "region": 99, "value": "outside", "stamp": b"\x63"},
        ],
        schema=schema,
    )
    source = pa.Table.from_pylist(
        [
            {"id": 6, "key": b"\xff\x00", "region": 0, "value": "insert", "stamp": b"\xff"},
            {"id": 4, "key": b"\x80", "region": 0, "value": "high", "stamp": b"\xff"},
            {"id": 3, "key": b"\x00", "region": 1, "value": "changed", "stamp": b"\xff"},
            {"id": 2, "key": b"\x00", "region": 0, "value": "zero", "stamp": b"\xff"},
            {"id": 1, "key": b"", "region": 0, "value": "empty", "stamp": b"\xff"},
        ],
        schema=schema,
    )
    with Session(batch_size=2) as engine:
        engine.register_catalog("lab", catalog)
        created = engine.createDataFrame(initial).write.iceberg(
            _TABLE, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert created.snapshot_id is not None
        operation = uuid4()

        def merge(table: pa.Table, commit_id: UUID, expected: int, chunk: int = 1) -> MergeReceipt:
            return engine.createDataFrame(table.to_reader(max_chunksize=chunk)).write.merge_iceberg(
                _TABLE,
                keys=["key", "region"],
                stamp_columns=["stamp"],
                expected_snapshot_id=expected,
                expected_table_uuid=created.table_uuid,
                commit_id=commit_id,
                delete_missing_in=QF.col("region") < 10,
            )

        result = merge(source, operation, created.snapshot_id)
        assert result.write.snapshot_id is not None
        assert (result.inserted, result.updated, result.deleted, result.unchanged) == (1, 1, 1, 4)
        expected = [
            initial.to_pylist()[0],
            initial.to_pylist()[1],
            source.to_pylist()[2],
            initial.to_pylist()[3],
            source.to_pylist()[0],
            initial.to_pylist()[-1],
        ]
        assert engine.table(_TABLE).orderBy("id").toArrow().to_pylist() == expected
        replay = merge(source.take(list(reversed(range(source.num_rows)))), operation, created.snapshot_id, 3)
        assert replay.write.status == "replayed" and replay.write.snapshot_id == result.write.snapshot_id
        changed_key = source.set_column(
            1, "key", pa.array([b"\xff\x01", *source.column("key").to_pylist()[1:]], type=pa.binary())
        )
        with pytest.raises(IcebergConflict):
            merge(changed_key, operation, created.snapshot_id)
        noop = merge(
            source.set_column(4, "stamp", pa.array([None] * source.num_rows, type=pa.binary())),
            uuid4(),
            result.write.snapshot_id,
        )
        assert noop.write.status == "unchanged"
        assert engine.table(_TABLE).orderBy("id").toArrow().to_pylist() == expected
        before = catalog.inspect("sales.binary_data")
        files = set(tmp_path.rglob("*.parquet"))
        duplicate = pa.concat_tables([source.slice(0, 1), source.slice(0, 1)])
        null_key = source.slice(0, 1).set_column(1, "key", pa.array([None], type=pa.binary()))
        for invalid, message in [(duplicate, "Duplicate"), (null_key, "non-null")]:
            with pytest.raises((QueryError, ValueError), match=message):
                merge(invalid, uuid4(), result.write.snapshot_id)
            assert catalog.inspect("sales.binary_data") == before
            assert set(tmp_path.rglob("*.parquet")) == files
        empty = merge(pa.Table.from_batches([], schema=schema), uuid4(), result.write.snapshot_id)
        assert (empty.inserted, empty.updated, empty.deleted, empty.unchanged) == (0, 0, 5, 1)
        assert engine.table(_TABLE).toArrow().to_pylist() == [initial.to_pylist()[-1]]
