"""Test-only v2 wire fixtures for native delete contracts; no reader or planner lives here.

These fixed Avro field IDs/schema shapes follow the Iceberg v2 specification and the
Apache Iceberg Java fixtures in tests/fixtures/iceberg/v2-deletes. This deliberately
small null-codec encoder emits explicit test descriptors, including corrupt Parquet
cases. The production C# metadata, manifest, scope and delete readers execute them.
No JVM or optional Python catalog package is required by these tests.
"""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from hashlib import sha256
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet.iceberg import NativeCatalog


@dataclass(eq=False)
class NativeFile:
    file_path: str
    record_count: int
    file_size_in_bytes: int
    content: int = 0
    sequence_number: int = 2
    spec_id: int = 0
    partition: dict[int, object] = dataclass_field(default_factory=dict)
    equality_ids: list[int] | None = None
    lower_bounds: dict[int, bytes] | None = None
    upper_bounds: dict[int, bytes] | None = None


def descriptor(path: Path, count: int, *, content: int = 0, sequence: int = 2) -> NativeFile:
    return NativeFile(path.as_uri(), count, path.stat().st_size, content=content, sequence_number=sequence)


def physical_schema(schema: pa.Schema) -> pa.Schema:
    return pa.schema([column.with_metadata({"PARQUET:field_id": str(i)}) for i, column in enumerate(schema, 1)])


def field(name: str, field_id: int, typ: object) -> dict[str, object]:
    result = {"name": name, "field-id": field_id, "type": typ}
    if isinstance(typ, list):
        result["default"] = None
    return result


def record(name: str, fields: Sequence[dict[str, object]]) -> dict[str, object]:
    return {"type": "record", "name": name, "fields": fields}


def optional(typ: object) -> list[object]:
    return ["null", typ]


def array(typ: object, element_id: int) -> dict[str, object]:
    return {"type": "array", "items": typ, "element-id": element_id}


def metric(key_id: int, value_id: int, typ: str) -> dict[str, object]:
    return {
        "type": "array",
        "logicalType": "map",
        "items": record(f"k{key_id}_v{value_id}", [field("key", key_id, "int"), field("value", value_id, typ)]),
    }


def long(value: int) -> bytes:
    encoded = (value << 1) ^ (value >> 63)
    output = bytearray()
    while encoded >= 128:
        output.append((encoded & 127) | 128)
        encoded >>= 7
    output.append(encoded)
    return bytes(output)


def encode(schema: object, value: object) -> bytes:
    if isinstance(schema, list):
        return long(0 if value is None else 1) + encode(schema[0 if value is None else 1], value)
    if isinstance(schema, str):
        if schema == "null":
            assert value is None
            return b""
        if schema in {"int", "long"}:
            assert isinstance(value, int)
            return long(value)
        if schema == "boolean":
            return bytes([bool(value)])
        if schema in {"string", "bytes"}:
            if schema == "string":
                assert isinstance(value, str)
                raw = value.encode("utf-8")
            else:
                assert isinstance(value, bytes)
                raw = value
            return long(len(raw)) + raw
        raise AssertionError(f"Unsupported fixture wire type {schema}")
    assert isinstance(schema, dict)
    if schema["type"] == "record":
        columns = cast(list[dict[str, object]], schema["fields"])
        values = cast(dict[str, object], value)
        return b"".join(encode(column["type"], values[str(column["name"])]) for column in columns)
    if schema["type"] == "array":
        assert isinstance(value, list)
        return (long(len(value)) + b"".join(encode(schema["items"], item) for item in value) if value else b"") + long(
            0
        )
    raise AssertionError(f"Unsupported fixture wire schema {schema}")


def ocf(path: Path, schema: dict[str, object], rows: Sequence[Mapping[str, object]], metadata: dict[str, str]) -> None:
    schema_json = json.dumps(schema, separators=(",", ":"))
    header = {"avro.schema": schema_json, "avro.codec": "null", **metadata}
    sync = sha256(schema_json.encode()).digest()[:16]
    body = b"".join(encode(schema, row) for row in rows)
    encoded = b"Obj\x01" + long(len(header))
    encoded += b"".join(encode("string", key) + encode("bytes", value.encode()) for key, value in header.items())
    encoded += long(0) + sync
    if rows:
        encoded += long(len(rows)) + long(len(body)) + body + sync
    path.write_bytes(encoded)


class NativeDeleteFixture:
    def __init__(self, root: Path, namespace: str, name: str, schema: pa.Schema) -> None:
        self.root = root
        self.namespace = namespace
        self.name = name
        self.schema = schema
        self.catalog = NativeCatalog.local(root, write_namespaces=[namespace])
        self.catalog.create_namespace(namespace)
        receipt = self.catalog.create_table(f"{namespace}.{name}", schema=schema)
        self.uuid = receipt.table_uuid
        self.directory = root / "warehouse" / namespace / name
        self.directory.mkdir(parents=True, exist_ok=True)
        self.metadata = self.directory / "metadata"
        self.metadata.mkdir(exist_ok=True)
        self.specs: dict[int, list[dict[str, object]]] = {0: []}
        self.counter = 100

    def add_region_spec(self, source_id: int) -> None:
        self.specs[1] = [{"source-id": source_id, "field-id": 1000, "name": "region", "transform": "identity"}]

    def data(self, name: str, table: pa.Table, *, row_group_size: int) -> NativeFile:
        path = self.directory / name
        pq.write_table(table.cast(physical_schema(self.schema)), path, row_group_size=row_group_size)
        return descriptor(path, table.num_rows)

    def table_schema(self) -> tuple[dict[str, object], int]:
        return {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {
                    "id": i,
                    "name": column.name,
                    "required": not column.nullable,
                    "type": {pa.int64(): "long", pa.string(): "string", pa.float64(): "double"}[column.type],
                }
                for i, column in enumerate(self.schema, 1)
            ],
        }, len(self.schema)

    def publish(
        self, data: Sequence[NativeFile], deletes: Iterable[NativeFile] = (), *, logical_root: str | None = None
    ) -> None:
        def location(path: Path) -> str:
            if logical_root is None:
                return path.as_uri()
            return logical_root.rstrip("/") + "/" + path.relative_to(self.directory).as_posix()

        self.counter += 1
        snapshot = self.counter
        groups: dict[tuple[int, int], list[NativeFile]] = defaultdict(list)
        for file in [*data, *set(deletes)]:
            groups[(int(file.content != 0), file.spec_id)].append(file)
        iceberg_schema, last_column_id = self.table_schema()
        manifests = []
        for index, ((content, spec_id), members) in enumerate(groups.items()):
            spec = self.specs[spec_id]
            partition = record(
                "r102", [field(str(item["name"]), int(str(item["field-id"])), optional("string")) for item in spec]
            )
            file_schema = record(
                "r2",
                [
                    field("content", 134, "int"),
                    field("file_path", 100, "string"),
                    field("file_format", 101, "string"),
                    field("partition", 102, partition),
                    field("record_count", 103, "long"),
                    field("file_size_in_bytes", 104, "long"),
                    field("lower_bounds", 125, optional(metric(126, 127, "bytes"))),
                    field("upper_bounds", 128, optional(metric(129, 130, "bytes"))),
                    field("equality_ids", 135, optional(array("int", 136))),
                ],
            )
            entry_schema = record(
                "manifest_entry",
                [
                    field("status", 0, "int"),
                    field("snapshot_id", 1, optional("long")),
                    field("sequence_number", 3, optional("long")),
                    field("file_sequence_number", 4, optional("long")),
                    field("data_file", 2, file_schema),
                ],
            )
            entries = [
                {
                    "status": 1,
                    "snapshot_id": None,
                    "sequence_number": member.sequence_number,
                    "file_sequence_number": None,
                    "data_file": {
                        "content": member.content,
                        "file_path": member.file_path,
                        "file_format": "PARQUET",
                        "partition": {str(item["name"]): member.partition[int(str(item["field-id"]))] for item in spec},
                        "record_count": member.record_count,
                        "file_size_in_bytes": member.file_size_in_bytes,
                        "lower_bounds": None
                        if member.lower_bounds is None
                        else [{"key": key, "value": value} for key, value in member.lower_bounds.items()],
                        "upper_bounds": None
                        if member.upper_bounds is None
                        else [{"key": key, "value": value} for key, value in member.upper_bounds.items()],
                        "equality_ids": member.equality_ids,
                    },
                }
                for member in members
            ]
            path = self.metadata / f"{snapshot}-{index}.avro"
            ocf(
                path,
                entry_schema,
                entries,
                {
                    "schema": json.dumps(iceberg_schema),
                    "format-version": "2",
                    "partition-spec": json.dumps(spec),
                    "partition-spec-id": str(spec_id),
                    "content": "deletes" if content else "data",
                },
            )
            manifests.append(
                {
                    "manifest_path": location(path),
                    "manifest_length": path.stat().st_size,
                    "partition_spec_id": spec_id,
                    "content": content,
                    "sequence_number": 3,
                    "min_sequence_number": min(member.sequence_number for member in members),
                    "added_snapshot_id": snapshot,
                    "added_files_count": len(members),
                    "existing_files_count": 0,
                    "deleted_files_count": 0,
                    "added_rows_count": sum(member.record_count for member in members),
                    "existing_rows_count": 0,
                    "deleted_rows_count": 0,
                }
            )
        list_schema = record(
            "manifest_file",
            [
                field(name, field_id, typ)
                for name, field_id, typ in [
                    ("manifest_path", 500, "string"),
                    ("manifest_length", 501, "long"),
                    ("partition_spec_id", 502, "int"),
                    ("content", 517, "int"),
                    ("sequence_number", 515, "long"),
                    ("min_sequence_number", 516, "long"),
                    ("added_snapshot_id", 503, "long"),
                    ("added_files_count", 504, "int"),
                    ("existing_files_count", 505, "int"),
                    ("deleted_files_count", 506, "int"),
                    ("added_rows_count", 512, "long"),
                    ("existing_rows_count", 513, "long"),
                    ("deleted_rows_count", 514, "long"),
                ]
            ],
        )
        list_path = self.metadata / f"{snapshot}-list.avro"
        ocf(list_path, list_schema, manifests, {"format-version": "2"})
        metadata = {
            "format-version": 2,
            "table-uuid": self.uuid,
            "location": logical_root or self.directory.as_uri(),
            "last-sequence-number": 3,
            "last-updated-ms": snapshot,
            "last-column-id": last_column_id,
            "current-schema-id": 0,
            "schemas": [iceberg_schema],
            "default-spec-id": 0,
            "last-partition-id": 1000 if 1 in self.specs else 999,
            "partition-specs": [{"spec-id": key, "fields": value} for key, value in self.specs.items()],
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": snapshot,
            "snapshots": [
                {
                    "snapshot-id": snapshot,
                    "sequence-number": 3,
                    "timestamp-ms": snapshot,
                    "schema-id": 0,
                    "manifest-list": location(list_path),
                    "summary": {"operation": "overwrite"},
                }
            ],
            "snapshot-log": [{"snapshot-id": snapshot, "timestamp-ms": snapshot}],
        }
        metadata_path = self.metadata / f"{snapshot}.metadata.json"
        metadata_path.write_text(json.dumps(metadata))
        with closing(sqlite3.connect(self.root / "catalog.db")) as database:
            database.execute(
                "UPDATE iceberg_tables SET metadata_location=? WHERE catalog_name=? AND table_namespace=? AND table_name=?",
                (metadata_path.as_uri(), self.catalog.name, self.namespace, self.name),
            )
            database.commit()
