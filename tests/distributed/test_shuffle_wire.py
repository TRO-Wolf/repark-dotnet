"""Native exchange wire stability against independent vectors and independent host processes."""

from __future__ import annotations

import json
import struct
import subprocess
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from repark_dotnet._transport import _host_command


def source(tmp_path: Path, table: pa.Table) -> Path:
    path = tmp_path / "source.arrows"
    with pa.ipc.new_stream(str(path), table.schema) as writer:
        writer.write_table(table)
    return path


def shuffle(
    path: Path,
    directory: Path,
    keys: Sequence[str],
    *,
    buckets: int = 17,
    limit: int = 1 << 28,
    batch_size: int = 8192,
    sql: str | None = None,
    version: int = 3,
) -> tuple[int, dict[str, Any]]:
    body = {
        "version": version,
        "action": "shuffle",
        "sources": {"t": str(path)},
        "options": {"batchSize": batch_size},
        "shuffle": {"keys": keys, "buckets": buckets, "directory": str(directory), "maxOutputBytes": limit},
    }
    if sql:
        body["sql"] = sql
    else:
        body["plan"] = {"op": "scan", "name": "t"}
    result = subprocess.run(_host_command(), input=json.dumps(body).encode(), capture_output=True, timeout=30)
    return result.returncode, json.loads((result.stderr if result.returncode else result.stdout).decode())


def read_manifest(directory: Path, manifest: dict[str, Any], schema: pa.Schema) -> list[pa.Table]:
    assert manifest["hashVersion"] == 1
    assert manifest["workerPid"] > 0 and manifest["workerHost"]
    pieces = []
    for i, part in enumerate(manifest["partitions"]):
        assert part["bucket"] == i
        assert part["file"] == f"bucket-{i:05d}.arrows"
        path = directory / part["file"]
        assert part["bytes"] == path.stat().st_size
        assert path.read_bytes()[-8:] == b"\xff\xff\xff\xff\x00\x00\x00\x00"
        with pa.ipc.open_stream(str(path)) as reader:
            assert reader.schema.equals(schema, check_metadata=True)
            piece = reader.read_all()
        assert piece.num_rows == part["rows"]
        pieces.append(piece)
    return pieces


def test_typed_hash_vectors_and_stable_rows(tmp_path: Path) -> None:
    nan = struct.unpack("<d", bytes.fromhex("010000000000f0ff"))[0]
    table = pa.table(
        {
            "id": pa.array([0, 1, 2, 3, 4, 5], pa.int32()),
            "i": pa.array([42] * 6, pa.int32()),
            "z": [0.0, -0.0, float("nan"), nan, None, 0.0],
            "s": ["蝶"] * 6,
            "m": pa.array([Decimal("-12.345")] * 6, pa.decimal128(38, 3)),
            "ts": pa.array([-1] * 6, pa.timestamp("ns", "UTC")),
            "b": [True] * 6,
            "date": pa.array([-1] * 6, pa.date32()),
            "l": ["a", "ab"] * 3,
            "r": ["bc", "c"] * 3,
            "nil": pa.nulls(6),
        }
    ).replace_schema_metadata({b"run": b"golden"})
    path = source(tmp_path, table)
    vectors = [
        (("i",), [16] * 6),
        (("z",), [4, 4, 7, 7, 7, 4]),
        (("s",), [5] * 6),
        (("m",), [16] * 6),
        (("ts",), [4] * 6),
        (("b", "date"), [7] * 6),
        (("l", "r"), [4, 1] * 3),
        (("nil",), [6] * 6),
    ]
    for index, (keys, expected_buckets) in enumerate(vectors):
        directory = tmp_path / str(index)
        directory.mkdir()
        code, manifest = shuffle(path, directory, keys, batch_size=2)
        assert code == 0, manifest
        parts = read_manifest(directory, manifest, table.schema)
        for bucket, piece in enumerate(parts):
            expected_ids = [i for i, value in enumerate(expected_buckets) if value == bucket]
            assert piece["id"].to_pylist() == expected_ids
            expected = table.take(pa.array(expected_ids, pa.int32()))
            for name in table.column_names:
                if name == "z":
                    assert (
                        piece[name]
                        .combine_chunks()
                        .view(pa.uint64())
                        .equals(expected[name].combine_chunks().view(pa.uint64()))
                    )
                else:
                    assert piece[name].equals(expected[name])


def test_cross_process_routing_quotas_and_empty_files(tmp_path: Path) -> None:
    table = pa.table({"id": range(8822), "word": [None if i % 19 == 0 else f"key-{i % 157}" for i in range(8822)]})
    path = source(tmp_path, table)
    outputs = [tmp_path / name for name in ("plan", "sql", "under", "exact", "empty")]
    for directory in outputs:
        directory.mkdir()
    status, first = shuffle(path, outputs[0], ["word"])
    assert status == 0, first
    total = sum(part["bytes"] for part in first["partitions"])
    p1 = read_manifest(outputs[0], first, table.schema)
    status, second = shuffle(path, outputs[1], ["word"], batch_size=73, sql="SELECT * FROM t")
    assert status == 0, second
    assert first["workerPid"] != second["workerPid"]
    p2 = read_manifest(outputs[1], second, table.schema)
    assert [part["id"].to_pylist() for part in p1] == [part["id"].to_pylist() for part in p2]
    assert pa.concat_tables(p1).sort_by("id").equals(table)
    status, report = shuffle(path, outputs[2], ["word"], limit=total - 1)
    assert status and report["code"] == "resource_limit"
    assert list(outputs[2].iterdir()) == []
    status, exact = shuffle(path, outputs[3], ["word"], limit=total)
    assert status == 0, exact
    assert sum(p["bytes"] for p in exact["partitions"]) == total
    status, empty = shuffle(path, outputs[4], ["word"], sql="SELECT * FROM t LIMIT 0")
    assert status == 0, empty
    assert len(read_manifest(outputs[4], empty, table.schema)) == 17
    assert all(p["rows"] == 0 for p in empty["partitions"])


@pytest.mark.parametrize(
    "keys,opts",
    [
        ([], {}),
        (["no"], {}),
        (["id", "id"], {}),
        (["id"], {"limit": 0}),
        (["id"], {"buckets": 257}),
        (["id"], {"buckets": 0}),
        (["id"], {"version": 2}),
        (["id"], {"limit": 2**63}),
    ],
)
def test_shuffle_rejects_invalid_request_before_writing(
    tmp_path: Path, keys: Sequence[str], opts: dict[str, Any]
) -> None:
    path = source(tmp_path, pa.table({"id": [1]}))
    output = tmp_path / "out"
    output.mkdir()
    code, message = shuffle(path, output, keys, **opts)
    assert code and message["code"] == "invalid_query"
    assert list(output.iterdir()) == []


def test_indivisible_wide_row_and_empty_key_payloads(tmp_path: Path) -> None:
    wide = "界" * (2 * 1024 * 1024)
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), metadata={b"source": b"ordinal"}),
            pa.field("k", pa.utf8()),
            pa.field("text", pa.utf8()),
        ],
        metadata={b"version": b"1"},
    )
    table = pa.table(
        {"id": range(6), "k": ["", "A", None, "", "a", None], "text": ["before", wide, "", "", "after", "x"]},
        schema=schema,
    )
    path = source(tmp_path, table)
    directory = tmp_path / "attempt"
    directory.mkdir()
    status, manifest = shuffle(path, directory, ["k"], buckets=19, limit=len(wide.encode()) + 65536)
    assert status == 0, manifest
    parts = read_manifest(directory, manifest, schema)
    assert pa.concat_tables(parts).sort_by("id").equals(table)
    assert all(part["id"].to_pylist() == sorted(part["id"].to_pylist()) for part in parts)
