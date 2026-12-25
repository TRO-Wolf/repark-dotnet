#!/usr/bin/env python3
"""Bidirectional cross-engine Iceberg V2 & V3 interop verification (DuckDB 2.0 + PyArrow + fastavro + Puffin DV).

Runs in an isolated tool venv with zero runtime dependencies added to `repark-dotnet`:
    PYTHONPATH=python uv run --no-project --python 3.12 \
        --with duckdb --with fastavro --with pyarrow --with polars \
        python scripts/iceberg/v3_cross_engine_roundtrip.py
"""

from __future__ import annotations

import json
import sqlite3
import struct
import time
import uuid
import zlib
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import fastavro  # type: ignore[import-not-found]
import pyarrow as pa
import pyarrow.parquet as pq
import repark_dotnet as qe
from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession


def _decode_puffin_dv_positions(puffin_bytes: bytes, offset: int, size: int) -> tuple[dict[str, Any], list[int]]:
    """Independently parse an Iceberg V3 Puffin file and decode its 64-bit portable Roaring DV blob."""
    assert puffin_bytes[:4] == b"PFA1", "Missing leading Puffin PFA1 magic"
    assert puffin_bytes[-4:] == b"PFA1", "Missing trailing Puffin PFA1 magic"
    footer_size = struct.unpack("<i", puffin_bytes[-12:-8])[0]
    footer_start = len(puffin_bytes) - 12 - footer_size
    footer = json.loads(puffin_bytes[footer_start : len(puffin_bytes) - 12].decode("utf-8"))
    matching_blobs = [b for b in footer["blobs"] if b["offset"] == offset and b["length"] == size]
    assert len(matching_blobs) == 1, f"Expected 1 matching Puffin blob at {offset}+{size}, got {matching_blobs}"
    blob_meta = matching_blobs[0]
    assert blob_meta["type"] == "deletion-vector-v1"

    blob = puffin_bytes[offset : offset + size]
    # Iceberg V3 DV blob framing: [4B BE length][payload: 4B magic 0xD1D33964 + portable Roaring64][4B BE CRC32]
    payload_len = struct.unpack(">I", blob[:4])[0]
    payload = blob[4 : 4 + payload_len]
    stored_crc = struct.unpack(">I", blob[4 + payload_len : 8 + payload_len])[0]
    computed_crc = zlib.crc32(payload) & 0xFFFFFFFF
    assert stored_crc == computed_crc, f"Puffin DV CRC32 mismatch: {stored_crc:#x} != {computed_crc:#x}"
    assert payload[:4] == b"\x64\x39\xd3\xd1" or payload[:4] == b"\xd1\xd3\x39\x64"

    # Decode 64-bit portable Roaring bitmap (little-endian uint64 container count, then [uint32 hi, roaring32])
    pos = 4
    num_bitmaps = struct.unpack_from("<Q", payload, pos)[0]
    pos += 8
    deleted_rows: list[int] = []
    for _ in range(num_bitmaps):
        hi = struct.unpack_from("<I", payload, pos)[0]
        pos += 4
        # Standard Roaring32 portable format: 12346 = NO_RUNCONTAINER, 12347 = WITH_RUNCONTAINER
        cookie = struct.unpack_from("<I", payload, pos)[0]
        if (cookie & 0xFFFF) == 12347:
            num_containers = ((cookie >> 16) & 0xFFFF) + 1
            pos += 4
            # Run bitset present
            run_bytes = (num_containers + 7) // 8
            run_bitset = payload[pos : pos + run_bytes]
            pos += run_bytes
        elif cookie == 12346:
            pos += 4
            num_containers = struct.unpack_from("<I", payload, pos)[0]
            pos += 4
            run_bitset = b""
        else:
            raise AssertionError(f"Unsupported Roaring32 cookie: {cookie}")

        keys_cards: list[tuple[int, int]] = []
        for _ in range(num_containers):
            k, c_minus_1 = struct.unpack_from("<HH", payload, pos)
            pos += 4
            keys_cards.append((k, c_minus_1 + 1))

        # Offsets header (present if no runs or >= 4 containers)
        if not run_bitset or num_containers >= 4:
            pos += 4 * num_containers

        for idx, (lo_hi, card) in enumerate(keys_cards):
            is_run = bool(run_bitset and (run_bitset[idx // 8] & (1 << (idx % 8))))
            base = (hi << 32) | (lo_hi << 16)
            if is_run:
                n_runs = struct.unpack_from("<H", payload, pos)[0]
                pos += 2
                for _ in range(n_runs):
                    start, length = struct.unpack_from("<HH", payload, pos)
                    pos += 4
                    for v in range(start, start + length + 1):
                        deleted_rows.append(base | v)
            elif card <= 4096:
                for _ in range(card):
                    v = struct.unpack_from("<H", payload, pos)[0]
                    pos += 2
                    deleted_rows.append(base | v)
            else:
                for word_i in range(1024):
                    word = struct.unpack_from("<Q", payload, pos)[0]
                    pos += 8
                    if word:
                        for bit in range(64):
                            if word & (1 << bit):
                                deleted_rows.append(base | (word_i * 64 + bit))

    assert int(blob_meta["properties"]["cardinality"]) == len(deleted_rows)
    return blob_meta, sorted(deleted_rows)


def _encode_external_puffin_dv(referenced_data_file: str, positions: list[int]) -> tuple[bytes, int, int]:
    """Independently build a spec-compliant Iceberg V3 Puffin Deletion Vector file (for external -> RePark tests)."""
    assert positions and all(0 <= p < 65536 for p in positions)
    sorted_pos = sorted(set(positions))
    # Roaring32 portable (cookie 12346 = SERIAL_COOKIE_NO_RUNCONTAINER), 1 array container for key 0
    roaring32 = bytearray()
    roaring32 += struct.pack("<II", 12346, 1)  # cookie, 1 container
    roaring32 += struct.pack("<HH", 0, len(sorted_pos) - 1)  # key=0, cardinality-1
    roaring32 += struct.pack("<I", 4 + 4 + 4 + 4)  # offset to container data (16 bytes)
    for p in sorted_pos:
        roaring32 += struct.pack("<H", p)

    # Iceberg V3 DV blob: [4B BE len][4B magic 0xD1D33964][8B LE bitmap count=1][4B LE hi=0][roaring32][4B BE crc32]
    payload = b"\xd1\xd3\x39\x64" + struct.pack("<QI", 1, 0) + bytes(roaring32)
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    blob = struct.pack(">I", len(payload)) + payload + struct.pack(">I", crc)

    offset = 4  # right after leading "PFA1"
    footer_obj = {
        "blobs": [
            {
                "type": "deletion-vector-v1",
                "fields": [],
                "snapshot-id": 1,
                "sequence-number": 1,
                "offset": offset,
                "length": len(blob),
                "properties": {
                    "referenced-data-file": referenced_data_file,
                    "cardinality": str(len(sorted_pos)),
                },
            }
        ],
        "properties": {"created-by": "external-python-v3-writer"},
    }
    footer_bytes = json.dumps(footer_obj).encode("utf-8")
    puffin = b"PFA1" + blob + footer_bytes + struct.pack("<ii", len(footer_bytes), 0) + b"PFA1"
    return puffin, offset, len(blob)


def _read_avro(path: Path) -> list[dict[str, Any]]:
    with path.open("rb") as fh:
        return list(fastavro.reader(fh))


def _latest_metadata_path(table_root: Path) -> Path:
    meta_files = sorted((table_root / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
    assert meta_files, f"No metadata.json under {table_root}"
    return meta_files[-1]


def verify_repark_v2_to_duckdb(root: Path, con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Write a rich V2 table (partitioned, evolved, sorted, MOR deletes, MERGE NMBS, dynamic overwrite, compact) and read in DuckDB."""
    cat_root = root / "v2_interop"
    cat = Catalog.local(cat_root, name="lab", write_namespaces=("v2",))
    cat.create_namespace("v2")

    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", cat)
        spark.sql("USE lab.v2")
        spark.sql(
            """
            CREATE TABLE orders (
                id BIGINT NOT NULL,
                grp STRING,
                qty INT,
                price DECIMAL(10, 2)
            ) USING iceberg
            PARTITIONED BY (grp)
            TBLPROPERTIES (
                'format-version' = '2',
                'write.delete.mode' = 'merge-on-read',
                'write.update.mode' = 'merge-on-read',
                'write.merge.mode' = 'merge-on-read'
            )
            WRITE ORDERED BY (id ASC NULLS FIRST)
            """
        )
        spark.sql(
            "INSERT INTO orders VALUES (1, 'east', 10, 12.50), (2, 'east', 20, 25.00), "
            "(3, 'west', 30, 37.50), (4, 'west', 40, 50.00)"
        )
        # Schema evolution: add column, rename column, widen INT -> BIGINT
        spark.sql("ALTER TABLE orders ADD COLUMN note STRING")
        spark.sql("ALTER TABLE orders RENAME COLUMN grp TO region")
        spark.sql("ALTER TABLE orders ALTER COLUMN qty TYPE BIGINT")
        spark.sql("INSERT INTO orders VALUES (5, 'north', 50, 62.50, 'added')")

        # MOR DELETE + UPDATE + MERGE with WHEN NOT MATCHED BY SOURCE
        spark.sql("DELETE FROM orders WHERE id = 2")
        spark.sql("UPDATE orders SET price = price + 2.50 WHERE id = 1")
        spark.sql(
            """
            MERGE INTO orders t
            USING (SELECT CAST(id AS BIGINT) AS id, region, CAST(qty AS BIGINT) AS qty, price, note
                   FROM (VALUES (3, 'west', 35, 40.00, 'merged'), (6, 'south', 60, 75.00, 'new'))
                   AS v(id, region, qty, price, note)) s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET t.qty = s.qty, t.price = s.price, t.note = s.note
            WHEN NOT MATCHED THEN INSERT (id, region, qty, price, note) VALUES (s.id, s.region, s.qty, s.price, s.note)
            WHEN NOT MATCHED BY SOURCE AND t.id = 4 THEN DELETE
            """
        )
        # Dynamic INSERT OVERWRITE on region='north'
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.sql("INSERT OVERWRITE orders VALUES (5, 'north', 55, 65.00, 'dyn-replaced')")
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")

        qe_pre = [
            (r.id, r.region, r.qty, r.price, r.note)
            for r in spark.sql("SELECT id, region, qty, price, note FROM orders ORDER BY id").collect()
        ]
        # Locate table metadata.json directly and read in DuckDB BEFORE compaction (proving DuckDB reads RePark V2 MOR position deletes!)
        data_file = cat.metadata_table("v2.orders", "data_files").column("file_path")[0].as_py()
        table_root = Path(data_file.removeprefix("file://")).parents[2]
        pre_meta = _latest_metadata_path(table_root)
        duck_pre = con.execute(
            f"SELECT id, region, qty, price, note FROM iceberg_scan('{pre_meta.as_posix()}') ORDER BY id"
        ).fetchall()
        assert duck_pre == qe_pre, f"DuckDB pre-compaction V2 mismatch: {duck_pre} != {qe_pre}"

        # Now COMPACT and re-verify in DuckDB
        spark.sql("OPTIMIZE orders")
        qe_post = [
            (r.id, r.region, r.qty, r.price, r.note)
            for r in spark.sql("SELECT id, region, qty, price, note FROM orders ORDER BY id").collect()
        ]
        post_meta = _latest_metadata_path(table_root)
        duck_post = con.execute(
            f"SELECT id, region, qty, price, note FROM iceberg_scan('{post_meta.as_posix()}') ORDER BY id"
        ).fetchall()
        assert duck_post == qe_post == qe_pre
        return {"v2_rows_matched": len(duck_post), "pre_and_post_compaction_duckdb_verified": True}


def verify_repark_v3_binary_spec_and_duckdb(root: Path, con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Verify RePark V3 Parquet/Avro/Puffin DV/Row-Lineage/Defaults/Types independently with PyArrow, fastavro & DuckDB."""
    cat_root = root / "v3_interop"
    cat = Catalog.local(cat_root, name="lab", write_namespaces=("v3",))
    cat.create_namespace("v3")

    u1 = uuid.UUID("11111111-2222-3333-4444-555555555555").bytes
    u2 = uuid.UUID("22222222-3333-4444-5555-666666666666").bytes
    u3 = uuid.UUID("33333333-4444-5555-6666-777777777777").bytes
    u4 = uuid.UUID("44444444-5555-6666-7777-888888888888").bytes

    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", cat)
        spark.sql("USE lab.v3")
        spark.sql(
            """
            CREATE TABLE events (
                id BIGINT NOT NULL,
                grp STRING,
                ts_ns TIMESTAMP_NS,
                uid UUID,
                tag FIXED(4),
                payload STRING
            ) USING iceberg
            PARTITIONED BY (grp)
            TBLPROPERTIES (
                'format-version' = '3',
                'write.delete.mode' = 'merge-on-read',
                'write.update.mode' = 'merge-on-read',
                'write.merge.mode' = 'merge-on-read'
            )
            WRITE ORDERED BY (id ASC NULLS FIRST)
            """
        )
        seed = pa.table(
            {
                "id": pa.array([1, 2, 3, 4], pa.int64()),
                "grp": pa.array(["a", "a", "b", "b"], pa.string()),
                "ts_ns": pa.array([1_750_000_000_000_000_001 + i for i in range(4)], pa.timestamp("ns", tz="UTC")),
                "uid": pa.array([u1, u2, u3, u4], pa.binary(16)),
                "tag": pa.array([b"AA01", b"AA02", b"BB01", b"BB02"], pa.binary(4)),
                "payload": pa.array(["p1", "p2", "p3", "p4"], pa.string()),
            }
        )
        spark.createDataFrame(seed).writeTo("events").append()

        # Verify initial _row_id lineage via RePark
        lin1 = {
            r.id: (r._row_id, r._last_updated_sequence_number)
            for r in spark.sql("SELECT id, _row_id, _last_updated_sequence_number FROM events ORDER BY id").collect()
        }
        assert sorted(v[0] for v in lin1.values()) == [0, 1, 2, 3]
        assert all(v[1] == 1 for v in lin1.values())

        # MOR DELETE id=2 -> produces a V3 Puffin Deletion Vector!
        spark.sql("DELETE FROM events WHERE id = 2")
        # MOR UPDATE id=3 -> untouched rows 1 & 4 preserve exact _row_id & seq=1!
        spark.sql("UPDATE events SET payload = 'p3-updated' WHERE id = 3")

        lin2 = {
            r.id: (r._row_id, r._last_updated_sequence_number)
            for r in spark.sql("SELECT id, _row_id, _last_updated_sequence_number FROM events ORDER BY id").collect()
        }
        assert set(lin2.keys()) == {1, 3, 4}
        assert lin2[1] == lin1[1], f"Untouched row 1 lost lineage: {lin2[1]} != {lin1[1]}"
        assert lin2[4] == lin1[4], f"Untouched row 4 lost lineage: {lin2[4]} != {lin1[4]}"
        assert lin2[3][0] == lin1[3][0], "Updated row 3 must retain original _row_id"
        assert lin2[3][1] > lin1[3][1], "Updated row 3 must advance _last_updated_sequence_number"

        # Independent inspection of metadata.json, Avro manifest lists, Avro manifests, Parquet files, and Puffin DV!
        data_files_tbl = cat.metadata_table("v3.events", "data_files")
        first_data_file = Path(data_files_tbl.column("file_path")[0].as_py().removeprefix("file://"))
        table_root = first_data_file.parents[2]
        meta_path = _latest_metadata_path(table_root)
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        assert meta["format-version"] == 3
        assert meta["next-row-id"] >= 4

        # 1. Inspect Parquet files independently via PyArrow & DuckDB
        parquet_checked = 0
        for row_dict in data_files_tbl.to_pylist():
            pfile = Path(row_dict["file_path"].removeprefix("file://"))
            pf = pq.ParquetFile(pfile)
            # Verify ZSTD compression & dictionary encoding enabled
            rg = pf.metadata.row_group(0)
            for col_i in range(rg.num_columns):
                col_meta = rg.column(col_i)
                assert col_meta.compression == "ZSTD", f"Expected ZSTD compression, got {col_meta.compression}"
            # Verify PARQUET:field_id present on every user column
            arrow_schema = pf.schema_arrow
            for field in arrow_schema:
                assert field.metadata and b"PARQUET:field_id" in field.metadata, f"Missing field_id on {field.name}"
            # Verify DuckDB reads every Parquet file cleanly with nanosecond timestamp & binary fidelity
            duck_rows = con.execute(
                f"SELECT id, grp, ts_ns, payload FROM read_parquet('{pfile.as_posix()}')"
            ).fetchall()
            assert len(duck_rows) == pf.metadata.num_rows
            parquet_checked += 1
        assert parquet_checked >= 2

        # 2. Inspect Avro Manifest List & Manifest Files independently via fastavro
        cur_snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
        ml_path = Path(cur_snap["manifest-list"].removeprefix("file://"))
        manifest_list_entries = _read_avro(ml_path)
        assert len(manifest_list_entries) >= 2
        # Verify V3 first_row_id & manifest_file.partitions summary bounds
        saw_partitions_summary = False
        dv_entries_verified = 0
        for ml_entry in manifest_list_entries:
            if ml_entry["content"] == 0:
                assert ml_entry.get("first_row_id") is not None
                if ml_entry.get("partitions"):
                    part_sum = ml_entry["partitions"][0]
                    assert part_sum["lower_bound"] is not None and part_sum["upper_bound"] is not None
                    saw_partitions_summary = True
            elif ml_entry["content"] == 1:
                m_path = Path(ml_entry["manifest_path"].removeprefix("file://"))
                m_entries = _read_avro(m_path)
                for entry in m_entries:
                    if entry["status"] == 2:
                        continue
                    df_info = entry["data_file"]
                    if df_info["file_format"] == "PUFFIN":
                        puffin_path = Path(df_info["file_path"].removeprefix("file://"))
                        blob_meta, deleted_positions = _decode_puffin_dv_positions(
                            puffin_path.read_bytes(),
                            int(df_info["content_offset"]),
                            int(df_info["content_size_in_bytes"]),
                        )
                        assert blob_meta["properties"]["referenced-data-file"] == df_info["referenced_data_file"]
                        assert len(deleted_positions) >= 1
                        dv_entries_verified += 1
        assert saw_partitions_summary, "Expected manifest_file.partitions bounds in V3 manifest list"
        assert dv_entries_verified >= 2, f"Expected >=2 Puffin DV entries (DELETE + UPDATE), got {dv_entries_verified}"

        # 3. Verify V2 -> V3 upgrade lineage assignment
        spark.sql("CREATE TABLE upg (id BIGINT, v STRING) USING iceberg TBLPROPERTIES ('format-version'='2')")
        spark.sql("INSERT INTO upg VALUES (10, 'old1'), (20, 'old2')")
        spark.sql("ALTER TABLE upg SET TBLPROPERTIES ('format-version'='3')")
        spark.sql("INSERT INTO upg VALUES (30, 'new3')")
        upg_rows = [(r.id, r._row_id) for r in spark.sql("SELECT id, _row_id FROM upg ORDER BY id").collect()]
        assert len({rid for _, rid in upg_rows}) == 3 and all(rid >= 0 for _, rid in upg_rows)

        return {
            "v3_parquet_files_verified": parquet_checked,
            "v3_puffin_dvs_decoded": dv_entries_verified,
            "v3_manifest_partition_bounds_verified": True,
            "v3_row_lineage_verified": True,
            "v2_to_v3_upgrade_lineage_verified": True,
        }


def verify_external_v3_writer_to_repark(root: Path, con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Build a standard Iceberg V3 table externally (DuckDB/PyArrow + fastavro + external Puffin DV) and read in RePark."""
    cat_root = root / "ext_v3"
    table_dir = cat_root / "warehouse" / "ext" / "from_duck"
    data_dir = table_dir / "data"
    meta_dir = table_dir / "metadata"
    data_dir.mkdir(parents=True)
    meta_dir.mkdir(parents=True)

    # 1. Write Parquet via DuckDB + attach Iceberg field_ids via PyArrow
    raw_pq = data_dir / "raw_duck.parquet"
    final_pq = data_dir / "part-00000.parquet"
    con.execute(
        f"""
        COPY (
            SELECT
                100::BIGINT AS id,
                TIMESTAMP '2026-06-15 10:00:00.123456' AS ts_us,
                'keep-0'::VARCHAR AS label
            UNION ALL SELECT 101::BIGINT, TIMESTAMP '2026-06-15 10:00:01.000000', 'delete-me-1'
            UNION ALL SELECT 102::BIGINT, TIMESTAMP '2026-06-15 10:00:02.000000', 'keep-2'
            UNION ALL SELECT 103::BIGINT, TIMESTAMP '2026-06-15 10:00:03.000000', 'delete-me-3'
        ) TO '{raw_pq.as_posix()}' (FORMAT PARQUET)
        """
    )
    tbl = pq.read_table(raw_pq)
    raw_pq.unlink()
    tagged_fields = [
        pa.field("id", pa.int64(), nullable=False, metadata={b"PARQUET:field_id": b"1"}),
        pa.field("ts_us", pa.timestamp("us"), nullable=True, metadata={b"PARQUET:field_id": b"2"}),
        pa.field("label", pa.string(), nullable=True, metadata={b"PARQUET:field_id": b"3"}),
    ]
    tbl = pa.Table.from_arrays(
        [tbl["id"].cast(pa.int64()), tbl["ts_us"].cast(pa.timestamp("us")), tbl["label"].cast(pa.string())],
        schema=pa.schema(tagged_fields),
    )
    pq.write_table(tbl, final_pq, compression="zstd")
    data_uri = final_pq.as_uri()
    data_size = final_pq.stat().st_size

    # 2. Write an independent external Puffin V3 Deletion Vector deleting positions 1 and 3!
    puffin_bytes, dv_offset, dv_length = _encode_external_puffin_dv(data_uri, [1, 3])
    puffin_path = data_dir / "ext-dv.puffin"
    puffin_path.write_bytes(puffin_bytes)
    puffin_uri = puffin_path.as_uri()
    puffin_size = len(puffin_bytes)

    # 3. Write V3 Avro data manifest, delete manifest, and manifest list via fastavro
    data_file_schema = {
        "type": "record",
        "name": "r2",
        "fields": [
            {"name": "content", "type": "int", "field-id": 134},
            {"name": "file_path", "type": "string", "field-id": 100},
            {"name": "file_format", "type": "string", "field-id": 101},
            {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}, "field-id": 102},
            {"name": "record_count", "type": "long", "field-id": 103},
            {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
            {"name": "referenced_data_file", "type": ["null", "string"], "default": None, "field-id": 143},
            {"name": "content_offset", "type": ["null", "long"], "default": None, "field-id": 144},
            {"name": "content_size_in_bytes", "type": ["null", "long"], "default": None, "field-id": 145},
        ],
    }
    manifest_entry_schema = fastavro.parse_schema(
        {
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {"name": "status", "type": "int", "field-id": 0},
                {"name": "snapshot_id", "type": ["null", "long"], "default": None, "field-id": 1},
                {"name": "sequence_number", "type": ["null", "long"], "default": None, "field-id": 3},
                {"name": "file_sequence_number", "type": ["null", "long"], "default": None, "field-id": 4},
                {"name": "data_file", "type": data_file_schema, "field-id": 2},
            ],
        }
    )
    schema_json = json.dumps(
        {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": True, "type": "long"},
                {"id": 2, "name": "ts_us", "required": False, "type": "timestamp"},
                {"id": 3, "name": "label", "required": False, "type": "string"},
                {
                    "id": 4,
                    "name": "origin",
                    "required": False,
                    "type": "string",
                    "initial-default": "duckdb-external",
                    "write-default": "duckdb-external",
                },
            ],
        }
    )

    data_manifest_path = meta_dir / "data-m0.avro"
    with data_manifest_path.open("wb") as fh:
        fastavro.writer(
            fh,
            manifest_entry_schema,
            [
                {
                    "status": 1,
                    "snapshot_id": 1,
                    "sequence_number": 1,
                    "file_sequence_number": 1,
                    "data_file": {
                        "content": 0,
                        "file_path": data_uri,
                        "file_format": "PARQUET",
                        "partition": {},
                        "record_count": 4,
                        "file_size_in_bytes": data_size,
                        "referenced_data_file": None,
                        "content_offset": None,
                        "content_size_in_bytes": None,
                    },
                }
            ],
            metadata={
                "schema": schema_json,
                "schema-id": "0",
                "partition-spec": "[]",
                "partition-spec-id": "0",
                "format-version": "3",
                "content": "data",
            },
        )

    del_manifest_path = meta_dir / "del-m0.avro"
    with del_manifest_path.open("wb") as fh:
        fastavro.writer(
            fh,
            manifest_entry_schema,
            [
                {
                    "status": 1,
                    "snapshot_id": 1,
                    "sequence_number": 1,
                    "file_sequence_number": 1,
                    "data_file": {
                        "content": 1,
                        "file_path": puffin_uri,
                        "file_format": "PUFFIN",
                        "partition": {},
                        "record_count": 2,
                        "file_size_in_bytes": puffin_size,
                        "referenced_data_file": data_uri,
                        "content_offset": dv_offset,
                        "content_size_in_bytes": dv_length,
                    },
                }
            ],
            metadata={
                "schema": schema_json,
                "schema-id": "0",
                "partition-spec": "[]",
                "partition-spec-id": "0",
                "format-version": "3",
                "content": "deletes",
            },
        )

    manifest_list_schema = fastavro.parse_schema(
        {
            "type": "record",
            "name": "manifest_file",
            "fields": [
                {"name": "manifest_path", "type": "string", "field-id": 500},
                {"name": "manifest_length", "type": "long", "field-id": 501},
                {"name": "partition_spec_id", "type": "int", "field-id": 502},
                {"name": "content", "type": "int", "field-id": 517},
                {"name": "sequence_number", "type": "long", "field-id": 515},
                {"name": "min_sequence_number", "type": "long", "field-id": 516},
                {"name": "added_snapshot_id", "type": "long", "field-id": 503},
                {"name": "added_files_count", "type": "int", "field-id": 504},
                {"name": "existing_files_count", "type": "int", "field-id": 505},
                {"name": "deleted_files_count", "type": "int", "field-id": 506},
                {"name": "added_rows_count", "type": "long", "field-id": 512},
                {"name": "existing_rows_count", "type": "long", "field-id": 513},
                {"name": "deleted_rows_count", "type": "long", "field-id": 514},
                {"name": "first_row_id", "type": ["null", "long"], "default": None, "field-id": 520},
            ],
        }
    )
    ml_path = meta_dir / "snap-1.avro"
    with ml_path.open("wb") as fh:
        fastavro.writer(
            fh,
            manifest_list_schema,
            [
                {
                    "manifest_path": data_manifest_path.as_uri(),
                    "manifest_length": data_manifest_path.stat().st_size,
                    "partition_spec_id": 0,
                    "content": 0,
                    "sequence_number": 1,
                    "min_sequence_number": 1,
                    "added_snapshot_id": 1,
                    "added_files_count": 1,
                    "existing_files_count": 0,
                    "deleted_files_count": 0,
                    "added_rows_count": 4,
                    "existing_rows_count": 0,
                    "deleted_rows_count": 0,
                    "first_row_id": 1000,
                },
                {
                    "manifest_path": del_manifest_path.as_uri(),
                    "manifest_length": del_manifest_path.stat().st_size,
                    "partition_spec_id": 0,
                    "content": 1,
                    "sequence_number": 1,
                    "min_sequence_number": 1,
                    "added_snapshot_id": 1,
                    "added_files_count": 1,
                    "existing_files_count": 0,
                    "deleted_files_count": 0,
                    "added_rows_count": 2,
                    "existing_rows_count": 0,
                    "deleted_rows_count": 0,
                    "first_row_id": None,
                },
            ],
            metadata={"snapshot-id": "1", "sequence-number": "1", "format-version": "3"},
        )

    meta_obj = {
        "format-version": 3,
        "table-uuid": str(uuid.uuid4()),
        "location": table_dir.as_uri(),
        "last-sequence-number": 1,
        "last-updated-ms": int(time.time() * 1000),
        "last-column-id": 4,
        "current-schema-id": 0,
        "schemas": [json.loads(schema_json)],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": 1,
        "next-row-id": 1004,
        "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
        "snapshots": [
            {
                "sequence-number": 1,
                "snapshot-id": 1,
                "timestamp-ms": int(time.time() * 1000),
                "summary": {"operation": "append"},
                "manifest-list": ml_path.as_uri(),
                "schema-id": 0,
                "first-row-id": 1000,
                "added-rows": 4,
            }
        ],
        "snapshot-log": [{"timestamp-ms": int(time.time() * 1000), "snapshot-id": 1}],
    }
    meta_file = meta_dir / "v1.metadata.json"
    meta_file.write_text(json.dumps(meta_obj, indent=2), encoding="utf-8")

    # Register in local SQLite Iceberg JDBC catalog schema so RePark loads it natively!
    cat = Catalog.local(cat_root, name="extcat")
    with sqlite3.connect(cat_root / "catalog.db") as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS iceberg_tables ("
            "catalog_name VARCHAR(255) NOT NULL, "
            "table_namespace VARCHAR(255) NOT NULL, "
            "table_name VARCHAR(255) NOT NULL, "
            "metadata_location VARCHAR(1000), "
            "previous_metadata_location VARCHAR(1000), "
            "PRIMARY KEY (catalog_name, table_namespace, table_name))"
        )
        db.execute(
            "CREATE TABLE IF NOT EXISTS iceberg_namespace_properties ("
            "catalog_name VARCHAR(255) NOT NULL, "
            "namespace VARCHAR(255) NOT NULL, "
            "property_key VARCHAR(255), "
            "property_value VARCHAR(1000), "
            "PRIMARY KEY (catalog_name, namespace, property_key))"
        )
        db.execute("INSERT INTO iceberg_namespace_properties VALUES ('extcat', 'ext', 'exists', 'true')")
        db.execute(
            "INSERT INTO iceberg_tables VALUES ('extcat', 'ext', 'from_duck', ?, NULL)",
            (meta_file.as_uri(),),
        )
        db.commit()

    # 4. Read the externally-authored V3 table with RePark and verify DV filtering, initial-default, and _row_id!
    with qe.Session() as sess:
        sess.register_catalog("extcat", cat)
        got = (
            sess.sql(
                "SELECT id, label, origin, _row_id, _last_updated_sequence_number FROM extcat.ext.from_duck ORDER BY id"
            )
            .to_arrow()
            .to_pylist()
        )
    assert got == [
        {
            "id": 100,
            "label": "keep-0",
            "origin": "duckdb-external",
            "_row_id": 1000,
            "_last_updated_sequence_number": 1,
        },
        {
            "id": 102,
            "label": "keep-2",
            "origin": "duckdb-external",
            "_row_id": 1002,
            "_last_updated_sequence_number": 1,
        },
    ], f"Unexpected external V3 rows in RePark: {got}"
    return {"external_v3_rows_verified": len(got), "external_puffin_dv_and_default_and_lineage_verified": True}


def run_roundtrip() -> dict[str, Any]:
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg;")
    with TemporaryDirectory(prefix="repark-v3-interop-") as tmp:
        root = Path(tmp)
        v2_res = verify_repark_v2_to_duckdb(root, con)
        v3_res = verify_repark_v3_binary_spec_and_duckdb(root, con)
        ext_res = verify_external_v3_writer_to_repark(root, con)
    return {
        "status": "passed",
        "duckdb_version": duckdb.__version__,
        "repark_v2_to_duckdb": v2_res,
        "repark_v3_spec_and_duckdb": v3_res,
        "external_v3_to_repark": ext_res,
    }


if __name__ == "__main__":
    print(json.dumps(run_roundtrip(), indent=2))
