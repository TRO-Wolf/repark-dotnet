"""End-to-end tests for Spark SQL dialect & PySpark/Polars DataFrame parity across Local, Glue RPC, and S3 Tables."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import random
import sqlite3
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Iterator, Protocol, cast

import pyarrow as pa
import pytest
import repark_dotnet as qe
from repark_dotnet.iceberg import Catalog, NativeCatalog, s3_storage
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F

_QUAL_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "iceberg" / "qualify_aws_glue_s3tables.py"


def _load_qual_module() -> object:
    spec = importlib.util.spec_from_file_location("_sql_parity_aws_qual", _QUAL_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["_sql_parity_aws_qual"] = mod
    spec.loader.exec_module(mod)
    return mod


@contextmanager
def _aws_loopback(tmp_path: Path) -> Iterator[tuple[SparkSession, Catalog, Catalog, object]]:
    qual = _load_qual_module()
    state = qual._AwsLoopbackState()  # type: ignore[attr-defined]
    server = qual._LoopbackHttpServer(("127.0.0.1", 0), qual._make_handler(state))  # type: ignore[attr-defined]
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    origin = f"http://127.0.0.1:{port}"
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    journal_dir = tmp_path / "journal"
    journal_dir.mkdir()
    env = {
        "AWS_ACCESS_KEY_ID": qual.LOOPBACK_ACCESS_KEY,  # type: ignore[attr-defined]
        "AWS_SECRET_ACCESS_KEY": qual.LOOPBACK_SECRET_KEY,  # type: ignore[attr-defined]
        "AWS_SESSION_TOKEN": qual.LOOPBACK_SESSION_TOKEN,  # type: ignore[attr-defined]
        "AWS_REGION": qual.REGION,  # type: ignore[attr-defined]
        "REPARK_ICEBERG_S3_ORIGIN": f"{origin}/",
        "REPARK_ICEBERG_GLUE_ORIGIN": f"{origin}/",
        "REPARK_ICEBERG_S3TABLES_ORIGIN": f"{origin}/",
        "REPARK_ICEBERG_GLUE_CATALOG_ID": qual.ACCOUNT_ID,  # type: ignore[attr-defined]
        "REPARK_ICEBERG_S3TABLES_BUCKET_ARN": qual.BUCKET_ARN,  # type: ignore[attr-defined]
        "REPARK_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([f"s3://{qual.WAREHOUSE_BUCKET}/"]),  # type: ignore[attr-defined]
        "REPARK_ICEBERG_SCRATCH_ROOT": str(scratch),
        "REPARK_ICEBERG_REST_JOURNAL": str(journal_dir),
        "REPARK_ICEBERG_REMOTE_CATALOG_WRITE": "1",
    }
    prior_env = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    storage = s3_storage(
        endpoint=f"{origin}/",
        region=qual.REGION,  # type: ignore[attr-defined]
        force_path_style=True,
        allowed_locations=(f"s3://{qual.WAREHOUSE_BUCKET}/",),  # type: ignore[attr-defined]
        scratch_directory=scratch,
    )
    glue = Catalog.glue(
        region=qual.REGION,  # type: ignore[attr-defined]
        catalog_id=qual.ACCOUNT_ID,  # type: ignore[attr-defined]
        warehouse=f"s3://{qual.WAREHOUSE_BUCKET}/warehouse/",  # type: ignore[attr-defined]
        endpoint=f"{origin}/",
        storage=storage,
        name="glue",
        write_namespaces=("w6",),
    )
    s3t = Catalog.s3_tables(
        table_bucket_arn=qual.BUCKET_ARN,  # type: ignore[attr-defined]
        region=qual.REGION,  # type: ignore[attr-defined]
        endpoint=f"{origin}/iceberg/",
        storage=storage,
        name="s3t",
        write_namespaces=("w6",),
    )
    glue.create_namespace("w6")
    s3t.create_namespace("w6")
    try:
        with SparkSession.builder.create() as spark:
            spark.register_catalog("glue", glue)
            spark.register_catalog("s3t", s3t)
            yield spark, glue, s3t, state
    finally:
        for k, prev in prior_env.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev
        server.shutdown()
        server.server_close()


def test_recursive_ddl_comments_values_static_partition_and_atomic_replace(tmp_path: Path) -> None:
    with SparkSession.builder.create() as spark:
        cat = NativeCatalog.local(tmp_path, name="lab", write_namespaces=("w6",))
        cat.create_namespace("w6")
        spark.register_catalog("lab", cat)
        spark.sql("USE lab.w6")

        # Recursive Spark DDL types, column & table comments, flexible clause order, WRITE ORDERED BY, USING iceberg optional
        spark.sql(
            """
            CREATE TABLE rich_tbl (
                id BIGINT NOT NULL COMMENT 'primary key',
                tiny TINYINT,
                small SMALLINT,
                code VARCHAR(16),
                uid UUID,
                tag FIXED(4),
                ts_ntz TIMESTAMP_NTZ,
                price DECIMAL(10, 2) COMMENT 'unit price',
                attrs MAP<STRING, BIGINT>,
                items ARRAY<STRUCT<k: STRING, v: INT>>
            )
            COMMENT 'Rich DDL table'
            PARTITIONED BY (code)
            TBLPROPERTIES ('format-version' = '3', 'owner' = 'w6')
            WRITE ORDERED BY (id ASC NULLS FIRST)
            """
        )
        desc = {r.col_name: (r.data_type, r.comment) for r in spark.sql("DESCRIBE rich_tbl").collect()}
        assert desc["id"][1] == "primary key"
        assert desc["price"] == ("decimal(10,2)", "unit price")
        assert desc["attrs"][0] == "map<string,long>"
        assert desc["items"][0] == "array<struct<k:string,v:int>>"
        props = {r.key: r.value for r in spark.sql("SHOW TBLPROPERTIES rich_tbl").collect()}
        assert props["owner"] == "w6"
        assert props["comment"] == "Rich DDL table"
        ddl_text = spark.sql("SHOW CREATE TABLE rich_tbl").collect()[0].createtab_stmt
        assert "CREATE TABLE" in ddl_text and "rich_tbl" in ddl_text and "USING iceberg" in ddl_text

        # Native VALUES + INSERT INTO VALUES + static PARTITION overwrite
        spark.sql("CREATE TABLE orders (id BIGINT, region STRING, amount DECIMAL(10, 2)) PARTITIONED BY (region)")
        spark.sql("INSERT INTO orders VALUES (1, 'us', 10.50), (2, 'eu', 20.00)")
        assert [(r.id, r.region, r.amount) for r in spark.sql("SELECT * FROM orders ORDER BY id").collect()] == [
            (1, "us", Decimal("10.50")),
            (2, "eu", Decimal("20.00")),
        ]
        spark.sql(
            "INSERT OVERWRITE orders PARTITION (region = 'us') SELECT CAST(10 AS BIGINT), CAST(99.25 AS DECIMAL(10, 2))"
        )
        assert [(r.id, r.region, r.amount) for r in spark.sql("SELECT * FROM orders ORDER BY id").collect()] == [
            (2, "eu", Decimal("20.00")),
            (10, "us", Decimal("99.25")),
        ]
        parts = [r.partition for r in spark.sql("SHOW PARTITIONS orders").collect()]
        assert len(parts) == 2

        # Atomic CREATE OR REPLACE TABLE changing schema + partition spec preserves UUID & history
        before = cat.inspect("w6.orders")
        old_snap = before["snapshot_id"]
        spark.sql(
            """
            CREATE OR REPLACE TABLE orders
            PARTITIONED BY (bucket(4, id))
            TBLPROPERTIES ('format-version' = '3', 'stage' = 'replaced')
            AS SELECT id, CAST(amount * 2 AS DECIMAL(12, 2)) AS doubled FROM (VALUES (100, 12.50)) AS v(id, amount)
            """
        )
        after = cat.inspect("w6.orders")
        assert after["uuid"] == before["uuid"]
        assert len(after["history"]) == len(before["history"]) + 1
        assert [(r.id, r.doubled) for r in spark.sql("SELECT id, doubled FROM orders").collect()] == [
            (100, Decimal("25.00"))
        ]
        # Time-travel to pre-replace snapshot still works
        old_rows = spark.sql(f"SELECT id, region FROM orders VERSION AS OF {old_snap} ORDER BY id").collect()
        assert [(r.id, r.region) for r in old_rows] == [(2, "eu"), (10, "us")]

        # TRUNCATE TABLE & DESCRIBE NAMESPACE
        spark.sql("TRUNCATE TABLE orders")
        assert spark.table("orders").count() == 0
        ns_desc = {r.info_name: r.info_value for r in spark.sql("DESCRIBE NAMESPACE EXTENDED lab.w6").collect()}
        assert "Namespace Name" in ns_desc


def test_dml_aliases_subquery_merge_schema_evolution_wap_and_call_procedures(tmp_path: Path) -> None:
    with SparkSession.builder.create() as spark:
        cat = NativeCatalog.local(tmp_path, name="lab", write_namespaces=("w6",))
        cat.create_namespace("w6")
        spark.register_catalog("lab", cat)
        spark.sql("USE lab.w6")

        spark.sql("CREATE TABLE items (id BIGINT, tag STRING, amt DECIMAL(10, 2)) USING iceberg")
        spark.sql("INSERT INTO items VALUES (1, 'a', 10.00), (2, 'b', 20.00), (3, 'c', 30.00)")

        # Target aliases + exact decimal + deterministic functions in UPDATE & DELETE
        spark.sql("UPDATE items AS i SET i.amt = i.amt + 1.25, i.tag = regexp_replace(i.tag, 'a', 'A') WHERE i.id = 1")
        spark.sql("DELETE FROM items d WHERE d.id = 3")
        assert [(r.id, r.tag, r.amt) for r in spark.sql("SELECT id, tag, amt FROM items ORDER BY id").collect()] == [
            (1, "A", Decimal("11.25")),
            (2, "b", Decimal("20.00")),
        ]

        # Subquery MERGE INTO ... USING (SELECT ...) with WHEN NOT MATCHED BY SOURCE
        spark.sql(
            """
            MERGE INTO items t
            USING (SELECT CAST(id AS BIGINT) AS id, tag, amt FROM (VALUES (1, 'A2', 15.00), (4, 'd', 40.00)) AS v(id, tag, amt)) s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET t.tag = s.tag, t.amt = s.amt
            WHEN NOT MATCHED THEN INSERT (id, tag, amt) VALUES (s.id, s.tag, s.amt)
            WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t.tag = 'orphan'
            """
        )
        assert [(r.id, r.tag, r.amt) for r in spark.sql("SELECT id, tag, amt FROM items ORDER BY id").collect()] == [
            (1, "A2", Decimal("15.00")),
            (2, "orphan", Decimal("20.00")),
            (4, "d", Decimal("40.00")),
        ]

        # DataFrame mergeInto(...).withSchemaEvolution().whenNotMatchedBySource().delete()
        src = spark.createDataFrame(
            pa.table(
                {
                    "id": pa.array([1, 5], pa.int64()),
                    "tag": pa.array(["updated", "brand_new"], pa.string()),
                    "amt": pa.array([Decimal("16.00"), Decimal("50.00")], pa.decimal128(10, 2)),
                    "extra_col": pa.array(["x", "y"], pa.string()),
                }
            )
        )
        (
            src.mergeInto("lab.w6.items", F.col("target.id") == F.col("source.id"))
            .withSchemaEvolution()
            .whenMatched()
            .update({"tag": F.col("source.tag"), "extra_col": F.col("source.extra_col")})
            .whenNotMatched()
            .insertAll()
            .whenNotMatchedBySource("target.tag = 'orphan'")
            .delete()
            .merge()
        )
        evolved = [
            (r.id, r.tag, r.extra_col) for r in spark.sql("SELECT id, tag, extra_col FROM items ORDER BY id").collect()
        ]
        assert evolved == [(1, "updated", "x"), (4, "d", None), (5, "brand_new", "y")]

        # WAP branches & tags, .branch_<name> writes & reads, spark.wap.branch, VERSION AS OF '<ref>'
        snap_before_wap = cat.inspect("w6.items")["snapshot_id"]
        spark.sql("ALTER TABLE items CREATE TAG v1_tag")
        spark.sql("ALTER TABLE items CREATE BRANCH audit_br")
        spark.sql("INSERT INTO items.branch_audit_br VALUES (99, 'staged', 99.00, 'z')")
        # Main branch unaffected; audit_br sees row 99 via both .branch_audit_br and VERSION AS OF
        assert [r.id for r in spark.sql("SELECT id FROM items ORDER BY id").collect()] == [1, 4, 5]
        assert [r.id for r in spark.sql("SELECT id FROM items.branch_audit_br ORDER BY id").collect()] == [1, 4, 5, 99]
        assert [r.id for r in spark.sql("SELECT id FROM items VERSION AS OF 'audit_br' ORDER BY id").collect()] == [
            1,
            4,
            5,
            99,
        ]
        assert [r.id for r in spark.sql("SELECT id FROM items.tag_v1_tag ORDER BY id").collect()] == [1, 4, 5]

        # spark.wap.branch routes writes automatically
        spark.conf.set("spark.wap.branch", "audit_br")
        spark.sql("INSERT INTO items VALUES (100, 'wap_conf', 100.00, 'w')")
        spark.conf.unset("spark.wap.branch")
        assert 100 not in [r.id for r in spark.sql("SELECT id FROM items").collect()]
        assert 100 in [r.id for r in spark.sql("SELECT id FROM items.branch_audit_br").collect()]

        # CALL system procedures: fast_forward, ancestors_of, rewrite_data_files, expire_snapshots, rollback_to_snapshot
        spark.sql("CALL lab.system.fast_forward(table => 'w6.items', branch => 'main', to => 'audit_br')")
        assert 100 in [r.id for r in spark.sql("SELECT id FROM items").collect()]
        anc = spark.sql("CALL lab.system.ancestors_of('w6.items')").collect()
        assert len(anc) >= 2
        spark.sql("OPTIMIZE items")
        spark.sql("CALL lab.system.rewrite_data_files('w6.items')")
        spark.sql("CALL lab.system.expire_snapshots(table => 'w6.items', retain_last => 5)")
        spark.sql("CALL lab.system.remove_orphan_files(table => 'w6.items')")
        spark.sql(f"CALL lab.system.rollback_to_snapshot('w6.items', {snap_before_wap})")
        assert [r.id for r in spark.sql("SELECT id FROM items ORDER BY id").collect()] == [1, 4, 5]

        # Drop branch/tag, WRITE UNORDERED, RENAME TO
        spark.sql("ALTER TABLE items DROP BRANCH audit_br")
        spark.sql("ALTER TABLE items DROP TAG v1_tag")
        spark.sql("ALTER TABLE items WRITE ORDERED BY (id DESC)")
        spark.sql("ALTER TABLE items WRITE UNORDERED")
        spark.sql("ALTER TABLE items RENAME TO lab.w6.items_renamed")
        assert spark.catalog.tableExists("lab.w6.items_renamed")
        assert not spark.catalog.tableExists("lab.w6.items")


def test_writers_readers_and_polars_sink_iceberg_parity(tmp_path: Path) -> None:
    with SparkSession.builder.create() as spark:
        cat = NativeCatalog.local(tmp_path, name="lab", write_namespaces=("w6",))
        cat.create_namespace("w6")
        spark.register_catalog("lab", cat)
        spark.sql("USE lab.w6")

        # DataFrameWriterV2: format-version=3, arbitrary tableProperty, options, createOrReplace & replace
        df1 = spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, val STRING")
        (
            df1.writeTo("lab.w6.v2_tbl")
            .tableProperty("format-version", "3")
            .tableProperty("custom.team", "analytics")
            .option("target-file-size-bytes", 1048576)
            .createOrReplace()
        )
        head1 = cat.inspect("w6.v2_tbl")
        assert head1["format_version"] == 3
        v2_props = {r.key: r.value for r in spark.sql("SHOW TBLPROPERTIES lab.w6.v2_tbl").collect()}
        assert v2_props["custom.team"] == "analytics"
        snap1 = head1["snapshot_id"]

        df2 = spark.createDataFrame([(3, "c", 99)], "id BIGINT, val STRING, score BIGINT")
        df2.writeTo("lab.w6.v2_tbl").option("merge-schema", "true").append()
        snap2 = cat.inspect("w6.v2_tbl")["snapshot_id"]
        assert [(r.id, r.val, r.score) for r in spark.table("v2_tbl").orderBy("id").collect()] == [
            (1, "a", None),
            (2, "b", None),
            (3, "c", 99),
        ]

        # DataFrameReader immutable cloning, ISO/datetime as-of-timestamp, incremental start/end snapshot scan
        base_reader = spark.read.format("iceberg")
        inc_reader = base_reader.option("start-snapshot-id", snap1).option("end-snapshot-id", snap2)
        assert base_reader.table("lab.w6.v2_tbl").count() == 3
        assert [(r.id, r.val) for r in inc_reader.table("lab.w6.v2_tbl").collect()] == [(3, "c")]

        now_utc = datetime.now(timezone.utc)
        assert spark.read.option("as-of-timestamp", now_utc).table("lab.w6.v2_tbl").count() == 3
        assert spark.read.option("as-of-timestamp", now_utc.isoformat()).table("lab.w6.v2_tbl").count() == 3

        # DataFrameWriterV2 .replace() preserves UUID
        df3 = spark.createDataFrame([(10, "reset")], "id BIGINT, val STRING")
        df3.writeTo("lab.w6.v2_tbl").tableProperty("replaced", "yes").replace()
        head_after = cat.inspect("w6.v2_tbl")
        assert head_after["uuid"] == head1["uuid"]
        assert [(r.id, r.val) for r in spark.table("v2_tbl").collect()] == [(10, "reset")]

        # V1 DataFrameWriter: format("iceberg").saveAsTable / insertInto / save
        spark.createDataFrame([(1, "x")], "id BIGINT, val STRING").write.format("iceberg").mode(
            "overwrite"
        ).saveAsTable("lab.w6.v1_tbl")
        spark.createDataFrame([(2, "y")], "id BIGINT, val STRING").write.format("iceberg").insertInto("lab.w6.v1_tbl")
        assert [(r.id, r.val) for r in spark.table("lab.w6.v1_tbl").orderBy("id").collect()] == [(1, "x"), (2, "y")]
        spark.createDataFrame([(3, "z")], "id BIGINT, val STRING").write.format("iceberg").mode("overwrite").save(
            "lab.w6.v1_tbl"
        )
        assert [(r.id, r.val) for r in spark.table("lab.w6.v1_tbl").collect()] == [(3, "z")]

        # Spark DataFrame.sink_iceberg & ergonomic write_iceberg (auto commit_id & head CAS)
        spark.createDataFrame([(1, "p1")], "id BIGINT, val STRING").sink_iceberg(
            "lab.w6.polars_tbl",
            mode="create",
            format_version=3,
            table_properties={"origin": "sink"},
        )
        spark.createDataFrame([(2, "p2")], "id BIGINT, val STRING").write_iceberg("lab.w6.polars_tbl", mode="append")
        assert [(r.id, r.val) for r in spark.table("lab.w6.polars_tbl").orderBy("id").collect()] == [
            (1, "p1"),
            (2, "p2"),
        ]

    # Core qe.scan_iceberg / qe.read_iceberg incremental scan + core df.sink_iceberg
    with qe.Session() as core:
        core.register_catalog("lab", cat)
        s1 = cat.inspect("w6.polars_tbl")["history"][0].snapshot_id
        s2 = cat.inspect("w6.polars_tbl")["snapshot_id"]
        inc = qe.read_iceberg("w6.polars_tbl", catalog=cat, session=core, start_snapshot_id=s1, end_snapshot_id=s2)
        assert inc.to_pylist() == [{"id": 2, "val": "p2"}]
        core.createDataFrame(
            pa.table({"id": pa.array([3], pa.int64()), "val": pa.array(["p3"], pa.string())})
        ).sink_iceberg("lab.w6.polars_tbl", mode="append")
        assert qe.scan_iceberg("w6.polars_tbl", catalog=cat, session=core).count() == 3


def test_static_partition_on_loopback_catalogs(tmp_path: Path) -> None:
    with _aws_loopback(tmp_path) as (spark, glue, s3t, _state):
        for alias, catalog in (("glue", glue), ("s3t", s3t)):
            tbl = f"{alias}.w6.regions"
            spark.sql(f"CREATE TABLE {tbl} (id BIGINT, region STRING) USING iceberg PARTITIONED BY (region)")
            spark.sql(f"INSERT INTO {tbl} PARTITION (region='west') SELECT CAST(1 AS BIGINT)")
            before = catalog.inspect("w6.regions")
            with pytest.raises(ValueError, match="non-static"):
                spark.sql(f"INSERT INTO {tbl} PARTITION (region='west') SELECT CAST(9 AS BIGINT), 'east'")
            with pytest.raises(ValueError, match="identity"):
                spark.sql(f"INSERT OVERWRITE {tbl} PARTITION (id=9) SELECT 'east'")
            assert catalog.inspect("w6.regions") == before
            spark.sql(f"INSERT OVERWRITE {tbl} PARTITION (region='west') SELECT CAST(2 AS BIGINT)")
            assert [tuple(row) for row in spark.table(tbl).collect()] == [(2, "west")]


def test_remote_glue_rpc_and_s3tables_atomic_replace_and_incremental_scan(tmp_path: Path) -> None:
    with _aws_loopback(tmp_path) as (spark, glue, s3t, _state):
        for alias, catalog in (("glue", glue), ("s3t", s3t)):
            tbl = f"{alias}.w6.events"
            spark.sql(
                f"CREATE TABLE {tbl} (id BIGINT, kind STRING) USING iceberg TBLPROPERTIES ('format-version' = '3')"
            )
            spark.sql(f"INSERT INTO {tbl} VALUES (1, 'a'), (2, 'b')")
            h1 = catalog.inspect("w6.events")
            snap1 = h1["snapshot_id"]
            assert snap1 is not None

            spark.sql(f"INSERT INTO {tbl} VALUES (3, 'c')")
            h2 = catalog.inspect("w6.events")
            snap2 = h2["snapshot_id"]
            assert snap2 is not None and snap2 != snap1

            # Remote incremental append scan (start-snapshot-id / end-snapshot-id)
            inc_rows = [
                (r.id, r.kind)
                for r in spark.read.option("start-snapshot-id", snap1)
                .option("end-snapshot-id", snap2)
                .table(tbl)
                .collect()
            ]
            assert inc_rows == [(3, "c")]

            # Remote atomic CREATE OR REPLACE TABLE preserving table-uuid & history across schema change
            spark.sql(
                f"""
                CREATE OR REPLACE TABLE {tbl}
                USING iceberg
                PARTITIONED BY (bucket(4, id))
                TBLPROPERTIES ('replaced_on' = '{alias}')
                AS SELECT CAST(id AS BIGINT) AS id, CAST(id * 10 AS BIGINT) AS score FROM (VALUES (10), (20)) AS v(id)
                """
            )
            h3 = catalog.inspect("w6.events")
            assert h3["uuid"] == h1["uuid"]
            remote_props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {tbl}").collect()}
            assert remote_props["replaced_on"] == alias
            assert len(h3["history"]) >= 3
            assert [(r.id, r.score) for r in spark.sql(f"SELECT id, score FROM {tbl} ORDER BY id").collect()] == [
                (10, 100),
                (20, 200),
            ]
            # Time-travel back to pre-replace snapshot on remote Glue & S3 Tables!
            old = spark.sql(f"SELECT id, kind FROM {tbl} VERSION AS OF {snap1} ORDER BY id").collect()
            assert [(r.id, r.kind) for r in old] == [(1, "a"), (2, "b")]

            # Remote MERGE with WHEN NOT MATCHED BY SOURCE & subquery USING
            spark.sql(
                f"""
                MERGE INTO {tbl} t
                USING (SELECT CAST(id AS BIGINT) AS id, CAST(score AS BIGINT) AS score FROM (VALUES (10, 101), (30, 300)) AS v(id, score)) s
                ON t.id = s.id
                WHEN MATCHED THEN UPDATE SET t.score = s.score
                WHEN NOT MATCHED THEN INSERT (id, score) VALUES (s.id, s.score)
                WHEN NOT MATCHED BY SOURCE THEN DELETE
                """
            )
            assert [(r.id, r.score) for r in spark.sql(f"SELECT id, score FROM {tbl} ORDER BY id").collect()] == [
                (10, 101),
                (30, 300),
            ]

            # Remote ergonomic df.sink_iceberg (auto commit_id & remote head CAS)
            spark.createDataFrame([(40, 400)], "id BIGINT, score BIGINT").sink_iceberg(
                tbl, mode="append", commit_id=uuid.uuid4()
            )
            assert spark.table(tbl).count() == 3


class _Traffic(Protocol):
    s3_objects: dict[tuple[str, str], bytes]

    def record_object_payload(self, key: str, size: int) -> None: ...
    def traffic_snapshot(self) -> dict[str, int]: ...


_BLOCK_BYTES = 64 << 10


@contextmanager
def _cached_reader(cache: Path, glue: Catalog, budget: int) -> Iterator[SparkSession]:
    builder = (
        SparkSession.builder.config("repark.cache.enabled", "true")
        .config("repark.cache.directory", str(cache))
        .config("repark.cache.maxDiskBytes", str(budget))
        .config("repark.cache.maxMemoryBytes", str(256 << 10))
        .config("repark.cache.blockSizeBytes", str(_BLOCK_BYTES))
        .config("repark.cache.validationMode", "immutable")
        .config("repark.cache.catalogHeadTtlSeconds", "0")
        .config("repark.parquetParallelism", "4")
    )
    with builder.create() as reader:
        reader.register_catalog("glue", glue)
        yield reader


@contextmanager
def _cache_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, budget: int
) -> Iterator[tuple[SparkSession, Catalog, _Traffic, Path, pa.Table, int]]:
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv("REPARK_ICEBERG_CACHE_ROOT", str(cache))
    monkeypatch.setenv("REPARK_ICEBERG_CACHE_MAX_BYTES", str(budget))
    monkeypatch.setenv("REPARK_ICEBERG_CACHE_ENABLED", "0")
    rng = random.Random(701)
    data = pa.table({"id": range(8192), "payload": [rng.randbytes(48).hex() for _ in range(8192)]})
    first = data.slice(0, 4096)

    with _aws_loopback(tmp_path) as (spark, glue, _, state):
        traffic = cast(_Traffic, state)
        spark.createDataFrame(first).createOrReplaceTempView("seed1")
        spark.sql(
            "CREATE TABLE glue.w6.cached USING iceberg TBLPROPERTIES ('format-version'='2') "
            "AS SELECT id, payload FROM seed1"
        )
        old = glue.inspect("w6.cached")["snapshot_id"]
        assert isinstance(old, int)
        yield spark, glue, traffic, cache, data, old


def test_cache_restart_repairs_only_damaged_range_across_snapshots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each read gets a fresh native worker. Only immutable disk entries survive."""
    budget = 16 << 20
    with _cache_table(tmp_path, monkeypatch, budget) as (spark, glue, traffic, cache, data, old):
        first = data.slice(0, 4096)
        pids: set[int] = set()
        pid_lock = threading.Lock()

        def read(
            expected: pa.Table, snapshot: int | None = None, start_gate: threading.Barrier | None = None
        ) -> tuple[int, int]:
            start = traffic.traffic_snapshot()
            with _cached_reader(cache, glue, budget) as reader:
                if start_gate is not None:
                    assert reader.cache_stats()["ramEntries"] == 0
                    start_gate.wait(timeout=30)
                version = "" if snapshot is None else f" VERSION AS OF {snapshot}"
                actual = reader.sql(f"SELECT id, payload FROM glue.w6.cached{version} ORDER BY id").toArrow()
                assert actual.equals(expected)
                worker = reader._session._worker
                assert worker is not None and worker._process is not None
                process = worker._process
                with pid_lock:
                    expect_hit = bool(pids)
                    assert process.pid not in pids
                    pids.add(process.pid)
                if expect_hit:
                    assert reader.cache_stats()["diskHits"] > 0
            assert process.poll() is not None
            end = traffic.traffic_snapshot()
            return (
                end["parquet_get_requests"] - start["parquet_get_requests"],
                end["parquet_payload_bytes"] - start["parquet_payload_bytes"],
            )

        assert read(first)[0] > 1
        (header,) = [p for p in cache.rglob("*.bin") if p.read_bytes().startswith(b"PAR1")]
        original = header.read_bytes()
        assert len(original) == _BLOCK_BYTES
        spark.createDataFrame(data.slice(4096)).createOrReplaceTempView("seed2")
        spark.sql("INSERT INTO glue.w6.cached SELECT id, payload FROM seed2")
        assert glue.inspect("w6.cached")["snapshot_id"] != old
        assert read(data)[0] > 1
        assert read(first, old) == (0, 0)

        # Preserve the object, version and length so integrity verification must catch the damage.
        header.write_bytes(original[:32] + bytes([original[32] ^ 1]) + original[33:])
        assert read(first, old) == (1, _BLOCK_BYTES)
        assert header.read_bytes() == original

        # Start both empty workers before releasing either query. Traffic is
        # shared across them, so a miss by either reader fails this check.
        gate = threading.Barrier(2)
        with ThreadPoolExecutor(max_workers=2) as pool:
            historical = pool.submit(read, first, old, gate)
            current = pool.submit(read, data, None, gate)
            assert historical.result() == current.result() == (0, 0)
        assert len(pids) == 6


def _assert_cache_consistent(cache: Path, budget: int) -> None:
    """Inspect a quiescent, disposable cache including blobs omitted by the index."""
    with closing(sqlite3.connect(cache / "cache_index.sqlite")) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        entries = db.execute("SELECT key_hash, size_bytes, sha256 FROM cache_entries").fetchall()
    indexed = {cache / "blobs" / key[:2] / f"{key}.bin" for key, _, _ in entries}
    assert set(cache.rglob("*.bin")) == indexed
    assert not list(cache.rglob("*.tmp"))
    assert sum(size for _, size, _ in entries) <= budget
    for key, size, digest in entries:
        blob = (cache / "blobs" / key[:2] / f"{key}.bin").read_bytes()
        assert len(blob) == size
        assert hashlib.sha256(blob).hexdigest() == digest


def _interrupt_cache_fill(reader: SparkSession, cache: Path) -> None:
    """Kill only our private worker after a full range is renamed and before its index commit."""
    assert reader.cache_stats()["diskEntries"] == 0
    worker = reader._session._worker
    assert worker is not None and worker._process is not None
    child = worker._process
    db_path = cache / "cache_index.sqlite"
    assert db_path.is_file()
    with closing(sqlite3.connect(db_path)) as db:
        # A finite read-only delay in our temporary SQLite database makes the
        # crash window observable without special fault hooks in the engine.
        db.execute(f"""
            CREATE TRIGGER pause_publication AFTER INSERT ON cache_entries
            WHEN NEW.size_bytes = {_BLOCK_BYTES}
            BEGIN
                SELECT sum(i) FROM (
                    WITH RECURSIVE delay(i) AS (
                        SELECT 1 UNION ALL SELECT i + 1 FROM delay WHERE i < 8000000
                    ) SELECT i FROM delay
                );
            END
        """)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(lambda: reader.sql("SELECT * FROM glue.w6.cached ORDER BY id").toArrow())
            deadline = time.monotonic() + 30
            try:
                while time.monotonic() < deadline:
                    if pending.done():
                        pending.result()
                        pytest.fail("Worker completed before the interruption")
                    if any(p.stat().st_size == _BLOCK_BYTES for p in cache.rglob("*.bin")):
                        break
                    time.sleep(0.01)
                else:
                    pytest.fail("No full cache range was published")
            finally:
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=10)
            with pytest.raises(qe.QueryError) as error:
                pending.result(timeout=10)
            assert error.value.code == "host_failed"
        db.execute("DROP TRIGGER pause_publication")
        # Prove the process actually died inside the intended window.
        keys = {row[0] for row in db.execute("SELECT key_hash FROM cache_entries")}
        assert any(p.stat().st_size == _BLOCK_BYTES and p.stem not in keys for p in cache.rglob("*.bin"))


def test_cache_publication_interruption_removes_unindexed_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    budget = 3 * _BLOCK_BYTES
    with _cache_table(tmp_path, monkeypatch, budget) as (_, glue, _, cache, data, old):
        with _cached_reader(cache, glue, budget) as reader:
            _interrupt_cache_fill(reader, cache)
        with _cached_reader(cache, glue, budget) as reopened:
            assert reopened.cache_stats()["ramEntries"] == 0
            _assert_cache_consistent(cache, budget)
            assert reopened.sql("SELECT * FROM glue.w6.cached ORDER BY id").toArrow().equals(data.slice(0, 4096))
        assert glue.inspect("w6.cached")["snapshot_id"] == old
        _assert_cache_consistent(cache, budget)


def test_cache_concurrent_eviction_across_snapshots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Both workers miss on the original file with less disk capacity than one file."""
    budget = 3 * _BLOCK_BYTES
    with _cache_table(tmp_path, monkeypatch, budget) as (spark, glue, traffic, cache, data, old):
        (original,) = [key for _, key in traffic.s3_objects if key.endswith(".parquet")]
        spark.createDataFrame(data.slice(4096)).createOrReplaceTempView("seed2")
        spark.sql("INSERT INTO glue.w6.cached SELECT id, payload FROM seed2")
        head = glue.inspect("w6.cached")["snapshot_id"]
        assert head != old
        gate = threading.Barrier(2)
        before = traffic.traffic_snapshot()
        # Hold the first response for the shared object until another cold
        # request reaches the server. Do not wait while holding the state lock.
        record = traffic.record_object_payload
        pending_requests = threading.Barrier(2)
        count_lock = threading.Lock()
        count = 0

        def observe(key: str, size: int) -> None:
            nonlocal count
            record(key, size)
            if key == original:
                with count_lock:
                    count += 1
                    wait = count <= 2
                if wait:
                    pending_requests.wait(timeout=15)

        monkeypatch.setattr(traffic, "record_object_payload", observe)

        def scan(snapshot: int | None) -> int:
            with _cached_reader(cache, glue, budget) as concurrent:
                assert concurrent.cache_stats()["diskEntries"] == 0
                gate.wait(timeout=30)
                version = "" if snapshot is None else f" VERSION AS OF {snapshot}"
                table = concurrent.sql(f"SELECT id, payload FROM glue.w6.cached{version} ORDER BY id").toArrow()
                assert table.equals(data if snapshot is None else data.slice(0, 4096))
                stats = concurrent.cache_stats()
                assert stats["bytesFromS3"] > 0
                assert 0 < stats["diskBytes"] <= budget
                worker = concurrent._session._worker
                assert worker is not None and worker._process is not None
                return worker._process.pid

        with ThreadPoolExecutor(max_workers=2) as pool:
            historical = pool.submit(scan, old)
            current = pool.submit(scan, None)
            assert historical.result() != current.result()
        assert count >= 2 and not pending_requests.broken
        assert traffic.traffic_snapshot()["parquet_payload_bytes"] - before["parquet_payload_bytes"] > budget
        _assert_cache_consistent(cache, budget)
        assert glue.inspect("w6.cached")["snapshot_id"] == head
        with _cached_reader(cache, glue, budget) as final:
            assert final.sql("SELECT id, payload FROM glue.w6.cached ORDER BY id").toArrow().equals(data)
        _assert_cache_consistent(cache, budget)
