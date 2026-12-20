"""Wave 5 tests: streaming partition/delete compaction, executable maintenance, cherry-pick, and table rename."""

from __future__ import annotations

import importlib.util
import json
import os
import sys
import threading
import time
from pathlib import Path
from types import ModuleType
from uuid import uuid4

import pyarrow as pa
import pytest
import qengine as qe
from qengine.iceberg import Catalog, IcebergConflict, NativeCatalog, s3_storage
from qengine.spark.sql import SparkSession


def _load_aws_qual_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_aws_glue_s3tables.py"
    spec = importlib.util.spec_from_file_location("qualify_aws_glue_s3tables_wave5_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_python_local_wave5_compaction_expiration_orphans_cherry_pick_and_rename(tmp_path: Path) -> None:
    cat = NativeCatalog.local(tmp_path, write_namespaces=["ns1", "ns2"])
    cat.create_namespace("ns1")
    cat.create_namespace("ns2")

    with SparkSession.builder.create() as spark:
        spark.register_catalog("lake", cat)
        spark.sql(
            "CREATE TABLE lake.ns1.orders (id BIGINT, region STRING) USING iceberg "
            "PARTITIONED BY (region) TBLPROPERTIES ('format-version'='3')"
        )
        t1 = pa.table({"id": pa.array([1, 2], type=pa.int64()), "region": pa.array(["us", "us"], type=pa.string())})
        t2 = pa.table({"id": pa.array([3, 4], type=pa.int64()), "region": pa.array(["us", "eu"], type=pa.string())})
        table_uuid = cat.inspect("ns1.orders")["uuid"]

        with qe.Session() as sess:
            sess.register_catalog("lake", cat)
            r1 = sess.createDataFrame(t1).write_iceberg(
                "lake.ns1.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=table_uuid,
                expected_snapshot_id=None,
            )
            r2 = sess.createDataFrame(t2).write_iceberg(
                "lake.ns1.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=table_uuid,
                expected_snapshot_id=r1.snapshot_id,
            )
            # MOR Puffin DV delete id=2
            del_r = cat.delete_where(
                "ns1.orders",
                "id = 2",
                expected_table_uuid=table_uuid,
                expected_snapshot_id=r2.snapshot_id,
            )
            assert del_r.rows == 1

            # Partition- and delete-aware compaction from Python
            c = cat.compact(
                "ns1.orders",
                expected_table_uuid=table_uuid,
                expected_snapshot_id=del_r.snapshot_id,
                expected_schema_id=0,
                commit_id=uuid4(),
                small_file_bytes=10 << 20,
            )
            assert c.status == "committed"
            assert c.input_files == 2
            assert c.output_files == 1
            assert c.rows == 2
            assert len(cat.metadata_table("ns1.orders", "delete_files")) == 0
            rows = sorted(sess.read.iceberg("lake.ns1.orders").collect(), key=lambda r: r["id"])
            assert rows == [{"id": 1, "region": "us"}, {"id": 3, "region": "us"}, {"id": 4, "region": "eu"}]

            # Non-fast-forward cherry-pick
            assert c.snapshot_id is not None
            cat.create_branch("ns1.orders", "wap", c.snapshot_id, expected_table_uuid=table_uuid)
            t_wap = pa.table({"id": pa.array([100], type=pa.int64()), "region": pa.array(["us"], type=pa.string())})
            wap_r = sess.createDataFrame(t_wap).write_iceberg(
                "lake.ns1.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=table_uuid,
                expected_snapshot_id=c.snapshot_id,
                branch="wap",
            )
            t_main = pa.table({"id": pa.array([5], type=pa.int64()), "region": pa.array(["eu"], type=pa.string())})
            main_r = sess.createDataFrame(t_main).write_iceberg(
                "lake.ns1.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=table_uuid,
                expected_snapshot_id=c.snapshot_id,
            )
            assert wap_r.snapshot_id is not None
            cp_r = cat.cherry_pick("ns1.orders", wap_r.snapshot_id, expected_table_uuid=table_uuid)
            assert cp_r.snapshot_id != main_r.snapshot_id
            assert sorted(r["id"] for r in sess.read.iceberg("lake.ns1.orders").collect()) == [1, 3, 4, 5, 100]

            # Re-cherry-picking conflicts via source-snapshot-id
            with pytest.raises(IcebergConflict):
                cat.cherry_pick("ns1.orders", wap_r.snapshot_id, expected_table_uuid=table_uuid)

            # Executable expire_snapshots (dry_run=True by default, then dry_run=False)
            future_ms = int((time.time() + 3600) * 1000)
            dry = cat.expire_snapshots("ns1.orders", older_than_ms=future_ms, retain_last=1)
            assert dry["applied"] is False
            assert len(dry["plan"]["expirableSnapshotIds"]) >= 3

            applied = cat.expire_snapshots("ns1.orders", older_than_ms=future_ms, retain_last=1, dry_run=False)
            assert applied["applied"] is True
            assert applied["expiredSnapshotCount"] >= 3

            # Executable remove_orphan_files (dry_run=True by default, then apply=True)
            table_dir = Path(cat.describe("ns1.orders")["location"].removeprefix("file://"))
            stale = table_dir / "data" / "stale_orphan.parquet"
            stale.write_bytes(b"orphan")
            old_ts = time.time() - 86400 * 3
            os.utime(stale, (old_ts, old_ts))
            cutoff_ms = int((time.time() - 86400) * 1000)

            orph_dry = cat.remove_orphan_files("ns1.orders", older_than_ms=cutoff_ms)
            assert orph_dry["applied"] is False
            assert len(orph_dry["plan"]["candidateOrphans"]) == 1
            assert stale.exists()

            orph_exec = cat.remove_orphan_files("ns1.orders", older_than_ms=cutoff_ms, apply=True)
            assert orph_exec["applied"] is True
            assert orph_exec["deletedFiles"] == 1
            assert not stale.exists()

            # Local SQLite rename_table across namespaces
            cat.rename_table("ns1.orders", "ns2.orders_renamed")
            assert not cat.table_exists("ns1.orders")
            assert cat.table_exists("ns2.orders_renamed")
            assert sorted(r["id"] for r in sess.read.iceberg("lake.ns2.orders_renamed").collect()) == [1, 3, 4, 5, 100]


def test_python_remote_glue_rpc_and_s3tables_wave5_compaction_maintenance_refs_and_rename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mod = _load_aws_qual_module()
    state = mod._AwsLoopbackState()
    server = mod._LoopbackHttpServer(("127.0.0.1", 0), mod._make_handler(state))
    port = server.server_address[1]
    origin = f"http://127.0.0.1:{port}/"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    scratch = tmp_path / "scratch"
    journal = tmp_path / "journal"
    scratch.mkdir()
    journal.mkdir()

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", mod.LOOPBACK_ACCESS_KEY)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", mod.LOOPBACK_SECRET_KEY)
    monkeypatch.setenv("AWS_SESSION_TOKEN", mod.LOOPBACK_SESSION_TOKEN)
    monkeypatch.setenv("QENGINE_ICEBERG_S3_ORIGIN", origin)
    monkeypatch.setenv("QENGINE_ICEBERG_GLUE_ORIGIN", origin)
    monkeypatch.setenv("QENGINE_ICEBERG_GLUE_CATALOG_ID", mod.ACCOUNT_ID)
    monkeypatch.setenv("QENGINE_ICEBERG_S3TABLES_ORIGIN", origin)
    monkeypatch.setenv("QENGINE_ICEBERG_S3TABLES_BUCKET_ARN", mod.BUCKET_ARN)
    monkeypatch.setenv("QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS", json.dumps([f"s3://{mod.WAREHOUSE_BUCKET}/"]))
    monkeypatch.setenv("QENGINE_ICEBERG_SCRATCH_ROOT", str(scratch))
    monkeypatch.setenv("QENGINE_ICEBERG_REST_JOURNAL", str(journal))
    monkeypatch.setenv("QENGINE_ICEBERG_REMOTE_CATALOG_WRITE", "1")
    monkeypatch.delenv("QENGINE_ICEBERG_REST_WRITE_TABLE", raising=False)

    try:
        storage = s3_storage(
            endpoint=origin,
            region=mod.REGION,
            allowed_locations=[f"s3://{mod.WAREHOUSE_BUCKET}/"],
            scratch_directory=scratch,
        )

        # --- 1. AWS Glue RPC: partitioned V3 compaction + Puffin DV, non-FF cherry-pick, expire, orphans, rename ---
        glue = Catalog.glue(
            region=mod.REGION,
            catalog_id=mod.ACCOUNT_ID,
            storage=storage,
            endpoint=origin,
            warehouse=f"s3://{mod.WAREHOUSE_BUCKET}/glue",
            write_namespaces=("sales", "archive"),
        )
        glue.create_namespace("sales")
        glue.create_namespace("archive")

        with SparkSession.builder.create() as spark:
            spark.register_catalog("glue", glue)
            spark.sql(
                "CREATE TABLE glue.sales.orders (id BIGINT, region STRING) USING iceberg "
                "PARTITIONED BY (region) TBLPROPERTIES ('format-version'='3')"
            )
        glue_uuid = glue.inspect("sales.orders")["uuid"]
        with qe.Session() as sess:
            sess.register_catalog("glue", glue)
            r1 = sess.createDataFrame(
                pa.table({"id": pa.array([1, 2], pa.int64()), "region": pa.array(["us", "us"], pa.string())})
            ).write_iceberg(
                "glue.sales.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=glue_uuid,
                expected_snapshot_id=None,
            )
            r2 = sess.createDataFrame(
                pa.table({"id": pa.array([3, 4], pa.int64()), "region": pa.array(["us", "eu"], pa.string())})
            ).write_iceberg(
                "glue.sales.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=glue_uuid,
                expected_snapshot_id=r1.snapshot_id,
            )
            del_r = glue.delete_where(
                "sales.orders",
                "id = 2",
                expected_table_uuid=glue_uuid,
                expected_snapshot_id=r2.snapshot_id,
            )
            assert del_r.rows == 1

            c = glue.compact(
                "sales.orders",
                expected_table_uuid=glue_uuid,
                expected_snapshot_id=del_r.snapshot_id,
                expected_schema_id=0,
                commit_id=uuid4(),
                small_file_bytes=10 << 20,
            )
            assert c.status == "committed"
            assert c.input_files == 2
            assert c.output_files == 1
            assert c.rows == 2
            assert len(glue.metadata_table("sales.orders", "delete_files")) == 0
            assert sorted(r["id"] for r in sess.read.iceberg("glue.sales.orders").collect()) == [1, 3, 4]

            # Non-fast-forward remote cherry-pick
            assert c.snapshot_id is not None
            glue.create_branch("sales.orders", "wap", c.snapshot_id, expected_table_uuid=glue_uuid)
            wap_r = sess.createDataFrame(
                pa.table({"id": pa.array([100], pa.int64()), "region": pa.array(["us"], pa.string())})
            ).write_iceberg(
                "glue.sales.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=glue_uuid,
                expected_snapshot_id=c.snapshot_id,
                branch="wap",
            )
            main_r = sess.createDataFrame(
                pa.table({"id": pa.array([5], pa.int64()), "region": pa.array(["eu"], pa.string())})
            ).write_iceberg(
                "glue.sales.orders",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=glue_uuid,
                expected_snapshot_id=c.snapshot_id,
            )
            assert wap_r.snapshot_id is not None
            cp = glue.cherry_pick("sales.orders", wap_r.snapshot_id, expected_table_uuid=glue_uuid)
            assert cp.snapshot_id != main_r.snapshot_id
            assert sorted(r["id"] for r in sess.read.iceberg("glue.sales.orders").collect()) == [1, 3, 4, 5, 100]

            # Remote expire_snapshots on Glue RPC (metadata CAS + S3 deletes)
            future_ms = int((time.time() + 3600) * 1000)
            exp = glue.expire_snapshots("sales.orders", older_than_ms=future_ms, retain_last=1, apply=True)
            assert exp["applied"] is True
            assert exp["expiredSnapshotCount"] >= 3
            assert exp["deletedDataFiles"] >= 2
            assert exp["deletedDeleteFiles"] >= 1

            # Remote remove_orphan_files on Glue RPC (ListObjectsV2 + S3 DELETE)
            loc = glue.describe("sales.orders")["location"].removeprefix(f"s3://{mod.WAREHOUSE_BUCKET}/").rstrip("/")
            stale_key = f"{loc}/data/stale_remote_orphan.parquet"
            with state.lock:
                state.s3_objects[(mod.WAREHOUSE_BUCKET, stale_key)] = b"remote-orphan"
                state.s3_mtime_ms[(mod.WAREHOUSE_BUCKET, stale_key)] = int((time.time() - 86400 * 5) * 1000)
            cutoff_ms = int((time.time() - 86400) * 1000)
            orph = glue.remove_orphan_files("sales.orders", older_than_ms=cutoff_ms, apply=True)
            assert orph["applied"] is True
            assert orph["deletedFiles"] == 1
            assert (mod.WAREHOUSE_BUCKET, stale_key) not in state.s3_objects

            # Remote Glue RPC rename_table across namespaces
            glue.rename_table("sales.orders", "archive.orders_renamed")
            assert not glue.table_exists("sales.orders")
            assert glue.table_exists("archive.orders_renamed")
            assert sorted(r["id"] for r in sess.read.iceberg("glue.archive.orders_renamed").collect()) == [
                1,
                3,
                4,
                5,
                100,
            ]

        # --- 2. AWS S3 Tables (REST + Control Plane): vended compaction, cherry-pick, managed maintenance ---
        s3t = Catalog.s3_tables(
            table_bucket_arn=mod.BUCKET_ARN,
            region=mod.REGION,
            storage=storage,
            endpoint=f"{origin}iceberg/",
            write_namespaces=("analytics",),
        )
        s3t.create_namespace("analytics")
        with SparkSession.builder.create() as spark:
            spark.register_catalog("s3t", s3t)
            spark.sql(
                "CREATE TABLE s3t.analytics.events (id BIGINT, region STRING) USING iceberg "
                "PARTITIONED BY (region) TBLPROPERTIES ('format-version'='3')"
            )
        s3t_uuid = s3t.inspect("analytics.events")["uuid"]
        with qe.Session() as sess:
            sess.register_catalog("s3t", s3t)
            s1 = sess.createDataFrame(
                pa.table({"id": pa.array([10, 20], pa.int64()), "region": pa.array(["us", "us"], pa.string())})
            ).write_iceberg(
                "s3t.analytics.events",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=s3t_uuid,
                expected_snapshot_id=None,
            )
            s2 = sess.createDataFrame(
                pa.table({"id": pa.array([30], pa.int64()), "region": pa.array(["us"], pa.string())})
            ).write_iceberg(
                "s3t.analytics.events",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=s3t_uuid,
                expected_snapshot_id=s1.snapshot_id,
            )
            s_del = s3t.delete_where(
                "analytics.events",
                "id = 20",
                expected_table_uuid=s3t_uuid,
                expected_snapshot_id=s2.snapshot_id,
            )
            assert s_del.rows == 1

            s_comp = s3t.compact(
                "analytics.events",
                expected_table_uuid=s3t_uuid,
                expected_snapshot_id=s_del.snapshot_id,
                expected_schema_id=0,
                commit_id=uuid4(),
                small_file_bytes=10 << 20,
            )
            assert s_comp.status == "committed"
            assert s_comp.input_files == 2
            assert s_comp.output_files == 1
            assert len(s3t.metadata_table("analytics.events", "delete_files")) == 0
            assert sorted(r["id"] for r in sess.read.iceberg("s3t.analytics.events").collect()) == [10, 30]

            # S3 Tables non-fast-forward cherry-pick
            assert s_comp.snapshot_id is not None
            s3t.create_branch("analytics.events", "stage", s_comp.snapshot_id, expected_table_uuid=s3t_uuid)
            st_r = sess.createDataFrame(
                pa.table({"id": pa.array([99], pa.int64()), "region": pa.array(["us"], pa.string())})
            ).write_iceberg(
                "s3t.analytics.events",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=s3t_uuid,
                expected_snapshot_id=s_comp.snapshot_id,
                branch="stage",
            )
            _ = sess.createDataFrame(
                pa.table({"id": pa.array([40], pa.int64()), "region": pa.array(["eu"], pa.string())})
            ).write_iceberg(
                "s3t.analytics.events",
                mode="append",
                commit_id=uuid4(),
                expected_table_uuid=s3t_uuid,
                expected_snapshot_id=s_comp.snapshot_id,
            )
            assert st_r.snapshot_id is not None
            s3t.cherry_pick("analytics.events", st_r.snapshot_id, expected_table_uuid=s3t_uuid)
            assert sorted(r["id"] for r in sess.read.iceberg("s3t.analytics.events").collect()) == [10, 30, 40, 99]

            # S3 Tables managed maintenance delegation (snapshot expiration + unreferenced file removal)
            exp_s3t = s3t.expire_snapshots(
                "analytics.events",
                older_than_ms=int((time.time() - 7200) * 1000),
                retain_last=2,
                apply=True,
            )
            assert exp_s3t["applied"] is True
            assert exp_s3t["delegatedToManagedMaintenance"] is True
            assert "icebergSnapshotManagement" in exp_s3t["managedMaintenanceMessage"]

            # S3 Tables dry-run orphan planning must NOT invoke ListObjectsV2 on --table-s3 buckets
            orph_plan_s3t = s3t.plan_orphans(
                "analytics.events",
                older_than_ms=int((time.time() - 86400 * 3) * 1000),
            )
            assert orph_plan_s3t["candidateOrphans"] == ()
            orph_dry_s3t = s3t.remove_orphan_files(
                "analytics.events",
                older_than_ms=int((time.time() - 86400 * 3) * 1000),
                apply=False,
            )
            assert orph_dry_s3t["applied"] is False
            assert orph_dry_s3t["delegatedToManagedMaintenance"] is True
            assert "icebergUnreferencedFileRemoval" in orph_dry_s3t["managedMaintenanceMessage"]

            orph_s3t = s3t.remove_orphan_files(
                "analytics.events",
                older_than_ms=int((time.time() - 86400 * 3) * 1000),
                apply=True,
            )
            assert orph_s3t["applied"] is True
            assert orph_s3t["delegatedToManagedMaintenance"] is True
            assert "icebergUnreferencedFileRemoval" in orph_s3t["managedMaintenanceMessage"]

            put_targets = [target for target, _ in state.s3t_maintenance_puts]
            assert "table:analytics.events:icebergSnapshotManagement" in put_targets
            assert "bucket:icebergUnreferencedFileRemoval" in put_targets
    finally:
        server.shutdown()
        server.server_close()
