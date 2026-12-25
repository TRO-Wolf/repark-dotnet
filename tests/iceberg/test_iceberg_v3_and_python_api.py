"""End-to-end Python tests for Iceberg V3, V2 MoR deletes, refs/WAP, metadata tables, maintenance dry-runs, Glue/S3 Tables config, and Polars-style APIs."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
import repark_dotnet as qe
from repark_dotnet.iceberg import Catalog, IcebergConflict, s3_storage
from repark_dotnet.spark.sql import SparkSession


def _local_catalog(tmp_path: Path, *namespaces: str) -> Catalog:
    cat = Catalog.local(tmp_path / "cat", name="cat", write_namespaces=namespaces)
    for ns in namespaces:
        cat.create_namespace(ns, if_not_exists=True)
    return cat


def test_v3_lifecycle_puffin_dvs_upgrade_and_virtual_columns(tmp_path: Path) -> None:
    cat = _local_catalog(tmp_path, "analytics")
    ts_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("ts_ns", pa.timestamp("ns"), nullable=True),
            pa.field("tz_ns", pa.timestamp("ns", tz="UTC"), nullable=True),
            pa.field("label", pa.string(), nullable=True),
        ]
    )
    tbl_data = pa.table(
        {
            "id": pa.array([10, 20, 30, 40, 50], type=pa.int64()),
            "ts_ns": pa.array([1_734_480_000_000_000_123 + i for i in range(5)], type=pa.timestamp("ns")),
            "tz_ns": pa.array([1_734_480_000_000_000_456 + i for i in range(5)], type=pa.timestamp("ns", tz="UTC")),
            "label": pa.array(["a", "b", "c", "d", "e"], type=pa.string()),
        },
        schema=ts_schema,
    )

    with qe.Session() as session:
        session.register_catalog("cat", cat)
        r1 = session.createDataFrame(tbl_data).write_iceberg(
            "cat.analytics.events_v3",
            mode="create",
            expected_snapshot_id=None,
            commit_id=uuid4(),
            format_version=3,
        )
        assert r1.rows == 5
        assert r1.snapshot_id is not None

        info = cat.inspect("analytics.events_v3")
        assert info["format_version"] == 3

        files_tbl = cat.metadata_table("analytics.events_v3", "data_files")
        assert files_tbl.num_rows == 1
        data_file_path = files_tbl.column("file_path")[0].as_py()

        # Commit v3 Puffin deletion vector removing positions 1 (id=20) and 3 (id=40)
        r2 = cat.delete_positions(
            "analytics.events_v3",
            [(data_file_path, 1), (data_file_path, 3)],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=r1.snapshot_id,
        )
        assert r2.rows == 2

        # Commit a second DV removing position 4 (id=50); C# auto-merges into single DV {1,3,4} and reports net new rows
        r3 = cat.delete_positions(
            "analytics.events_v3",
            [(data_file_path, 4)],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=r2.snapshot_id,
        )
        assert r3.rows == 1

        # Re-deleting an already-deleted position is a no-op with 0 net deleted rows
        r3_noop = cat.delete_positions(
            "analytics.events_v3",
            [(data_file_path, 4)],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=r3.snapshot_id,
        )
        assert r3_noop.rows == 0
        assert r3_noop.status == "unchanged"
        assert r3_noop.snapshot_id == r3.snapshot_id

        # Verify time travel & virtual columns via native Polars-style API
        snap1_rows = qe.read_iceberg("analytics.events_v3", catalog=cat, session=session, snapshot_id=r1.snapshot_id)
        assert sorted(snap1_rows.column("id").to_pylist()) == [10, 20, 30, 40, 50]

        snap2_rows = qe.read_iceberg("analytics.events_v3", catalog=cat, session=session, snapshot_id=r2.snapshot_id)
        assert sorted(snap2_rows.column("id").to_pylist()) == [10, 30, 50]

        latest = qe.read_iceberg(
            "analytics.events_v3",
            catalog=cat,
            session=session,
            columns=["id", "_pos", "_row_id", "_file"],
        ).to_pylist()
        latest.sort(key=lambda row: row["id"])
        assert [(r["id"], r["_pos"], r["_row_id"]) for r in latest] == [(10, 0, 0), (30, 2, 2)]
        assert all(r["_file"] == data_file_path for r in latest)

        # Verify v2 -> v3 in-place upgrade and idempotency
        v2_create = cat.create_table("analytics.legacy_v2", schema=pa.schema([pa.field("id", pa.int64(), False)]))
        assert cat.inspect("analytics.legacy_v2")["format_version"] == 2

        op_id = uuid4()
        up1 = cat.upgrade_format_version(
            "analytics.legacy_v2", expected_table_uuid=v2_create.table_uuid, commit_id=op_id
        )
        assert up1.format_version == 3
        assert up1.status == "committed"
        up2 = cat.upgrade_format_version(
            "analytics.legacy_v2", expected_table_uuid=v2_create.table_uuid, commit_id=op_id
        )
        assert up2.status == "replayed"
        assert cat.inspect("analytics.legacy_v2")["format_version"] == 3


def test_v2_mor_deletes_branches_wap_metadata_tables_and_maintenance(tmp_path: Path) -> None:
    cat = _local_catalog(tmp_path, "db")
    base = pa.table({"id": pa.array([1, 2, 3, 4, 5], pa.int64()), "grp": pa.array(["a", "b", "a", "c", "b"])})
    extra = pa.table({"id": pa.array([6], pa.int64()), "grp": pa.array(["z"])})

    with qe.Session() as session:
        session.register_catalog("cat", cat)
        r1 = session.createDataFrame(base).write_iceberg(
            "cat.db.orders", mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        assert r1.snapshot_id is not None

        data_file = cat.metadata_table("db.orders", "data_files").column("file_path")[0].as_py()

        # V2 MoR position delete (pos 0 -> id=1)
        r2 = cat.delete_positions(
            "db.orders",
            [(data_file, 0)],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=r1.snapshot_id,
        )
        assert r2.rows == 1

        # V2 MoR equality delete (grp == "b" -> id=2, 5)
        eq_keys = session.createDataFrame(pa.table({"grp": pa.array(["b"])}))
        r3 = cat.delete_equality(
            "db.orders",
            eq_keys,
            [2],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=r2.snapshot_id,
        )
        assert r3.rows == 1
        assert sorted(qe.read_iceberg("cat.db.orders", session=session).column("id").to_pylist()) == [3, 4]

        # Branches, Tags, WAP, Fast-Forward, Rollback
        cat.create_tag("db.orders", "release-1", r1.snapshot_id, expected_table_uuid=r1.table_uuid)
        cat.create_branch("db.orders", "staging", r3.snapshot_id or 0, expected_table_uuid=r1.table_uuid)

        wap = session.createDataFrame(extra).write_iceberg(
            "cat.db.orders",
            mode="append",
            expected_snapshot_id=r3.snapshot_id,
            expected_table_uuid=r1.table_uuid,
            commit_id=uuid4(),
            branch="staging",
        )
        assert wap.snapshot_id is not None
        # Main is untouched while staging has row 6!
        assert sorted(qe.read_iceberg("cat.db.orders", session=session).column("id").to_pylist()) == [3, 4]
        assert sorted(qe.read_iceberg("cat.db.orders", session=session, ref="staging").column("id").to_pylist()) == [
            3,
            4,
            6,
        ]

        ff_receipt = cat.fast_forward("db.orders", "main", "staging", expected_table_uuid=r1.table_uuid)
        assert ff_receipt.snapshot_id == wap.snapshot_id
        assert sorted(qe.read_iceberg("cat.db.orders", session=session).column("id").to_pylist()) == [3, 4, 6]

        rb_receipt = cat.rollback_to_snapshot("db.orders", r1.snapshot_id, expected_table_uuid=r1.table_uuid)
        assert rb_receipt.snapshot_id == r1.snapshot_id
        assert sorted(qe.read_iceberg("cat.db.orders", session=session).column("id").to_pylist()) == [1, 2, 3, 4, 5]

        # All 10 metadata tables via catalog API and SQL
        for mname in (
            "snapshots",
            "history",
            "refs",
            "files",
            "data_files",
            "delete_files",
            "manifests",
            "entries",
            "partitions",
            "metadata_log_entries",
        ):
            mt = cat.metadata_table("db.orders", mname)
            assert mt.num_columns > 0

        sql_snaps = session.sql(
            "SELECT snapshot_id, operation, sequence_number FROM cat.db.orders.snapshots ORDER BY sequence_number"
        )
        assert len(sql_snaps.collect()) == 4

        sql_refs = session.sql("SELECT name, type FROM cat.db.orders.refs ORDER BY name").collect()
        assert {r["name"]: r["type"] for r in sql_refs} == {"main": "branch", "release-1": "tag", "staging": "branch"}

        # Strictly read-only maintenance dry-run inventories
        future_ms = int(time.time() * 1000) + 60_000
        exp = cat.plan_expiration("db.orders", older_than_ms=future_ms, retain_last=1)
        assert r1.snapshot_id in exp["retainedSnapshotIds"]
        assert wap.snapshot_id in exp["retainedSnapshotIds"]  # protected by staging branch
        assert exp["blockedByActivity"] is False

        # Drop an unreferenced stale file and verify plan_orphans detects it without deleting it
        table_dir = Path(
            cat.metadata_table("db.orders", "data_files").column("file_path")[0].as_py().removeprefix("file://")
        ).parents[1]
        stale = table_dir / "stale-orphan.parquet"
        stale.write_bytes(b"orphan-bytes")
        old_ts = time.time() - 5 * 86400
        os.utime(stale, (old_ts, old_ts))

        orphans = cat.plan_orphans("db.orders", older_than_ms=int((time.time() - 86400) * 1000))
        assert len(orphans["candidateOrphans"]) == 1
        assert orphans["candidateOrphans"][0]["filePath"].endswith("stale-orphan.parquet")
        assert stale.exists()  # Strictly read-only!

        # Dropping staging branch & release-1 tag works; dropping main fails
        cat.drop_tag("db.orders", "release-1", expected_table_uuid=r1.table_uuid)
        cat.drop_branch("db.orders", "staging", expected_table_uuid=r1.table_uuid)
        with pytest.raises((ValueError, IcebergConflict, qe.QueryError)):
            cat.drop_branch("db.orders", "main", expected_table_uuid=r1.table_uuid)


def test_polars_idiomatic_apis_and_aws_catalog_configs(tmp_path: Path) -> None:
    data = pa.table(
        {
            "k": pa.array(["a", "a", "b", "c"], pa.string()),
            "v": pa.array([10, None, 20, 30], pa.int64()),
        }
    )
    pq_path = tmp_path / "sample.parquet"
    with qe.Session() as session:
        df = qe.from_arrow(data, session=session)
        assert df.columns == ["k", "v"]
        cleaned = (
            df.fill_null(0, subset="v")
            .with_columns(doubled=qe.col("v") * 2)
            .cast({"doubled": "double"})
            .rename({"k": "key"})
            .group_by("key")
            .agg(qe.functions.sum("doubled").alias("total"))
            .sort("key")
        )
        rows = cleaned.to_dicts()
        assert rows == [{"key": "a", "total": 20.0}, {"key": "b", "total": 40.0}, {"key": "c", "total": 60.0}]

        cleaned.sink_parquet(pq_path, overwrite=True)
        roundtrip = qe.read_parquet(pq_path, session=session).to_pylist()
        assert roundtrip == rows

        non_null = df.drop_nulls("v").head(2).unique().to_dicts()
        assert len(non_null) == 2

    # Verify AWS Glue (RPC & REST) and AWS S3 Tables catalog Python + PySpark builder configuration
    s3 = s3_storage(
        endpoint="http://127.0.0.1:9000",
        region="us-east-1",
        allowed_locations=["s3://warehouse/"],
        scratch_directory=tmp_path / "scratch",
    )
    arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/analytics-tables"
    s3t_cat = Catalog.s3_tables(table_bucket_arn=arn, region="us-east-1", storage=s3)
    s3t_wire = json.loads(s3t_cat._remote_json or "{}")
    assert s3t_wire["s3TableBucketArn"] == arn
    assert s3t_wire["requestVendedCredentials"] is True

    glue_rest = Catalog.glue(
        region="us-east-1",
        catalog_id="123456789012",
        storage=s3,
        use_rest=True,
        request_vended_credentials=True,
        write_namespaces=("sales",),
    )
    glue_wire = json.loads(glue_rest._remote_json or "{}")
    assert glue_wire["glueCatalogId"] == "123456789012"
    assert glue_wire["glueUseRest"] is True
    assert glue_wire["requestVendedCredentials"] is True

    spark = (
        SparkSession.builder.appName("aws-config-check")
        .config("spark.sql.catalog.s3t", "software.amazon.s3tables.iceberg.S3TablesCatalog")
        .config("spark.sql.catalog.s3t.warehouse", arn)
        .config("spark.sql.catalog.s3t.client.region", "us-east-1")
        .config("spark.sql.catalog.s3t.s3.endpoint", "http://127.0.0.1:9000")
        .config("spark.sql.catalog.s3t.allowed-locations", "s3://warehouse/")
        .config("spark.sql.catalog.s3t.scratch-directory", str(tmp_path / "scratch"))
        .config("spark.sql.catalog.gluecat", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.gluecat.glue.id", "123456789012")
        .config("spark.sql.catalog.gluecat.glue.use-rest", "true")
        .config("spark.sql.catalog.gluecat.client.region", "us-east-1")
        .config("spark.sql.catalog.gluecat.s3.endpoint", "http://127.0.0.1:9000")
        .config("spark.sql.catalog.gluecat.allowed-locations", "s3://warehouse/")
        .config("spark.sql.catalog.gluecat.scratch-directory", str(tmp_path / "scratch"))
        .getOrCreate()
    )
    try:
        assert "s3t" in spark._session._catalogs
        assert "gluecat" in spark._session._catalogs
    finally:
        spark.stop()


def test_v3_lineage_compaction_mor_delete_where_sort_evolution_and_cherry_pick(tmp_path: Path) -> None:
    cat = _local_catalog(tmp_path, "analytics")
    batch1 = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "region": pa.array(["us", "us", "us"])})
    batch2 = pa.table({"id": pa.array([4, 5, 6], pa.int64()), "region": pa.array(["us", "us", "us"])})
    batch3 = pa.table({"id": pa.array([7], pa.int64()), "region": pa.array(["us"])})

    with qe.Session() as session:
        session.register_catalog("cat", cat)
        # Partitioned V3 table verifies _partition virtual metadata column
        p0 = cat.create_table("analytics.v3_part", schema=batch1.schema, format_version=3)
        pinfo = cat.inspect("analytics.v3_part")
        cat.evolve_partition(
            "analytics.v3_part",
            [{"op": "add", "name": "region", "source_column": "region", "transform": "identity"}],
            expected_table_uuid=p0.table_uuid,
            expected_snapshot_id=None,
            expected_schema_id=pinfo["schema_id"],
            expected_spec_id=pinfo["spec_id"],
            commit_id=uuid4(),
        )
        session.createDataFrame(batch1).write_iceberg(
            "cat.analytics.v3_part",
            mode="append",
            expected_table_uuid=p0.table_uuid,
            expected_snapshot_id=None,
            commit_id=uuid4(),
        )
        part_rows = qe.read_iceberg(
            "analytics.v3_part", catalog=cat, session=session, columns=["id", "_partition"]
        ).to_pylist()
        assert all(json.loads(r["_partition"]) == {"region": "us"} for r in part_rows)

        # Unpartitioned V3 table exercises lineage-preserving compaction, MoR DELETE, sort evolution, and cherry-pick
        r1 = session.createDataFrame(batch1).write_iceberg(
            "cat.analytics.v3_ops",
            mode="create",
            expected_snapshot_id=None,
            commit_id=uuid4(),
            format_version=3,
        )
        r2 = session.createDataFrame(batch2).write_iceberg(
            "cat.analytics.v3_ops",
            mode="append",
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=r1.snapshot_id,
            commit_id=uuid4(),
        )
        assert r2.snapshot_id is not None

        before_compact = qe.read_iceberg(
            "analytics.v3_ops",
            catalog=cat,
            session=session,
            columns=["id", "_row_id", "_last_updated_sequence_number", "_partition"],
        ).to_pylist()
        before_compact.sort(key=lambda r: r["id"])
        before_lineage = [(r["id"], r["_row_id"], r["_last_updated_sequence_number"]) for r in before_compact]
        assert before_lineage == [(1, 0, 1), (2, 1, 1), (3, 2, 1), (4, 3, 2), (5, 4, 2), (6, 5, 2)]
        assert all(r["_partition"] == "{}" for r in before_compact)

        info = cat.inspect("analytics.v3_ops")
        c = cat.compact(
            "analytics.v3_ops",
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=r2.snapshot_id,
            expected_schema_id=info["schema_id"],
            commit_id=uuid4(),
            small_file_bytes=1 << 20,
        )
        assert c.input_files == 2
        assert c.output_files == 1
        assert c.snapshot_id is not None

        after_compact = qe.read_iceberg(
            "analytics.v3_ops",
            catalog=cat,
            session=session,
            columns=["id", "_row_id", "_last_updated_sequence_number"],
        ).to_pylist()
        after_compact.sort(key=lambda r: r["id"])
        assert [(r["id"], r["_row_id"], r["_last_updated_sequence_number"]) for r in after_compact] == before_lineage

        compacted_file = cat.metadata_table("analytics.v3_ops", "data_files").column("file_path")[0].as_py()

        # MoR DELETE via Column expression and SQL string both emit v3 Puffin DVs without rewriting data files
        d1 = cat.delete_where(
            "analytics.v3_ops",
            qe.col("id") == 2,
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=c.snapshot_id,
        )
        assert d1.rows == 1
        d2 = cat.delete_where(
            "analytics.v3_ops",
            "id = 5",
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=d1.snapshot_id,
        )
        assert d2.rows == 1  # net newly deleted rows even though the merged DV covers 2 cumulative positions
        assert cat.metadata_table("analytics.v3_ops", "data_files").column("file_path").to_pylist() == [compacted_file]
        del_formats = cat.metadata_table("analytics.v3_ops", "delete_files").column("file_format").to_pylist()
        assert del_formats == ["PUFFIN"]

        surviving = qe.read_iceberg(
            "analytics.v3_ops",
            catalog=cat,
            session=session,
            columns=["id", "_row_id"],
        ).to_pylist()
        surviving.sort(key=lambda r: r["id"])
        assert [(r["id"], r["_row_id"]) for r in surviving] == [(1, 0), (3, 2), (4, 3), (6, 5)]

        # Sort order evolution: single-column, idempotent replay, v3 multi-arg, and reset to unsorted (0)
        sort_op = uuid4()
        s1 = cat.evolve_sort_order(
            "analytics.v3_ops",
            [{"source_column": "id", "direction": "desc", "null_order": "nulls-last"}],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=d2.snapshot_id,
            expected_schema_id=info["schema_id"],
            commit_id=sort_op,
        )
        assert s1.sort_order_id == 1
        assert s1.status == "committed"
        s1_replay = cat.evolve_sort_order(
            "analytics.v3_ops",
            [{"source_column": "id", "direction": "desc", "null_order": "nulls-last"}],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=d2.snapshot_id,
            expected_schema_id=info["schema_id"],
            commit_id=sort_op,
        )
        assert s1_replay.status == "replayed"
        assert s1_replay.sort_order_id == 1

        with pytest.raises(ValueError, match="multiple source columns"):
            cat.evolve_sort_order(
                "analytics.v3_ops",
                [{"source_columns": ["region", "id"], "transform": "identity", "direction": "asc"}],
                expected_table_uuid=r1.table_uuid,
                expected_snapshot_id=d2.snapshot_id,
                expected_schema_id=info["schema_id"],
                commit_id=uuid4(),
            )

        s2 = cat.evolve_sort_order(
            "analytics.v3_ops",
            [{"source_columns": ["region", "id"], "transform": "bucket[16]", "direction": "asc"}],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=d2.snapshot_id,
            expected_schema_id=info["schema_id"],
            commit_id=uuid4(),
        )
        assert s2.sort_order_id == 2

        s0 = cat.evolve_sort_order(
            "analytics.v3_ops",
            [],
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=d2.snapshot_id,
            expected_schema_id=info["schema_id"],
            commit_id=uuid4(),
        )
        assert s0.sort_order_id == 0

        # Cherry-pick an append staged on a branch onto main
        assert d2.snapshot_id is not None
        cat.create_branch("analytics.v3_ops", "stage", d2.snapshot_id, expected_table_uuid=r1.table_uuid)
        staged = session.createDataFrame(batch3).write_iceberg(
            "cat.analytics.v3_ops",
            mode="append",
            expected_table_uuid=r1.table_uuid,
            expected_snapshot_id=d2.snapshot_id,
            commit_id=uuid4(),
            branch="stage",
        )
        assert staged.snapshot_id is not None
        assert sorted(qe.read_iceberg("cat.analytics.v3_ops", session=session).column("id").to_pylist()) == [1, 3, 4, 6]
        cp_receipt = cat.cherry_pick("analytics.v3_ops", staged.snapshot_id, expected_table_uuid=r1.table_uuid)
        assert cp_receipt.snapshot_id == staged.snapshot_id
        assert sorted(qe.read_iceberg("cat.analytics.v3_ops", session=session).column("id").to_pylist()) == [
            1,
            3,
            4,
            6,
            7,
        ]

        # V2 table MoR delete_where emits Parquet position delete without rewriting data files
        v2 = session.createDataFrame(batch1).write_iceberg(
            "cat.analytics.v2_mor", mode="create", expected_snapshot_id=None, commit_id=uuid4(), format_version=2
        )
        v2_file = cat.metadata_table("analytics.v2_mor", "data_files").column("file_path")[0].as_py()
        cat.delete_where(
            "analytics.v2_mor",
            "id = 2",
            expected_table_uuid=v2.table_uuid,
            expected_snapshot_id=v2.snapshot_id,
        )
        assert cat.metadata_table("analytics.v2_mor", "data_files").column("file_path").to_pylist() == [v2_file]
        assert cat.metadata_table("analytics.v2_mor", "delete_files").column("file_format").to_pylist() == ["PARQUET"]
        assert sorted(qe.read_iceberg("cat.analytics.v2_mor", session=session).column("id").to_pylist()) == [1, 3]


def test_v3_spark_sql_cow_update_and_delete_preserve_row_lineage(tmp_path: Path) -> None:
    cat_root = tmp_path / "cat"
    cat = Catalog.local(cat_root, name="cat", write_namespaces=("sales",))
    cat.create_namespace("sales", if_not_exists=True)
    seed = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int64()),
            "val": pa.array([10, 20, 30], pa.int64()),
        }
    )
    with qe.Session() as session:
        session.register_catalog("cat", cat)
        session.createDataFrame(seed).write_iceberg(
            "cat.sales.v3_sql", mode="create", expected_snapshot_id=None, commit_id=uuid4(), format_version=3
        )

    with SparkSession.builder.create() as spark:
        spark.register_catalog("cat", cat)
        spark.sql("UPDATE cat.sales.v3_sql SET val = val + 100 WHERE id = 2")
        spark.sql("DELETE FROM cat.sales.v3_sql WHERE id = 1")
        spark.createDataFrame([(2, 999), (4, 40)], ["id", "val"]).createOrReplaceTempView("merge_src")
        spark.sql(
            "MERGE INTO cat.sales.v3_sql AS t USING merge_src AS s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET val = s.val "
            "WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)"
        )

    with qe.Session() as session:
        rows = qe.read_iceberg(
            "sales.v3_sql",
            catalog=cat,
            session=session,
            columns=["id", "val", "_row_id", "_last_updated_sequence_number"],
        ).to_pylist()
        rows.sort(key=lambda r: r["id"])
        assert [(r["id"], r["val"], r["_row_id"], r["_last_updated_sequence_number"]) for r in rows[:2]] == [
            (2, 999, 1, 4),
            (3, 30, 2, 1),
        ]
        # Newly inserted row 4 gets a fresh monotonic _row_id and MERGE commit sequence 4
        assert rows[2]["id"] == 4
        assert rows[2]["val"] == 40
        assert rows[2]["_row_id"] >= 3
        assert rows[2]["_last_updated_sequence_number"] == 4


def test_remote_read_only_catalogs_block_mutations_and_reject_zero_uuid(tmp_path: Path) -> None:
    s3 = s3_storage(
        endpoint="http://127.0.0.1:9000",
        region="us-east-1",
        allowed_locations=["s3://warehouse/"],
        scratch_directory=tmp_path / "scratch",
    )
    ro_rest = Catalog.rest("http://127.0.0.1:9999", storage=s3, warehouse="wh", write_namespaces=())
    with pytest.raises(PermissionError, match="read-only"):
        ro_rest.drop_table("db.t")
    with pytest.raises(PermissionError, match="read-only"):
        ro_rest.drop_namespace("db")
    with pytest.raises(PermissionError, match="read-only"):
        ro_rest.rename_table("db.a", "db.b")
    with pytest.raises(PermissionError, match="read-only"):
        ro_rest.create_remote_table("db.t", {"type": "struct", "schema-id": 0, "fields": []})
    with pytest.raises(PermissionError, match="read-only"):
        ro_rest.upgrade_format_version("db.t")
    with pytest.raises(PermissionError, match="read-only"):
        ro_rest.create_namespace("db")

    arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/ro-tables"
    ro_s3t = Catalog.s3_tables(table_bucket_arn=arn, region="us-east-1", storage=s3, write_namespaces=())
    with pytest.raises(PermissionError, match="read-only"):
        ro_s3t.s3_tables_delete_bucket()
    with pytest.raises(PermissionError, match="read-only"):
        ro_s3t.s3_tables_delete_table("db", "t")
    with pytest.raises(PermissionError, match="read-only"):
        ro_s3t.s3_tables_create_namespace("db")

    cat = _local_catalog(tmp_path, "db")
    zero_uuid = "00000000-0000-0000-0000-000000000000"
    with pytest.raises(ValueError, match="nonempty UUID"):
        cat.delete_where("db.t", "id = 1", expected_table_uuid=uuid4(), commit_id=zero_uuid)
    with pytest.raises(ValueError, match="nonempty UUID"):
        cat.upgrade_format_version("db.t", commit_id=zero_uuid)


def test_mor_delete_replay_and_partitioned_delete_where_and_v3_overwrite_where(tmp_path: Path) -> None:
    cat = _local_catalog(tmp_path, "db")
    seed = pa.table(
        {
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "region": pa.array(["us", "us", "eu", "eu"], pa.string()),
            "val": pa.array([10, 20, 30, 40], pa.int64()),
        }
    )

    with qe.Session() as session:
        session.register_catalog("cat", cat)

        # Partitioned V3 MoR delete_where + idempotent replay with same (commit_id, expected_snapshot_id)
        p3 = cat.create_table("db.part_v3", schema=seed.schema, format_version=3)
        p3_info = cat.inspect("db.part_v3")
        cat.evolve_partition(
            "db.part_v3",
            [{"op": "add", "name": "region", "source_column": "region", "transform": "identity"}],
            expected_table_uuid=p3.table_uuid,
            expected_snapshot_id=None,
            expected_schema_id=p3_info["schema_id"],
            expected_spec_id=p3_info["spec_id"],
            commit_id=uuid4(),
        )
        w3 = session.createDataFrame(seed).write_iceberg(
            "cat.db.part_v3",
            mode="append",
            expected_table_uuid=p3.table_uuid,
            expected_snapshot_id=None,
            commit_id=uuid4(),
        )
        op_v3 = uuid4()
        d1 = cat.delete_where(
            "db.part_v3",
            "id = 2 OR id = 3",
            expected_table_uuid=p3.table_uuid,
            expected_snapshot_id=w3.snapshot_id,
            commit_id=op_v3,
        )
        assert d1.status == "committed"
        d1_replay = cat.delete_where(
            "db.part_v3",
            "id = 2 OR id = 3",
            expected_table_uuid=p3.table_uuid,
            expected_snapshot_id=w3.snapshot_id,
            commit_id=op_v3,
        )
        assert d1_replay.status == "replayed"
        assert d1_replay.snapshot_id == d1.snapshot_id
        assert sorted(qe.read_iceberg("cat.db.part_v3", session=session).column("id").to_pylist()) == [1, 4]

        # Partitioned V2 MoR delete_where + delete_positions replay
        p2 = cat.create_table("db.part_v2", schema=seed.schema, format_version=2)
        p2_info = cat.inspect("db.part_v2")
        cat.evolve_partition(
            "db.part_v2",
            [{"op": "add", "name": "region", "source_column": "region", "transform": "identity"}],
            expected_table_uuid=p2.table_uuid,
            expected_snapshot_id=None,
            expected_schema_id=p2_info["schema_id"],
            expected_spec_id=p2_info["spec_id"],
            commit_id=uuid4(),
        )
        w2 = session.createDataFrame(seed).write_iceberg(
            "cat.db.part_v2",
            mode="append",
            expected_table_uuid=p2.table_uuid,
            expected_snapshot_id=None,
            commit_id=uuid4(),
        )
        d2 = cat.delete_where(
            "db.part_v2",
            "id = 1 OR id = 4",
            expected_table_uuid=p2.table_uuid,
            expected_snapshot_id=w2.snapshot_id,
        )
        assert d2.status == "committed"
        assert sorted(qe.read_iceberg("cat.db.part_v2", session=session).column("id").to_pylist()) == [2, 3]

        # delete_positions replay on V3 table
        files_v3 = cat.metadata_table("db.part_v3", "data_files").column("file_path").to_pylist()
        op_pos = uuid4()
        dp1 = cat.delete_positions(
            "db.part_v3",
            [(files_v3[0], 0)],
            expected_table_uuid=p3.table_uuid,
            expected_snapshot_id=d1.snapshot_id,
            commit_id=op_pos,
        )
        dp1_replay = cat.delete_positions(
            "db.part_v3",
            [(files_v3[0], 0)],
            expected_table_uuid=p3.table_uuid,
            expected_snapshot_id=d1.snapshot_id,
            commit_id=op_pos,
        )
        assert dp1_replay.status == "replayed"
        assert dp1_replay.snapshot_id == dp1.snapshot_id

        # V3 overwriteWhere preserves _row_id and _last_updated_sequence_number on untouched surviving rows
        session.createDataFrame(seed).write_iceberg(
            "cat.db.ow_v3", mode="create", expected_snapshot_id=None, commit_id=uuid4(), format_version=3
        )
        with SparkSession.builder.create() as spark:
            spark.register_catalog("cat", cat)
            replacement = spark.createDataFrame([(1, "us", 111)], ["id", "region", "val"])
            replacement.writeTo("cat.db.ow_v3").overwrite(qe.col("id") == 1)
        ow_rows = qe.read_iceberg(
            "db.ow_v3",
            catalog=cat,
            session=session,
            columns=["id", "val", "_row_id", "_last_updated_sequence_number"],
        ).to_pylist()
        ow_rows.sort(key=lambda r: r["id"])
        assert [(r["id"], r["val"], r["_row_id"], r["_last_updated_sequence_number"]) for r in ow_rows[1:]] == [
            (2, 20, 1, 1),
            (3, 30, 2, 1),
            (4, 40, 3, 1),
        ]
        assert ow_rows[0]["id"] == 1
        assert ow_rows[0]["val"] == 111
        assert ow_rows[0]["_row_id"] >= 4
        assert ow_rows[0]["_last_updated_sequence_number"] == 2

        # Partitioned equality deletes succeed when equality_field_ids cover partition source columns and fail cleanly otherwise
        p_eq = cat.create_table("db.part_eq", schema=seed.schema)
        p_eq_info = cat.inspect("db.part_eq")
        cat.evolve_partition(
            "db.part_eq",
            [{"op": "add", "name": "region", "source_column": "region", "transform": "identity"}],
            expected_table_uuid=p_eq.table_uuid,
            expected_snapshot_id=None,
            expected_schema_id=p_eq_info["schema_id"],
            expected_spec_id=p_eq_info["spec_id"],
            commit_id=uuid4(),
        )
        w_eq = session.createDataFrame(seed).write_iceberg(
            "cat.db.part_eq",
            mode="append",
            expected_table_uuid=p_eq.table_uuid,
            expected_snapshot_id=None,
            commit_id=uuid4(),
        )
        # Missing partition source column ('region', field_id=2) fails cleanly
        with pytest.raises(Exception, match="partition source field"):
            cat.delete_equality(
                "db.part_eq",
                session.createDataFrame(pa.table({"id": pa.array([1], pa.int64())})),
                equality_field_ids=[1],
                expected_table_uuid=p_eq.table_uuid,
                expected_snapshot_id=w_eq.snapshot_id,
            )
        # Covering partition source column ('region', field_id=2) writes partitioned equality delete files cleanly
        eq_receipt = cat.delete_equality(
            "db.part_eq",
            session.createDataFrame(
                pa.table({"id": pa.array([1, 4], pa.int64()), "region": pa.array(["us", "eu"], pa.string())})
            ),
            equality_field_ids=[1, 2],
            expected_table_uuid=p_eq.table_uuid,
            expected_snapshot_id=w_eq.snapshot_id,
        )
        assert eq_receipt.rows == 2
        assert sorted(qe.read_iceberg("cat.db.part_eq", session=session).column("id").to_pylist()) == [2, 3]

        # plan_expiration honors explicit deterministic now_ms for branch max_snapshot_age_ms
        cat.replace_branch(
            "db.part_eq",
            "main",
            eq_receipt.snapshot_id or 0,
            expected_table_uuid=p_eq.table_uuid,
            options={"min_snapshots_to_keep": 1, "max_snapshot_age_ms": 5_000},
        )
        snaps = cat.snapshots("db.part_eq")
        w_ts = next(s["timestamp_ms"] for s in snaps if s["snapshot_id"] == w_eq.snapshot_id)
        # With older_than_ms = w_ts + 2_000 (which alone would double-subtract with 5_000 to retain),
        # explicit now_ms = w_ts + 10_000 yields branch ageCutoff = w_ts + 5_000 > w_ts -> w_eq expirable!
        plan_exp = cat.plan_expiration("db.part_eq", older_than_ms=w_ts + 2_000, retain_last=1, now_ms=w_ts + 10_000)
        assert w_eq.snapshot_id in plan_exp["expirableSnapshotIds"]
        # With now_ms = w_ts + 500, ageCutoff = w_ts - 4_500 <= w_ts -> w_eq retained!
        plan_ret = cat.plan_expiration("db.part_eq", older_than_ms=w_ts + 10_000, retain_last=1, now_ms=w_ts + 500)
        assert w_eq.snapshot_id in plan_ret["retainedSnapshotIds"]
