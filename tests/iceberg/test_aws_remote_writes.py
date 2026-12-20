"""End-to-end loopback tests for remote AWS Glue (RPC & REST) and S3 Tables writes, V3 DVs, refs, and guards."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType
from uuid import uuid4

import pyarrow as pa
import pytest
import qengine as qe
from qengine.iceberg import Catalog, s3_storage
from qengine.spark.sql import SparkSession


def _load_aws_qual_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_aws_glue_s3tables.py"
    spec = importlib.util.spec_from_file_location("qualify_aws_glue_s3tables_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_aws_glue_and_s3tables_remote_writes_dvs_refs_and_spark() -> None:
    mod = _load_aws_qual_module()
    result = mod.run_qualification()
    assert result["status"] == "passed"
    assert result["vended_s3_puts"] >= 1
    assert result["glue_update_table_calls"] >= 1
    assert result["rest_commit_calls"] >= 1
    assert result["remote_writes_and_dvs_verified"] is True
    assert result["spark_sql_verified"] is True


def test_aws_s3tables_without_config_endpoints_and_inline_create_vended_creds() -> None:
    """Live AWS S3 Tables omits 'endpoints' in /v1/config and uses ambient IAM creds on --table-s3 buckets."""
    mod = _load_aws_qual_module()
    result = mod.run_qualification(
        omit_config_endpoints=True,
        omit_create_vended_creds=True,
        s3t_ambient_no_vending=True,
    )
    assert result["status"] == "passed"
    assert result["ambient_table_s3_puts"] >= 1
    assert result["remote_writes_and_dvs_verified"] is True
    assert result["spark_sql_verified"] is True


def test_aws_wave7_faults_multipart_sse_and_130_file_v2_v3_lifecycle() -> None:
    """Strict AWS fault-injection recovery, SSE-KMS, multipart upload+abort, and 130-file V2/V3 lifecycles."""
    mod = _load_aws_qual_module()
    result = mod.run_wave7_fault_and_scale_qualification()
    assert result["status"] == "passed"
    assert result["multipart_completes"] >= 1
    assert result["multipart_aborts"] >= 1
    assert result["sse_kms_puts"] >= 1
    assert result["s3_503_injected"] >= 2
    assert result["glue_429_injected"] >= 1
    assert result["s3t_429_injected"] >= 1
    assert result["glue_cme_injected"] >= 1
    assert result["vended_rotations"] >= 2
    assert result["rest_pages_served"] >= 2
    assert result["same_table_130_file_v2_v3_lifecycles_verified"] == 6


def test_aws_wave5_strict_wire_equivalence_concurrency_lost_ack_and_cache() -> None:
    """Strict S3 Tables wire enforcement, 16-cell V2/V3×COW/MOR matrix, evolution, concurrency, lost-ACK & cache."""
    mod = _load_aws_qual_module()
    result = mod.run_wave5_strict_aws_qualification()
    assert result["status"] == "passed"
    assert result["differential_matrix_cases"] == 16
    assert result["s3t_forbidden_s3_ops_rejected"] == 0
    assert result["glue_pages_served"] >= 4
    assert result["lf_denied_rejected"] >= 2
    assert result["lf_read_only_puts_rejected"] >= 1
    assert result["lost_acks_injected"] == 2
    assert result["s3t_version_token_conflicts"] >= 1
    assert result["vended_sse_kms_puts"] >= 5
    assert result["cache_matrix_verified"] is True


def test_sql_show_namespaces_tables_and_views_local(tmp_path: Path) -> None:
    (tmp_path / "lake" / "warehouse").mkdir(parents=True)
    cat = Catalog.local(tmp_path / "lake", name="lab", write_namespaces=("sales", "analytics"))
    assert cat.list_namespaces() == ()
    cat.create_namespace("sales")
    cat.create_namespace("analytics")
    assert cat.list_namespaces() == (("analytics",), ("sales",))

    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", cat)
        spark.createDataFrame([(1, "east")], "id BIGINT, region STRING").createOrReplaceTempView("tmp_orders")
        spark.sql("CREATE TABLE lab.sales.orders USING iceberg AS SELECT id, region FROM tmp_orders")

        assert [r.namespace for r in spark.sql("SHOW NAMESPACES IN lab;").collect()] == ["analytics", "sales"]
        assert [r.namespace for r in spark.sql("SHOW SCHEMAS FROM lab").collect()] == ["analytics", "sales"]
        # Bare SHOW NAMESPACES resolves the sole registered catalog cleanly.
        assert [r.namespace for r in spark.sql("SHOW NAMESPACES").collect()] == ["analytics", "sales"]

        tbl_rows = [(r.namespace, r.tableName, r.isTemporary) for r in spark.sql("SHOW TABLES IN lab.sales;").collect()]
        assert tbl_rows == [("sales", "orders", False)]
        assert [(r.namespace, r.tableName, r.isTemporary) for r in spark.sql("SHOW TABLES IN sales").collect()] == [
            ("sales", "orders", False)
        ]
        assert [(r.namespace, r.tableName, r.isTemporary) for r in spark.sql("SHOW TABLES").collect()] == [
            ("", "tmp_orders", True)
        ]
        assert [(r.namespace, r.viewName, r.isTemporary) for r in spark.sql("SHOW VIEWS").collect()] == [
            ("", "tmp_orders", True)
        ]

        with pytest.raises(ValueError, match="Unknown catalog"):
            spark.sql("SHOW NAMESPACES IN missing_cat")
        with pytest.raises(NotImplementedError, match="Unsupported SHOW"):
            spark.sql("SHOW FUNCTIONS")


def test_remote_aws_write_and_ref_mutations_fail_closed_without_host_opt_in(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    journal = tmp_path / "journal"
    journal.mkdir()
    bucket_arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/dev-tables"
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIATESTLOOPBACK0001")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "loopback-secret-key-only")
    monkeypatch.setenv("QENGINE_ICEBERG_S3_ORIGIN", "http://127.0.0.1:9/")
    monkeypatch.setenv("QENGINE_ICEBERG_S3TABLES_ORIGIN", "http://127.0.0.1:9/")
    monkeypatch.setenv("QENGINE_ICEBERG_S3TABLES_BUCKET_ARN", bucket_arn)
    monkeypatch.setenv("QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS", json.dumps(["s3://qengine-qual/"]))
    monkeypatch.setenv("QENGINE_ICEBERG_SCRATCH_ROOT", str(scratch))
    monkeypatch.setenv("QENGINE_ICEBERG_REST_JOURNAL", str(journal))
    monkeypatch.delenv("QENGINE_ICEBERG_REMOTE_CATALOG_WRITE", raising=False)
    monkeypatch.delenv("QENGINE_ICEBERG_REST_WRITE_TABLE", raising=False)

    storage = s3_storage(
        endpoint="http://127.0.0.1:9/",
        region="us-east-1",
        allowed_locations=["s3://qengine-qual/"],
        scratch_directory=scratch,
    )
    s3t = Catalog.s3_tables(
        table_bucket_arn=bucket_arn,
        region="us-east-1",
        storage=storage,
        endpoint="http://127.0.0.1:9/iceberg/",
        write_namespaces=("sales",),
    )
    with qe.Session() as session:
        session.register_catalog("s3t", s3t)
        df = session.createDataFrame(pa.table({"id": pa.array([1], pa.int64())}))
        with pytest.raises(qe.QueryError, match="QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1"):
            df.write_iceberg(
                "s3t.sales.orders",
                mode="append",
                expected_table_uuid=uuid4(),
                expected_snapshot_id=None,
                commit_id=uuid4(),
            )
    with pytest.raises(qe.QueryError, match="QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1"):
        s3t.create_branch("sales.orders", "audit", 1, expected_table_uuid=uuid4())
    with pytest.raises(qe.QueryError, match="QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1"):
        s3t.delete_where("sales.orders", "id = 1", expected_table_uuid=uuid4())
    with pytest.raises(qe.QueryError, match="QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1"):
        s3t.evolve_schema(
            "sales.orders",
            [{"op": "add", "column": "note", "type": "string"}],
            expected_table_uuid=uuid4(),
            expected_snapshot_id=None,
            expected_schema_id=0,
            commit_id=uuid4(),
        )
    with pytest.raises(qe.QueryError, match="QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1"):
        s3t.evolve_partition(
            "sales.orders",
            [{"op": "add", "name": "id_bkt", "source_column": "id", "transform": "bucket[4]"}],
            expected_table_uuid=uuid4(),
            expected_snapshot_id=None,
            expected_schema_id=0,
            expected_spec_id=0,
            commit_id=uuid4(),
        )
    with pytest.raises(qe.QueryError, match="QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1"):
        s3t.set_properties(
            "sales.orders",
            {"tier": "gold"},
            expected_table_uuid=uuid4(),
            expected_snapshot_id=None,
            commit_id=uuid4(),
        )
    with SparkSession.builder.create() as spark:
        spark.register_catalog("s3t", s3t)
        with pytest.raises(PermissionError, match="pre-existing"):
            spark.sql("CREATE TABLE s3t.sales.denied USING iceberg AS SELECT CAST(1 AS BIGINT) AS id")


def test_session_release_source_never_deadlocks_from_gc_thread() -> None:
    import gc
    import threading

    with qe.Session() as session:
        dead: list[object] = [session.createDataFrame(pa.table({"id": pa.array([i], pa.int64())})) for i in range(4)]
        assert session.staging_metrics["files"] == 4
        done = threading.Event()

        def collect_on_other_thread() -> None:
            dead.clear()
            gc.collect()
            done.set()

        with session._lock:
            worker = threading.Thread(target=collect_on_other_thread)
            worker.start()
            assert done.wait(5.0), "GC finalizer deadlocked while Session._lock was held"
            worker.join(timeout=5.0)
        assert session.staging_metrics["files"] == 0
        assert session.staging_metrics["bytes"] == 0
