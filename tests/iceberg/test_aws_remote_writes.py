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
