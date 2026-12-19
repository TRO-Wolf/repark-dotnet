"""Live non-production qualification runner for AWS Glue (RPC & REST) and AWS S3 Tables.

Strictly deny-by-default: requires QENGINE_AWS_LIVE_CONFIRM=nonprod, disposable
qengine_qual_<uuid> namespaces, deterministic cleanup in finally, and sanitized
reports with zero secret, credential, or account-ID leakage.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

import pyarrow as pa
import qengine as qe
from qengine.iceberg import Catalog, s3_storage
from qengine.spark.sql import SparkSession

_REGION_RE = re.compile(r"^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$")
_ACCOUNT_ID_RE = re.compile(r"^\d{12}$")
_NAMESPACE_PREFIX_RE = re.compile(r"^qengine_qual_[a-z0-9_]{0,20}$")
_S3TABLES_ARN_RE = re.compile(
    r"^arn:(aws(?:-cn|-us-gov)?):s3tables:([a-z]{2}(?:-[a-z0-9]+)+-[0-9]+):(\d{12}):bucket/([a-z0-9][a-z0-9-]{1,61}[a-z0-9])$"
)
_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA|AGPA|AIDA|AROA|AIPA|ANPA|ANVA)[A-Z0-9]{16}\b")
_ARN_ACCOUNT_RE = re.compile(r"(arn:aws(?:-cn|-us-gov)?:[a-z0-9-]+:[a-z0-9-]*:)\d{12}(:)")
_HOME_PATH_RE = re.compile(r"/(?:home|Users)/[^/\s\"']+")
_FORBIDDEN_NAME_TOKENS = (
    "prod",
    "production",
    "live",
    "main",
    "master",
    "default",
    "billing",
    "finance",
    "customer",
    "pii",
)
_VENDED_PLACEHOLDER_PREFIX = "s3://qengine-vended-only-placeholder/nonprod/"


class LiveQualificationGuardError(RuntimeError):
    """Raised when non-production safety guards block a live AWS qualification run."""


@dataclass(frozen=True)
class LiveQualificationConfig:
    region: str
    namespace: str
    glue_catalog_id: str | None
    warehouse_s3: str | None
    s3tables_bucket_arn: str | None
    glue_vended_credentials: bool
    multipart_mib: int
    run_spark_checks: bool
    output_path: Path | None


def _contains_forbidden_token(value: str) -> str | None:
    parts = [tok for tok in re.split(r"[^a-z0-9]+", value.lower()) if tok]
    for tok in parts:
        if tok in _FORBIDDEN_NAME_TOKENS:
            return tok
    return None


def _validate_s3_prefix(uri: str) -> str:
    if (
        not uri.startswith("s3://")
        or not uri.endswith("/")
        or any(ch in uri for ch in ("%", "\\", "?", "#", "@"))
        or any(ord(ch) < 32 for ch in uri)
    ):
        raise LiveQualificationGuardError(
            "warehouse_s3 must be a canonical s3://<bucket>/<prefix>/ URI ending with '/'."
        )
    rest = uri.removeprefix("s3://")
    slash = rest.find("/")
    if slash <= 0:
        raise LiveQualificationGuardError("warehouse_s3 must include a bucket name and non-empty prefix.")
    bucket = rest[:slash]
    prefix = rest[slash + 1 :]
    if not prefix or any(seg in ("", ".", "..") for seg in prefix.rstrip("/").split("/")):
        raise LiveQualificationGuardError("warehouse_s3 must include a non-empty, normalized key prefix.")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket) or ".." in bucket:
        raise LiveQualificationGuardError("warehouse_s3 bucket name is invalid.")
    bad_bucket = _contains_forbidden_token(bucket)
    if bad_bucket is not None:
        raise LiveQualificationGuardError(
            f"warehouse_s3 bucket contains forbidden production-like token {bad_bucket!r}."
        )
    bad_prefix = _contains_forbidden_token(prefix)
    if bad_prefix is not None:
        raise LiveQualificationGuardError(
            f"warehouse_s3 prefix contains forbidden production-like token {bad_prefix!r}."
        )
    return uri


def _aws_domain_suffix(region: str) -> str:
    if region.startswith("cn-"):
        return "amazonaws.com.cn"
    return "amazonaws.com"


def validate_live_config(
    *,
    region: str,
    namespace_prefix: str = "qengine_qual_",
    glue_catalog_id: str | None = None,
    warehouse_s3: str | None = None,
    s3tables_bucket_arn: str | None = None,
    glue_vended_credentials: bool = False,
    multipart_mib: int = 68,
    run_spark_checks: bool = True,
    output_path: Path | None = None,
    env: Mapping[str, str] | None = None,
    require_credentials: bool = True,
) -> LiveQualificationConfig:
    """Fail-closed validation before any AWS API or network call is attempted."""
    active_env = os.environ if env is None else env
    if active_env.get("QENGINE_AWS_LIVE_CONFIRM") != "nonprod":
        raise LiveQualificationGuardError(
            "Live AWS qualification is deny-by-default. Set QENGINE_AWS_LIVE_CONFIRM=nonprod "
            "against an isolated non-production AWS account."
        )
    if require_credentials and (not active_env.get("AWS_ACCESS_KEY_ID") or not active_env.get("AWS_SECRET_ACCESS_KEY")):
        raise LiveQualificationGuardError(
            "Live AWS qualification requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in the process environment."
        )
    if not _REGION_RE.fullmatch(region):
        raise LiveQualificationGuardError(f"Invalid AWS region {region!r}.")
    if not _NAMESPACE_PREFIX_RE.fullmatch(namespace_prefix):
        raise LiveQualificationGuardError(
            "namespace_prefix must start with 'qengine_qual_' and contain only lowercase ASCII letters, digits, or '_'."
        )
    bad_ns = _contains_forbidden_token(namespace_prefix)
    if bad_ns is not None:
        raise LiveQualificationGuardError(f"namespace_prefix contains forbidden token {bad_ns!r}.")
    if glue_catalog_id is None and s3tables_bucket_arn is None:
        raise LiveQualificationGuardError(
            "Provide at least one target: --glue-catalog-id and/or --s3tables-bucket-arn."
        )
    if glue_catalog_id is not None:
        if not _ACCOUNT_ID_RE.fullmatch(glue_catalog_id):
            raise LiveQualificationGuardError("glue_catalog_id must be a 12-digit AWS account ID.")
        if warehouse_s3 is None:
            raise LiveQualificationGuardError("Glue qualification requires --warehouse-s3 s3://<bucket>/<prefix>/.")
    validated_warehouse = _validate_s3_prefix(warehouse_s3) if warehouse_s3 is not None else None
    if s3tables_bucket_arn is not None:
        match = _S3TABLES_ARN_RE.fullmatch(s3tables_bucket_arn)
        if not match:
            raise LiveQualificationGuardError("Invalid AWS S3 Tables table bucket ARN.")
        _, arn_region, _, arn_bucket = match.groups()
        if arn_region != region:
            raise LiveQualificationGuardError(
                f"S3 Tables bucket ARN region {arn_region!r} does not match --region {region!r}."
            )
        bad_arn = _contains_forbidden_token(arn_bucket)
        if bad_arn is not None:
            raise LiveQualificationGuardError(
                f"S3 Tables bucket name contains forbidden production-like token {bad_arn!r}."
            )
    if multipart_mib < 0 or multipart_mib > 256:
        raise LiveQualificationGuardError("multipart_mib must be between 0 and 256.")
    namespace = f"{namespace_prefix.rstrip('_')}_{uuid4().hex[:12]}"
    return LiveQualificationConfig(
        region=region,
        namespace=namespace,
        glue_catalog_id=glue_catalog_id,
        warehouse_s3=validated_warehouse,
        s3tables_bucket_arn=s3tables_bucket_arn,
        glue_vended_credentials=glue_vended_credentials,
        multipart_mib=multipart_mib,
        run_spark_checks=run_spark_checks,
        output_path=output_path,
    )


def sanitize_report(
    payload: object,
    *,
    env: Mapping[str, str] | None = None,
    account_ids: tuple[str, ...] = (),
) -> object:
    """Scrub AWS credentials, account IDs, ARNs, and local home paths before output."""
    active_env = os.environ if env is None else env
    secret_literals = [
        val
        for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
        if (val := active_env.get(key))
    ]
    acct_literals = [acct for acct in account_ids if acct and _ACCOUNT_ID_RE.fullmatch(acct)]

    def _scrub_str(text: str) -> str:
        out = text
        for secret in secret_literals:
            out = out.replace(secret, "<redacted-secret>")
        out = _AWS_KEY_RE.sub("<redacted-aws-key>", out)
        out = _ARN_ACCOUNT_RE.sub(r"\1<redacted-account>\2", out)
        for acct in acct_literals:
            out = out.replace(acct, "<redacted-account>")
        out = _HOME_PATH_RE.sub("<redacted-home>", out)
        return out

    def _walk(obj: object) -> object:
        if isinstance(obj, str):
            return _scrub_str(obj)
        if isinstance(obj, Mapping):
            return {str(k): _walk(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [_walk(v) for v in obj]
        if isinstance(obj, tuple):
            return [_walk(v) for v in obj]
        return obj

    return _walk(payload)


def _extract_account_ids(cfg: LiveQualificationConfig) -> tuple[str, ...]:
    ids: list[str] = []
    if cfg.glue_catalog_id is not None:
        ids.append(cfg.glue_catalog_id)
    if cfg.s3tables_bucket_arn is not None:
        match = _S3TABLES_ARN_RE.fullmatch(cfg.s3tables_bucket_arn)
        if match:
            ids.append(match.group(3))
    return tuple(dict.fromkeys(ids))


def run_live_qualification(cfg: LiveQualificationConfig) -> dict[str, Any]:
    """Execute live non-production AWS Glue and/or S3 Tables qualification with deterministic cleanup."""
    started = time.monotonic()
    suffix = _aws_domain_suffix(cfg.region)
    s3_origin = f"https://s3.{cfg.region}.{suffix}/"
    glue_origin = f"https://glue.{cfg.region}.{suffix}/"
    s3tables_origin = f"https://s3tables.{cfg.region}.{suffix}/"
    allowed_s3 = cfg.warehouse_s3 or _VENDED_PLACEHOLDER_PREFIX

    checks: dict[str, Any] = {}
    cleanup_actions: list[tuple[str, Any]] = []
    cleaned: list[str] = []
    cleanup_errors: list[str] = []
    status = "passed"
    primary_error: str | None = None

    sample_schema: dict[str, Any] = {
        "type": "struct",
        "schema-id": 0,
        "fields": [
            {"id": 1, "name": "id", "required": True, "type": "long"},
            {"id": 2, "name": "region", "required": True, "type": "string"},
            {"id": 3, "name": "ts_ns", "required": False, "type": "timestamp_ns"},
        ],
    }
    v2_schema: dict[str, Any] = {
        "type": "struct",
        "schema-id": 0,
        "fields": [
            {"id": 1, "name": "id", "required": True, "type": "long"},
            {"id": 2, "name": "region", "required": True, "type": "string"},
        ],
    }

    with TemporaryDirectory(prefix="qengine-aws-live-") as tmp:
        scratch = Path(tmp) / "scratch"
        scratch.mkdir()
        journal_dir = Path(tmp) / "journal"
        journal_dir.mkdir()
        env_updates: dict[str, str] = {
            "QENGINE_ICEBERG_S3_ORIGIN": s3_origin,
            "QENGINE_ICEBERG_GLUE_ORIGIN": glue_origin,
            "QENGINE_ICEBERG_S3TABLES_ORIGIN": s3tables_origin,
            "QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([allowed_s3]),
            "QENGINE_ICEBERG_SCRATCH_ROOT": str(scratch),
            "QENGINE_ICEBERG_REST_JOURNAL": str(journal_dir),
            "QENGINE_ICEBERG_REMOTE_CATALOG_WRITE": "1",
        }
        if cfg.glue_catalog_id is not None:
            env_updates["QENGINE_ICEBERG_GLUE_CATALOG_ID"] = cfg.glue_catalog_id
        if cfg.s3tables_bucket_arn is not None:
            env_updates["QENGINE_ICEBERG_S3TABLES_BUCKET_ARN"] = cfg.s3tables_bucket_arn

        old_env = {k: os.environ.get(k) for k in env_updates}
        os.environ.update(env_updates)
        try:
            storage = s3_storage(
                endpoint=s3_origin,
                region=cfg.region,
                allowed_locations=[allowed_s3],
                scratch_directory=scratch,
            )

            # 1. AWS Glue (Native RPC + Iceberg REST + V2->V3 upgrade + V3 table)
            if cfg.glue_catalog_id is not None and cfg.warehouse_s3 is not None:
                t0 = time.monotonic()
                glue_rpc = Catalog.glue(
                    region=cfg.region,
                    catalog_id=cfg.glue_catalog_id,
                    storage=storage,
                    endpoint=glue_origin,
                    use_rest=False,
                    write_namespaces=(cfg.namespace,),
                )
                glue_rest = Catalog.glue(
                    region=cfg.region,
                    catalog_id=cfg.glue_catalog_id,
                    storage=storage,
                    endpoint=f"{glue_origin}iceberg/",
                    use_rest=True,
                    request_vended_credentials=cfg.glue_vended_credentials,
                    write_namespaces=(cfg.namespace,),
                )
                ns_loc = f"{cfg.warehouse_s3}{cfg.namespace}/"
                glue_rpc.create_namespace(
                    cfg.namespace,
                    location=ns_loc,
                    description="QEngine disposable live qualification namespace",
                    properties={"qengine_qual": "true"},
                )
                cleanup_actions.append(
                    (f"glue.drop_namespace({cfg.namespace})", lambda: glue_rpc.drop_namespace(cfg.namespace))
                )
                assert glue_rpc.namespace_exists(cfg.namespace) is True

                v2_tbl = f"{cfg.namespace}.orders_v2"
                created_v2 = glue_rest.create_remote_table(
                    v2_tbl,
                    schema=v2_schema,
                    format_version=2,
                    location=f"{ns_loc}orders_v2",
                )
                cleanup_actions.append((f"glue.drop_table({v2_tbl})", lambda: glue_rest.drop_table(v2_tbl)))
                assert created_v2["formatVersion"] == 2
                upgraded = glue_rest.upgrade_format_version(
                    v2_tbl,
                    target_format_version=3,
                    expected_table_uuid=created_v2["tableUuid"],
                )
                assert upgraded.format_version == 3
                assert glue_rpc.table_exists(v2_tbl) is True
                assert "orders_v2" in glue_rpc.list_tables(cfg.namespace)
                assert glue_rpc.metadata_table(v2_tbl, "snapshots").num_rows == 0
                assert qe.read_iceberg(v2_tbl, catalog=glue_rpc).num_rows == 0

                v3_tbl = f"{cfg.namespace}.events_v3"
                created_v3 = glue_rest.create_remote_table(
                    v3_tbl,
                    schema=sample_schema,
                    format_version=3,
                    location=f"{ns_loc}events_v3",
                )
                cleanup_actions.append((f"glue.drop_table({v3_tbl})", lambda: glue_rest.drop_table(v3_tbl)))
                assert created_v3["formatVersion"] == 3
                assert glue_rest.inspect(v3_tbl)["format_version"] == 3
                assert qe.read_iceberg(v3_tbl, catalog=glue_rest).num_rows == 0
                seed_rows = pa.table(
                    {
                        "id": pa.array([1, 2, 3], pa.int64()),
                        "region": pa.array(["east", "west", "east"], pa.string()),
                        "ts_ns": pa.array([1_734_480_000_000_000_000 + i for i in range(3)], pa.timestamp("ns")),
                    }
                )
                with qe.Session() as g_sess:
                    g_sess.register_catalog("glue_rpc", glue_rpc)
                    gw = g_sess.createDataFrame(seed_rows).write_iceberg(
                        f"glue_rpc.{v3_tbl}",
                        mode="append",
                        expected_table_uuid=created_v3["tableUuid"],
                        expected_snapshot_id=None,
                        commit_id=uuid4(),
                    )
                    assert gw.rows == 3
                    gd = glue_rpc.delete_where(
                        v3_tbl,
                        "id = 2",
                        expected_table_uuid=created_v3["tableUuid"],
                        expected_snapshot_id=gw.snapshot_id,
                    )
                    assert gd.rows == 1
                    assert sorted(qe.read_iceberg(v3_tbl, catalog=glue_rpc).column("id").to_pylist()) == [1, 3]

                glue_sql_verified = False
                if cfg.run_spark_checks:
                    glue_ctas_tbl = f"{cfg.namespace}.sql_dml_v3"
                    cleanup_actions.append(
                        (f"glue.drop_table({glue_ctas_tbl})", lambda t=glue_ctas_tbl: glue_rpc.drop_table(t))
                    )
                    g_spark = SparkSession.builder.appName("qengine-aws-live-glue-sql").getOrCreate()
                    try:
                        g_spark.register_catalog("gluecat", glue_rpc)
                        g_spark.createDataFrame(
                            [(1, 10, "east"), (2, 20, "west")], ["id", "amount", "region"]
                        ).createOrReplaceTempView("live_seed")
                        g_spark.createDataFrame(
                            [(2, 25, "west"), (3, 30, "north")], ["id", "amount", "region"]
                        ).createOrReplaceTempView("live_merge")
                        g_spark.sql(
                            f"CREATE TABLE gluecat.{glue_ctas_tbl} USING iceberg "
                            "TBLPROPERTIES ('format-version'='3') "
                            "AS SELECT id, amount, region FROM live_seed"
                        )
                        g_spark.sql(f"UPDATE gluecat.{glue_ctas_tbl} SET amount = amount + 5 WHERE id = 1")
                        g_spark.sql(
                            f"MERGE INTO gluecat.{glue_ctas_tbl} AS t USING live_merge AS s ON t.id = s.id "
                            "WHEN MATCHED THEN UPDATE SET amount = s.amount "
                            "WHEN NOT MATCHED THEN INSERT (id, amount, region) VALUES (s.id, s.amount, s.region)"
                        )
                        g_spark.sql(f"ALTER TABLE gluecat.{glue_ctas_tbl} ADD COLUMN note STRING")
                        g_spark.sql(f"ALTER TABLE gluecat.{glue_ctas_tbl} DROP COLUMN note")
                        got = [
                            (r["id"], r["amount"])
                            for r in g_spark.sql(
                                f"SELECT id, amount FROM gluecat.{glue_ctas_tbl} ORDER BY id"
                            ).collect()
                        ]
                        assert got == [(1, 15), (2, 25), (3, 30)]
                        glue_sql_verified = True
                    finally:
                        g_spark.stop()

                checks["aws_glue"] = {
                    "status": "passed",
                    "rpc_and_rest_verified": True,
                    "v2_to_v3_upgrade_verified": True,
                    "v3_table_verified": True,
                    "v3_writes_and_dv_verified": True,
                    "sql_dml_ddl_verified": glue_sql_verified,
                    "elapsed_seconds": round(time.monotonic() - t0, 3),
                }

            # 2. AWS S3 Tables (Control Plane + Iceberg REST + Vended S3 reads on *--table-s3 + V3)
            if cfg.s3tables_bucket_arn is not None:
                t0 = time.monotonic()
                s3t = Catalog.s3_tables(
                    table_bucket_arn=cfg.s3tables_bucket_arn,
                    region=cfg.region,
                    storage=storage,
                    endpoint=f"{s3tables_origin}iceberg/",
                    request_vended_credentials=True,
                    write_namespaces=(cfg.namespace,),
                )
                bucket_info = s3t.s3_tables_get_bucket(control_endpoint=s3tables_origin)
                assert bucket_info.get("arn") == cfg.s3tables_bucket_arn
                s3t.create_namespace(cfg.namespace)
                cleanup_actions.append(
                    (f"s3tables.drop_namespace({cfg.namespace})", lambda: s3t.drop_namespace(cfg.namespace))
                )
                assert s3t.namespace_exists(cfg.namespace) is True

                s3t_v2 = f"{cfg.namespace}.s3t_orders_v2"
                created_s3t_v2 = s3t.create_remote_table(s3t_v2, schema=v2_schema, format_version=2)
                cleanup_actions.append((f"s3tables.drop_table({s3t_v2})", lambda: s3t.drop_table(s3t_v2)))
                assert created_s3t_v2["formatVersion"] == 2
                upgraded_s3t = s3t.upgrade_format_version(
                    s3t_v2,
                    target_format_version=3,
                    expected_table_uuid=created_s3t_v2["tableUuid"],
                )
                assert upgraded_s3t.format_version == 3

                s3t_v3 = f"{cfg.namespace}.s3t_events_v3"
                created_s3t_v3 = s3t.create_remote_table(s3t_v3, schema=sample_schema, format_version=3)
                cleanup_actions.append((f"s3tables.drop_table({s3t_v3})", lambda: s3t.drop_table(s3t_v3)))
                assert created_s3t_v3["formatVersion"] == 3
                assert s3t.inspect(s3t_v3)["format_version"] == 3
                assert s3t.metadata_table(s3t_v3, "snapshots").num_rows == 0
                assert s3t.metadata_table(s3t_v3, "files").num_rows == 0
                assert qe.read_iceberg(s3t_v3, catalog=s3t).num_rows == 0
                s3t_seed = pa.table(
                    {
                        "id": pa.array([10, 20, 30], pa.int64()),
                        "region": pa.array(["east", "west", "east"], pa.string()),
                        "ts_ns": pa.array([1_734_480_000_000_000_100 + i for i in range(3)], pa.timestamp("ns")),
                    }
                )
                with qe.Session() as s_sess:
                    s_sess.register_catalog("s3t", s3t)
                    sw = s_sess.createDataFrame(s3t_seed).write_iceberg(
                        f"s3t.{s3t_v3}",
                        mode="append",
                        expected_table_uuid=created_s3t_v3["tableUuid"],
                        expected_snapshot_id=None,
                        commit_id=uuid4(),
                    )
                    assert sw.rows == 3
                    sd = s3t.delete_where(
                        s3t_v3,
                        "id = 20",
                        expected_table_uuid=created_s3t_v3["tableUuid"],
                        expected_snapshot_id=sw.snapshot_id,
                    )
                    assert sd.rows == 1
                    assert sorted(qe.read_iceberg(s3t_v3, catalog=s3t).column("id").to_pylist()) == [10, 30]
                maint = s3t.s3_tables_maintenance_status(
                    cfg.namespace, "s3t_events_v3", control_endpoint=s3tables_origin
                )
                assert isinstance(maint, list)

                spark_verified = False
                if cfg.run_spark_checks:
                    spark = (
                        SparkSession.builder.appName("qengine-aws-live-qual")
                        .config("spark.sql.catalog.s3t", "software.amazon.s3tables.iceberg.S3TablesCatalog")
                        .config("spark.sql.catalog.s3t.warehouse", cfg.s3tables_bucket_arn)
                        .config("spark.sql.catalog.s3t.uri", f"{s3tables_origin}iceberg/")
                        .config("spark.sql.catalog.s3t.client.region", cfg.region)
                        .config("spark.sql.catalog.s3t.s3.endpoint", s3_origin)
                        .config("spark.sql.catalog.s3t.allowed-locations", allowed_s3)
                        .config("spark.sql.catalog.s3t.scratch-directory", str(scratch))
                        .config("spark.sql.catalog.s3t.write-namespaces", cfg.namespace)
                        .getOrCreate()
                    )
                    s3t_sql_tbl = f"{cfg.namespace}.s3t_sql_dml_v3"
                    cleanup_actions.append(
                        (f"s3tables.drop_table({s3t_sql_tbl})", lambda t=s3t_sql_tbl: s3t.drop_table(t))
                    )
                    try:
                        rows = [r["id"] for r in spark.sql(f"SELECT id FROM s3t.{s3t_v3} ORDER BY id").collect()]
                        assert rows == [10, 30]
                        snaps = spark.sql(f"SELECT snapshot_id FROM s3t.{s3t_v3}.snapshots").collect()
                        assert len(snaps) == 2
                        spark.createDataFrame(
                            [(1, 10, "east"), (2, 20, "west")], ["id", "amount", "region"]
                        ).createOrReplaceTempView("s3t_live_seed")
                        spark.createDataFrame(
                            [(2, 25, "west"), (3, 30, "north")], ["id", "amount", "region"]
                        ).createOrReplaceTempView("s3t_live_merge")
                        spark.sql(
                            f"CREATE TABLE s3t.{s3t_sql_tbl} USING iceberg "
                            "TBLPROPERTIES ('format-version'='3') "
                            "AS SELECT id, amount, region FROM s3t_live_seed"
                        )
                        spark.sql(f"UPDATE s3t.{s3t_sql_tbl} SET amount = amount + 5 WHERE id = 1")
                        spark.sql(
                            f"MERGE INTO s3t.{s3t_sql_tbl} AS t USING s3t_live_merge AS s ON t.id = s.id "
                            "WHEN MATCHED THEN UPDATE SET amount = s.amount "
                            "WHEN NOT MATCHED THEN INSERT (id, amount, region) VALUES (s.id, s.amount, s.region)"
                        )
                        spark.sql(f"ALTER TABLE s3t.{s3t_sql_tbl} ADD COLUMN note STRING")
                        spark.sql(f"ALTER TABLE s3t.{s3t_sql_tbl} DROP COLUMN note")
                        got_s3t = [
                            (r["id"], r["amount"])
                            for r in spark.sql(f"SELECT id, amount FROM s3t.{s3t_sql_tbl} ORDER BY id").collect()
                        ]
                        assert got_s3t == [(1, 15), (2, 25), (3, 30)]
                        spark_verified = True
                    finally:
                        spark.stop()

                checks["aws_s3_tables"] = {
                    "status": "passed",
                    "control_plane_verified": True,
                    "vended_s3_reads_verified": True,
                    "vended_s3_writes_and_dv_verified": True,
                    "v2_to_v3_upgrade_verified": True,
                    "v3_table_verified": True,
                    "spark_sql_verified": spark_verified,
                    "elapsed_seconds": round(time.monotonic() - t0, 3),
                }
        except Exception as exc:
            status = "failed"
            primary_error = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            for label, action in reversed(cleanup_actions):
                try:
                    action()
                    cleaned.append(label)
                except Exception as exc:
                    cleanup_errors.append(f"{label}: {type(exc).__name__}: {exc}")
            for k, v in old_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    raw_report: dict[str, Any] = {
        "status": status,
        "qengine_version": getattr(qe, "__version__", "unknown"),
        "region": cfg.region,
        "disposable_namespace": cfg.namespace,
        "checks": checks,
        "cleanup": {
            "complete": len(cleanup_errors) == 0,
            "cleaned_resources": cleaned,
            "errors": cleanup_errors,
        },
        "elapsed_seconds": round(time.monotonic() - started, 3),
    }
    if primary_error is not None:
        raw_report["error"] = primary_error
    sanitized = sanitize_report(raw_report, account_ids=_extract_account_ids(cfg))
    assert isinstance(sanitized, dict)
    if cfg.output_path is not None:
        cfg.output_path.parent.mkdir(parents=True, exist_ok=True)
        cfg.output_path.write_text(json.dumps(sanitized, indent=2) + "\n", encoding="utf-8")
    return sanitized


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Live non-production AWS Glue & S3 Tables qualification (deny-by-default)."
    )
    parser.add_argument("--region", required=True, help="AWS region (e.g. us-east-1)")
    parser.add_argument(
        "--namespace-prefix",
        default="qengine_qual_",
        help="Disposable namespace prefix (must start with 'qengine_qual_').",
    )
    parser.add_argument("--glue-catalog-id", default=None, help="Non-prod 12-digit AWS Glue catalog ID.")
    parser.add_argument(
        "--warehouse-s3",
        default=None,
        help="Canonical non-prod s3://<bucket>/<prefix>/ URI ending with '/'.",
    )
    parser.add_argument(
        "--s3tables-bucket-arn",
        default=None,
        help="Non-prod AWS S3 Tables table bucket ARN.",
    )
    parser.add_argument(
        "--glue-vended-credentials",
        action="store_true",
        help="Request Lake Formation vended S3 credentials on Glue Iceberg REST.",
    )
    parser.add_argument("--skip-spark", action="store_true", help="Skip PySpark SparkSession SQL checks.")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path outside the repository to write the sanitized JSON report.",
    )
    parser.add_argument(
        "--dry-run-config",
        action="store_true",
        help="Validate non-production guards and configuration only; make zero AWS calls.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        cfg = validate_live_config(
            region=args.region,
            namespace_prefix=args.namespace_prefix,
            glue_catalog_id=args.glue_catalog_id,
            warehouse_s3=args.warehouse_s3,
            s3tables_bucket_arn=args.s3tables_bucket_arn,
            glue_vended_credentials=args.glue_vended_credentials,
            run_spark_checks=not args.skip_spark,
            output_path=args.output,
            require_credentials=not args.dry_run_config,
        )
    except LiveQualificationGuardError as exc:
        print(f"GUARD BLOCKED: {exc}", file=sys.stderr)
        return 2
    if args.dry_run_config:
        preview = sanitize_report(
            {
                "status": "config_valid",
                "region": cfg.region,
                "disposable_namespace": cfg.namespace,
                "glue_enabled": cfg.glue_catalog_id is not None,
                "s3tables_enabled": cfg.s3tables_bucket_arn is not None,
            },
            account_ids=_extract_account_ids(cfg),
        )
        print(json.dumps(preview, indent=2))
        return 0
    report = run_live_qualification(cfg)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "passed" and report["cleanup"]["complete"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
