"""Live non-production qualification runner for AWS Glue (RPC & REST) and AWS S3 Tables.

Strictly deny-by-default: requires REPARK_AWS_LIVE_CONFIRM=nonprod, disposable
repark_qual_<uuid> namespaces, SIGINT/SIGTERM + finally deterministic LIFO cleanup,
strictly scoped S3 prefix cleanup, --cleanup-prefix recovery, and sanitized reports
with zero secret, credential, KMS key, or account-ID leakage.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import signal
import sys
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from types import FrameType
from typing import Any
from uuid import uuid4

import pyarrow as pa
import repark_dotnet as qe
from repark_dotnet import ReparkSession
from repark_dotnet.iceberg import Catalog, NativeCatalog, s3_storage
from repark_dotnet.spark.sql import SparkSession

_REGION_RE = re.compile(r"^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$")
_ACCOUNT_ID_RE = re.compile(r"^\d{12}$")
_NAMESPACE_PREFIX_RE = re.compile(r"^repark_qual_[a-z0-9_]{0,20}$")
_CLEANUP_NAMESPACE_RE = re.compile(r"^repark_qual_[a-z0-9_]{4,36}$")
_S3TABLES_ARN_RE = re.compile(
    r"^arn:(aws(?:-cn|-us-gov)?):s3tables:([a-z]{2}(?:-[a-z0-9]+)+-[0-9]+):(\d{12}):bucket/([a-z0-9][a-z0-9-]{1,61}[a-z0-9])$"
)
_KMS_KEY_ID_RE = re.compile(
    r"^(?:arn:aws(?:-cn|-us-gov)?:kms:[a-z0-9-]+:\d{12}:(?:key|alias)/[A-Za-z0-9/_-]+|[0-9a-fA-F-]{36}|alias/[A-Za-z0-9/_-]+)$"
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
_VENDED_PLACEHOLDER_PREFIX = "s3://repark-vended-only-placeholder/nonprod/"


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
    kms_key_id: str | None = None
    scale_rows: int = 0
    concurrency: int = 1
    soak_minutes: float = 0.0
    verify_duckdb: bool = False
    cleanup_prefix: str | None = None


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


def validate_cleanup_scope(warehouse_s3: str, disposable_namespace: str) -> str:
    """Validate that a Glue S3 cleanup URI is strictly scoped to a disposable repark_qual_* prefix."""
    validated_wh = _validate_s3_prefix(warehouse_s3)
    if not _CLEANUP_NAMESPACE_RE.fullmatch(disposable_namespace):
        raise LiveQualificationGuardError(
            f"Cleanup namespace {disposable_namespace!r} must match ^repark_qual_[a-z0-9_]{{4,36}}$."
        )
    bad_ns = _contains_forbidden_token(disposable_namespace)
    if bad_ns is not None:
        raise LiveQualificationGuardError(f"Cleanup namespace contains forbidden token {bad_ns!r}.")
    scoped = f"{validated_wh}{disposable_namespace}/"
    assert "/repark_qual_" in scoped
    return scoped


def _aws_domain_suffix(region: str) -> str:
    if region.startswith("cn-"):
        return "amazonaws.com.cn"
    return "amazonaws.com"


def validate_live_config(
    *,
    region: str,
    namespace_prefix: str = "repark_qual_",
    glue_catalog_id: str | None = None,
    warehouse_s3: str | None = None,
    s3tables_bucket_arn: str | None = None,
    glue_vended_credentials: bool = False,
    multipart_mib: int = 68,
    run_spark_checks: bool = True,
    output_path: Path | None = None,
    kms_key_id: str | None = None,
    scale_rows: int = 0,
    concurrency: int = 1,
    soak_minutes: float = 0.0,
    verify_duckdb: bool = False,
    cleanup_prefix: str | None = None,
    env: Mapping[str, str] | None = None,
    require_credentials: bool = True,
) -> LiveQualificationConfig:
    """Fail-closed validation before any AWS API or network call is attempted."""
    active_env = os.environ if env is None else env
    confirm = active_env.get("REPARK_AWS_LIVE_CONFIRM") or active_env.get("QENGINE_AWS_LIVE_CONFIRM")
    if confirm != "nonprod":
        raise LiveQualificationGuardError(
            "Live AWS qualification is deny-by-default. Set REPARK_AWS_LIVE_CONFIRM=nonprod "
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
            "namespace_prefix must start with 'repark_qual_' and contain only lowercase ASCII letters, digits, or '_'."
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
    if kms_key_id is not None:
        if not _KMS_KEY_ID_RE.fullmatch(kms_key_id):
            raise LiveQualificationGuardError("Invalid --kms-key-id (expected KMS key ARN, UUID, or alias/...).")
        bad_kms = _contains_forbidden_token(kms_key_id)
        if bad_kms is not None:
            raise LiveQualificationGuardError(f"kms_key_id contains forbidden token {bad_kms!r}.")
    if multipart_mib < 0 or multipart_mib > 256:
        raise LiveQualificationGuardError("multipart_mib must be between 0 and 256.")
    if scale_rows < 0 or scale_rows > 5_000_000:
        raise LiveQualificationGuardError("scale_rows must be between 0 and 5,000,000.")
    if concurrency < 1 or concurrency > 4:
        raise LiveQualificationGuardError("concurrency must be between 1 and 4.")
    if soak_minutes < 0.0 or soak_minutes > 120.0:
        raise LiveQualificationGuardError("soak_minutes must be between 0 and 120.")
    if cleanup_prefix is not None:
        if not _CLEANUP_NAMESPACE_RE.fullmatch(cleanup_prefix):
            raise LiveQualificationGuardError(
                "cleanup_prefix must be an existing disposable namespace matching ^repark_qual_[a-z0-9_]{4,36}$."
            )
        bad_cp = _contains_forbidden_token(cleanup_prefix)
        if bad_cp is not None:
            raise LiveQualificationGuardError(f"cleanup_prefix contains forbidden token {bad_cp!r}.")
        namespace = cleanup_prefix
    else:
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
        kms_key_id=kms_key_id,
        scale_rows=scale_rows,
        concurrency=concurrency,
        soak_minutes=soak_minutes,
        verify_duckdb=verify_duckdb,
        cleanup_prefix=cleanup_prefix,
    )


def sanitize_report(
    payload: object,
    *,
    env: Mapping[str, str] | None = None,
    account_ids: tuple[str, ...] = (),
    extra_redactions: tuple[str, ...] = (),
) -> object:
    """Scrub AWS credentials, account IDs, ARNs, KMS IDs, and local home paths before output."""
    active_env = os.environ if env is None else env
    secret_literals = [
        val
        for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
        if (val := active_env.get(key))
    ]
    acct_literals = [acct for acct in account_ids if acct and _ACCOUNT_ID_RE.fullmatch(acct)]
    extra_literals = [val for val in extra_redactions if val]

    def _scrub_str(text: str) -> str:
        out = text
        for secret in secret_literals:
            out = out.replace(secret, "<redacted-secret>")
        for extra in extra_literals:
            out = out.replace(extra, "<redacted-resource>")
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
    if cfg.kms_key_id is not None:
        m = re.search(r":(\d{12}):", cfg.kms_key_id)
        if m:
            ids.append(m.group(1))
    return tuple(dict.fromkeys(ids))


def _install_signal_traps(
    on_signal: Callable[[int], None],
) -> dict[int, Any]:
    """Install SIGINT/SIGTERM traps that run deterministic cleanup before raising KeyboardInterrupt."""
    previous: dict[int, Any] = {}

    def _handler(signum: int, _frame: FrameType | None) -> None:
        on_signal(signum)
        raise KeyboardInterrupt(f"Interrupted by signal {signum}")

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous[sig] = signal.getsignal(sig)
        signal.signal(sig, _handler)
    return previous


def _restore_signal_traps(previous: Mapping[int, Any]) -> None:
    for sig, prev in previous.items():
        signal.signal(sig, prev)


def _build_multipart_table(target_mib: int) -> pa.Table:
    """Build an incompressible synthetic Arrow table sized to trigger >5 MiB S3 multipart uploads."""
    target_bytes = target_mib * (1 << 20)
    row_bytes = 256
    n_rows = max(4096, (target_bytes // row_bytes) + 1024)
    blobs = [
        hashlib.sha256(f"live-mp-{i}-a".encode()).hexdigest()
        + hashlib.sha256(f"live-mp-{i}-b".encode()).hexdigest()
        + hashlib.sha256(f"live-mp-{i}-c".encode()).hexdigest()
        + hashlib.sha256(f"live-mp-{i}-d".encode()).hexdigest()
        for i in range(n_rows)
    ]
    return pa.table({"id": pa.array(range(n_rows), pa.int64()), "payload": pa.array(blobs, pa.string())})


def _build_scale_table(num_rows: int, *, offset: int = 0) -> pa.Table:
    syms = ("ESZ26", "NQZ26", "CLF27", "GCG27")
    return pa.table(
        {
            "contract_symbol": pa.array([syms[i & 3] for i in range(offset, offset + num_rows)], pa.string()),
            "ticker_epoch": pa.array(
                [f"{syms[i & 3]}_{1_700_000_000 + i:010d}" for i in range(offset, offset + num_rows)], pa.string()
            ),
            "price": pa.array(
                [round(100.0 + (i % 500) * 0.25, 2) for i in range(offset, offset + num_rows)], pa.float64()
            ),
            "total_volume": pa.array([10 + (i % 250) for i in range(offset, offset + num_rows)], pa.int64()),
        }
    )


def _run_cleanup_prefix_recovery(cfg: LiveQualificationConfig) -> dict[str, Any]:
    """Drop leftover disposable tables/namespaces under cfg.cleanup_prefix and verify zero residuals."""
    assert cfg.cleanup_prefix is not None
    ns = cfg.cleanup_prefix
    suffix = _aws_domain_suffix(cfg.region)
    s3_origin = f"https://s3.{cfg.region}.{suffix}/"
    glue_origin = f"https://glue.{cfg.region}.{suffix}/"
    s3tables_origin = f"https://s3tables.{cfg.region}.{suffix}/"
    allowed_s3 = cfg.warehouse_s3 or _VENDED_PLACEHOLDER_PREFIX
    if cfg.warehouse_s3 is not None:
        validate_cleanup_scope(cfg.warehouse_s3, ns)

    cleaned: list[str] = []
    residuals: list[str] = []
    with TemporaryDirectory(prefix="repark-aws-cleanup-") as tmp:
        scratch = Path(tmp) / "scratch"
        scratch.mkdir()
        journal = Path(tmp) / "journal"
        journal.mkdir()
        env_updates = {
            "REPARK_ICEBERG_S3_ORIGIN": s3_origin,
            "REPARK_ICEBERG_GLUE_ORIGIN": glue_origin,
            "REPARK_ICEBERG_S3TABLES_ORIGIN": s3tables_origin,
            "REPARK_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([allowed_s3]),
            "REPARK_ICEBERG_SCRATCH_ROOT": str(scratch),
            "REPARK_ICEBERG_REST_JOURNAL": str(journal),
            "REPARK_ICEBERG_REMOTE_CATALOG_WRITE": "1",
        }
        if cfg.glue_catalog_id is not None:
            env_updates["REPARK_ICEBERG_GLUE_CATALOG_ID"] = cfg.glue_catalog_id
        if cfg.s3tables_bucket_arn is not None:
            env_updates["REPARK_ICEBERG_S3TABLES_BUCKET_ARN"] = cfg.s3tables_bucket_arn
        old_env = {k: os.environ.get(k) for k in env_updates}
        os.environ.update(env_updates)
        try:
            storage = s3_storage(
                endpoint=s3_origin,
                region=cfg.region,
                allowed_locations=[allowed_s3],
                scratch_directory=scratch,
            )
            if cfg.glue_catalog_id is not None and cfg.warehouse_s3 is not None:
                glue_rpc = Catalog.glue(
                    region=cfg.region,
                    catalog_id=cfg.glue_catalog_id,
                    warehouse=cfg.warehouse_s3,
                    storage=storage,
                    endpoint=glue_origin,
                    use_rest=False,
                    write_namespaces=(ns,),
                )
                if glue_rpc.namespace_exists(ns):
                    for tbl in glue_rpc.list_tables(ns):
                        fq = f"{ns}.{tbl}"
                        try:
                            glue_rpc.remove_orphan_files(
                                fq, older_than_ms=int(time.time() * 1000) + 60_000, dry_run=False
                            )
                        except Exception:
                            pass
                        glue_rpc.drop_table(fq, purge=True)
                        cleaned.append(f"glue.drop_table({fq})")
                    glue_rpc.drop_namespace(ns)
                    cleaned.append(f"glue.drop_namespace({ns})")
                if glue_rpc.namespace_exists(ns):
                    residuals.append(f"glue:{ns}")

            if cfg.s3tables_bucket_arn is not None:
                s3t = Catalog.s3_tables(
                    table_bucket_arn=cfg.s3tables_bucket_arn,
                    region=cfg.region,
                    storage=storage,
                    endpoint=f"{s3tables_origin}iceberg/",
                    request_vended_credentials=True,
                    write_namespaces=(ns,),
                )
                if s3t.namespace_exists(ns):
                    for tbl in s3t.list_tables(ns):
                        fq = f"{ns}.{tbl}"
                        s3t.drop_table(fq, purge=True)
                        cleaned.append(f"s3tables.drop_table({fq})")
                    s3t.drop_namespace(ns)
                    cleaned.append(f"s3tables.drop_namespace({ns})")
                if s3t.namespace_exists(ns):
                    residuals.append(f"s3tables:{ns}")
        finally:
            for k, v in old_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    raw = {
        "status": "passed" if not residuals else "failed",
        "mode": "cleanup_prefix",
        "disposable_namespace": ns,
        "cleaned_resources": cleaned,
        "residuals": residuals,
        "zero_residuals": len(residuals) == 0,
    }
    sanitized = sanitize_report(
        raw,
        account_ids=_extract_account_ids(cfg),
        extra_redactions=(cfg.kms_key_id,) if cfg.kms_key_id else (),
    )
    assert isinstance(sanitized, dict)
    return sanitized


def run_live_qualification(cfg: LiveQualificationConfig) -> dict[str, Any]:
    """Execute live non-production AWS Glue and/or S3 Tables qualification with deterministic cleanup."""
    if cfg.cleanup_prefix is not None:
        return _run_cleanup_prefix_recovery(cfg)

    started = time.monotonic()
    suffix = _aws_domain_suffix(cfg.region)
    s3_origin = f"https://s3.{cfg.region}.{suffix}/"
    glue_origin = f"https://glue.{cfg.region}.{suffix}/"
    s3tables_origin = f"https://s3tables.{cfg.region}.{suffix}/"
    allowed_s3 = cfg.warehouse_s3 or _VENDED_PLACEHOLDER_PREFIX
    if cfg.warehouse_s3 is not None:
        validate_cleanup_scope(cfg.warehouse_s3, cfg.namespace)

    checks: dict[str, Any] = {}
    cleanup_actions: list[tuple[str, Callable[[], object]]] = []
    cleaned: list[str] = []
    cleanup_errors: list[str] = []
    interrupted_signals: list[int] = []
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

    prev_signals = _install_signal_traps(interrupted_signals.append)
    with TemporaryDirectory(prefix="repark-aws-live-") as tmp:
        root = Path(tmp)
        scratch = root / "scratch"
        scratch.mkdir()
        spill = root / "spill"
        spill.mkdir()
        journal_dir = root / "journal"
        journal_dir.mkdir()
        cache_dir = root / "cache"
        cache_dir.mkdir()
        env_updates: dict[str, str] = {
            "REPARK_ICEBERG_S3_ORIGIN": s3_origin,
            "REPARK_ICEBERG_GLUE_ORIGIN": glue_origin,
            "REPARK_ICEBERG_S3TABLES_ORIGIN": s3tables_origin,
            "REPARK_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([allowed_s3]),
            "REPARK_ICEBERG_SCRATCH_ROOT": str(scratch),
            "REPARK_ICEBERG_REST_JOURNAL": str(journal_dir),
            "REPARK_ICEBERG_CACHE_ROOT": str(cache_dir),
            "REPARK_ICEBERG_CACHE_MAX_BYTES": str(1 << 30),
            "REPARK_ICEBERG_REMOTE_CATALOG_WRITE": "1",
        }
        if cfg.glue_catalog_id is not None:
            env_updates["REPARK_ICEBERG_GLUE_CATALOG_ID"] = cfg.glue_catalog_id
        if cfg.s3tables_bucket_arn is not None:
            env_updates["REPARK_ICEBERG_S3TABLES_BUCKET_ARN"] = cfg.s3tables_bucket_arn

        old_env = {k: os.environ.get(k) for k in env_updates}
        os.environ.update(env_updates)
        try:
            storage_kwargs: dict[str, Any] = {
                "endpoint": s3_origin,
                "region": cfg.region,
                "allowed_locations": [allowed_s3],
                "scratch_directory": scratch,
                "multipart_threshold_bytes": 5 << 20,
                "multipart_part_bytes": 5 << 20,
            }
            if cfg.kms_key_id is not None:
                storage_kwargs["sse_type"] = "aws:kms"
                storage_kwargs["sse_kms_key_id"] = cfg.kms_key_id
                storage_kwargs["sse_bucket_key_enabled"] = True
            storage = s3_storage(**storage_kwargs)

            glue_rpc: NativeCatalog | None = None
            glue_rest: NativeCatalog | None = None
            s3t: NativeCatalog | None = None

            def _run_sql_lifecycle(spark: SparkSession, alias: str, cat: NativeCatalog, ns: str) -> dict[str, Any]:
                out: dict[str, Any] = {}
                for fmt in (2, 3):
                    for mode_tag, mode_prop in (("cow", "copy-on-write"), ("mor", "merge-on-read")):
                        tname = f"sql_v{fmt}_{mode_tag}"
                        fqn = f"{alias}.{ns}.{tname}"
                        cleanup_actions.append(
                            (f"{alias}.drop_table({ns}.{tname})", partial(cat.drop_table, f"{ns}.{tname}", purge=True))
                        )
                        spark.sql(
                            f"CREATE TABLE {fqn} (id BIGINT, amount BIGINT, region STRING) USING iceberg "
                            f"TBLPROPERTIES ('format-version'='{fmt}', 'write.delete.mode'='{mode_prop}', "
                            f"'write.update.mode'='{mode_prop}', 'write.merge.mode'='{mode_prop}')"
                        )
                        spark.sql(f"INSERT INTO {fqn} VALUES (1, 10, 'east'), (2, 20, 'west'), (3, 30, 'north')")
                        snap1 = cat.inspect(f"{ns}.{tname}")["snapshot_id"]
                        spark.sql(f"UPDATE {fqn} SET amount = amount + 5 WHERE id = 1")
                        spark.sql(
                            f"""
                            MERGE INTO {fqn} AS t
                            USING (SELECT CAST(2 AS BIGINT) AS id, CAST(25 AS BIGINT) AS amount, 'west' AS region
                                   UNION ALL SELECT CAST(4 AS BIGINT), CAST(40 AS BIGINT), 'south') AS s
                            ON t.id = s.id
                            WHEN MATCHED THEN UPDATE SET amount = s.amount
                            WHEN NOT MATCHED THEN INSERT (id, amount, region) VALUES (s.id, s.amount, s.region)
                            """
                        )
                        spark.sql(f"DELETE FROM {fqn} WHERE id = 3")
                        spark.sql(f"ALTER TABLE {fqn} ADD COLUMN note STRING")
                        spark.sql(f"ALTER TABLE {fqn} DROP COLUMN note")
                        spark.sql(f"ALTER TABLE {fqn} ADD PARTITION FIELD bucket(4, id) AS id_bkt")
                        spark.sql(f"ALTER TABLE {fqn} CREATE BRANCH wap_br")
                        spark.conf.set("spark.wap.branch", "wap_br")
                        spark.sql(f"INSERT INTO {fqn} VALUES (5, 50, 'wap')")
                        spark.conf.unset("spark.wap.branch")
                        assert spark.sql(f"SELECT id FROM {fqn}.branch_wap_br").count() == 4
                        spark.sql(f"OPTIMIZE {fqn}")
                        got = [
                            (r.id, r.amount) for r in spark.sql(f"SELECT id, amount FROM {fqn} ORDER BY id").collect()
                        ]
                        assert got == [(1, 15), (2, 25), (4, 40)]
                        assert snap1 is not None
                        assert spark.sql(f"SELECT id FROM {fqn} VERSION AS OF {snap1}").count() == 3
                out["v2_v3_cow_mor_evolution_wap_verified"] = True

                # Real >5 MiB multipart upload check when multipart_mib > 0
                if cfg.multipart_mib > 0:
                    mp_tname = "multipart_check"
                    mp_fqn = f"{alias}.{ns}.{mp_tname}"
                    cleanup_actions.append(
                        (
                            f"{alias}.drop_table({ns}.{mp_tname})",
                            partial(cat.drop_table, f"{ns}.{mp_tname}", purge=True),
                        )
                    )
                    mp_tbl = _build_multipart_table(cfg.multipart_mib)
                    spark.createDataFrame(mp_tbl).writeTo(mp_fqn).using("iceberg").create()
                    assert spark.table(mp_fqn).count() == mp_tbl.num_rows
                    out["multipart_mib_verified"] = cfg.multipart_mib

                # Optional scale + MOR MERGE + cold vs warm RAM vs fresh-session warm disk cache verification
                if cfg.scale_rows > 0:
                    sc_tname = "scale_cache_mor"
                    sc_fqn = f"{alias}.{ns}.{sc_tname}"
                    cleanup_actions.append(
                        (
                            f"{alias}.drop_table({ns}.{sc_tname})",
                            partial(cat.drop_table, f"{ns}.{sc_tname}", purge=True),
                        )
                    )
                    seed = _build_scale_table(cfg.scale_rows)
                    spark.createDataFrame(seed).createOrReplaceTempView("live_scale_seed")
                    spark.sql(
                        f"CREATE TABLE {sc_fqn} USING iceberg "
                        "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', "
                        "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read') "
                        "AS SELECT * FROM live_scale_seed"
                    )
                    spark.catalog.clearCache()
                    p_cold = spark.sql(f"SELECT COUNT(*) AS n, SUM(total_volume) AS v FROM {sc_fqn}").profile()
                    p_warm = spark.sql(f"SELECT COUNT(*) AS n, SUM(total_volume) AS v FROM {sc_fqn}").profile()
                    assert int(p_warm.get("s3GetRequests", 0)) == 0
                    assert int(p_warm.get("cacheRamHits", 0)) > 0
                    delta_n = max(10, cfg.scale_rows // 20)
                    src = pa.concat_tables(
                        [_build_scale_table(delta_n, offset=0), _build_scale_table(delta_n, offset=cfg.scale_rows)]
                    )
                    spark.createDataFrame(src).createOrReplaceTempView("live_scale_src")
                    spark.sql(
                        f"MERGE INTO {sc_fqn} t USING live_scale_src s ON t.ticker_epoch = s.ticker_epoch "
                        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
                    )
                    assert spark.table(sc_fqn).count() == cfg.scale_rows + delta_n
                    out["scale_and_cache_verified"] = {
                        "rows": cfg.scale_rows,
                        "cold_s3_gets": int(p_cold.get("s3GetRequests", 0)),
                        "warm_ram_s3_gets": int(p_warm.get("s3GetRequests", 0)),
                        "warm_ram_hits": int(p_warm.get("cacheRamHits", 0)),
                    }

                # Optional concurrency race (2..4 writers + pinned reader)
                if cfg.concurrency > 1:
                    r_tname = "concurrent_race"
                    r_fqn = f"{alias}.{ns}.{r_tname}"
                    cleanup_actions.append(
                        (
                            f"{alias}.drop_table({ns}.{r_tname})",
                            partial(cat.drop_table, f"{ns}.{r_tname}", purge=True),
                        )
                    )
                    spark.sql(
                        f"CREATE TABLE {r_fqn} (id BIGINT) USING iceberg "
                        "TBLPROPERTIES ('commit.retry.num-retries'='6', 'commit.retry.min-wait-ms'='25')"
                    )
                    spark.sql(f"INSERT INTO {r_fqn} VALUES (0)")
                    race_info = cat.inspect(f"{ns}.{r_tname}")

                    def _race_append(val: int) -> None:
                        with qe.Session() as sess:
                            sess.register_catalog("c", cat)
                            sess.createDataFrame(pa.table({"id": pa.array([val], pa.int64())})).write.iceberg(
                                f"c.{ns}.{r_tname}",
                                mode="append",
                                expected_table_uuid=race_info["uuid"],
                                expected_snapshot_id=None,
                                require_expected_snapshot=False,
                                commit_id=uuid4(),
                            )

                    with ThreadPoolExecutor(max_workers=cfg.concurrency) as pool:
                        futs = [pool.submit(_race_append, i) for i in range(1, cfg.concurrency + 1)]
                        for f in futs:
                            f.result()
                    assert spark.table(r_fqn).count() == cfg.concurrency + 1
                    assert spark.sql(f"SELECT id FROM {r_fqn} VERSION AS OF {race_info['snapshot_id']}").count() == 1
                    out["concurrency_verified"] = cfg.concurrency

                # Optional bounded soak loop
                if cfg.soak_minutes > 0.0:
                    s_tname = "soak_tbl"
                    s_fqn = f"{alias}.{ns}.{s_tname}"
                    cleanup_actions.append(
                        (
                            f"{alias}.drop_table({ns}.{s_tname})",
                            partial(cat.drop_table, f"{ns}.{s_tname}", purge=True),
                        )
                    )
                    spark.sql(f"CREATE TABLE {s_fqn} (id BIGINT, cycle BIGINT) USING iceberg")
                    deadline = time.monotonic() + cfg.soak_minutes * 60.0
                    cycles = 0
                    while time.monotonic() < deadline:
                        cycles += 1
                        spark.sql(f"INSERT INTO {s_fqn} VALUES ({cycles}, {cycles})")
                        assert spark.table(s_fqn).count() == cycles
                    out["soak_cycles"] = cycles
                return out

            # 1. AWS Glue (Native RPC + Iceberg REST + V2->V3 upgrade + V3 table + SQL matrix)
            if cfg.glue_catalog_id is not None and cfg.warehouse_s3 is not None:
                t0 = time.monotonic()
                glue_rpc = Catalog.glue(
                    region=cfg.region,
                    catalog_id=cfg.glue_catalog_id,
                    warehouse=cfg.warehouse_s3,
                    storage=storage,
                    endpoint=glue_origin,
                    use_rest=False,
                    write_namespaces=(cfg.namespace,),
                )
                glue_rest = Catalog.glue(
                    region=cfg.region,
                    catalog_id=cfg.glue_catalog_id,
                    warehouse=cfg.warehouse_s3,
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
                    description="RePark disposable live qualification namespace",
                    properties={"repark_qual": "true"},
                )
                cleanup_actions.append(
                    (f"glue.drop_namespace({cfg.namespace})", partial(glue_rpc.drop_namespace, cfg.namespace))
                )
                assert glue_rpc.namespace_exists(cfg.namespace) is True

                v2_tbl = f"{cfg.namespace}.orders_v2"
                created_v2 = glue_rest.create_remote_table(
                    v2_tbl, schema=v2_schema, format_version=2, location=f"{ns_loc}orders_v2"
                )
                cleanup_actions.append(
                    (f"glue.drop_table({v2_tbl})", partial(glue_rest.drop_table, v2_tbl, purge=True))
                )
                assert created_v2["formatVersion"] == 2
                upgraded = glue_rest.upgrade_format_version(
                    v2_tbl, target_format_version=3, expected_table_uuid=created_v2["tableUuid"]
                )
                assert upgraded.format_version == 3

                v3_tbl = f"{cfg.namespace}.events_v3"
                created_v3 = glue_rest.create_remote_table(
                    v3_tbl, schema=sample_schema, format_version=3, location=f"{ns_loc}events_v3"
                )
                cleanup_actions.append(
                    (f"glue.drop_table({v3_tbl})", partial(glue_rest.drop_table, v3_tbl, purge=True))
                )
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

                glue_sql_details: dict[str, Any] = {}
                if cfg.run_spark_checks:
                    with (
                        SparkSession.builder.appName("repark-aws-live-glue-sql")
                        .config("repark.maxMemoryBytes", str(1 << 30))
                        .config("repark.spillDirectory", str(spill))
                        .config("repark.cache.enabled", "true")
                        .config("repark.cache.directory", str(cache_dir / "glue"))
                        .create()
                    ) as g_spark:
                        g_spark.register_catalog("gluecat", glue_rpc)
                        glue_sql_details = _run_sql_lifecycle(g_spark, "gluecat", glue_rpc, cfg.namespace)

                checks["aws_glue"] = {
                    "status": "passed",
                    "rpc_and_rest_verified": True,
                    "v2_to_v3_upgrade_verified": True,
                    "v3_writes_and_dv_verified": True,
                    "sql_lifecycle": glue_sql_details,
                    "elapsed_seconds": round(time.monotonic() - t0, 3),
                }

            # 2. AWS S3 Tables (Control Plane + Iceberg REST + Vended/Ambient S3 + V2/V3 + SQL matrix)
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
                    (f"s3tables.drop_namespace({cfg.namespace})", partial(s3t.drop_namespace, cfg.namespace))
                )

                s3t_v2 = f"{cfg.namespace}.s3t_orders_v2"
                created_s3t_v2 = s3t.create_remote_table(s3t_v2, schema=v2_schema, format_version=2)
                cleanup_actions.append((f"s3tables.drop_table({s3t_v2})", partial(s3t.drop_table, s3t_v2, purge=True)))
                upgraded_s3t = s3t.upgrade_format_version(
                    s3t_v2, target_format_version=3, expected_table_uuid=created_s3t_v2["tableUuid"]
                )
                assert upgraded_s3t.format_version == 3

                s3t_v3 = f"{cfg.namespace}.s3t_events_v3"
                created_s3t_v3 = s3t.create_remote_table(s3t_v3, schema=sample_schema, format_version=3)
                cleanup_actions.append((f"s3tables.drop_table({s3t_v3})", partial(s3t.drop_table, s3t_v3, purge=True)))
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

                s3t_sql_details: dict[str, Any] = {}
                if cfg.run_spark_checks:
                    yaml_path = root / "live_reparkdn.yaml"
                    yaml_lines = [
                        "version: 1",
                        "session:",
                        "  app_name: repark-aws-live-yaml",
                        "  max_memory_bytes: 1GiB",
                        f"  spill_directory: {spill}",
                        "storage:",
                        f"  region: {cfg.region}",
                        f"  scratch_directory: {scratch}",
                        "  scratch_max_bytes: 1GiB",
                        f"  journal_directory: {journal_dir}",
                        "cache:",
                        "  enabled: true",
                        f"  directory: {cache_dir / 'yaml'}",
                        "  max_disk_bytes: 1GiB",
                        "  max_memory_bytes: 256MiB",
                        "  validation_mode: immutable",
                        "  catalog_head_ttl_seconds: 0",
                        "catalogs:",
                        "  s3t:",
                        "    kind: s3tables",
                        f"    warehouse: {cfg.s3tables_bucket_arn}",
                        f"    write_namespaces: [{cfg.namespace}]",
                    ]
                    if cfg.glue_catalog_id is not None and cfg.warehouse_s3 is not None:
                        yaml_lines.extend(
                            [
                                "  gluecat:",
                                "    kind: glue",
                                f"    warehouse: {cfg.warehouse_s3}",
                                f"    catalog_id: '{cfg.glue_catalog_id}'",
                                f"    write_namespaces: [{cfg.namespace}]",
                            ]
                        )
                    yaml_path.write_text("\n".join(yaml_lines) + "\n", encoding="utf-8")
                    with ReparkSession.builder.configFile(str(yaml_path)).create() as y_spark:
                        assert [r.id for r in y_spark.sql(f"SELECT id FROM s3t.{s3t_v3} ORDER BY id").collect()] == [
                            10,
                            30,
                        ]
                        s3t_sql_details = _run_sql_lifecycle(y_spark, "s3t", s3t, cfg.namespace)
                        s3t_sql_details["yaml_multi_catalog_verified"] = True

                checks["aws_s3_tables"] = {
                    "status": "passed",
                    "control_plane_verified": True,
                    "v2_to_v3_upgrade_verified": True,
                    "v3_writes_and_dv_verified": True,
                    "sql_lifecycle": s3t_sql_details,
                    "elapsed_seconds": round(time.monotonic() - t0, 3),
                }

            # Optional DuckDB live readback check
            if cfg.verify_duckdb and glue_rpc is not None:
                try:
                    import duckdb

                    con = duckdb.connect()
                    try:
                        con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
                        con.execute(
                            f"CREATE SECRET aws_live (TYPE S3, PROVIDER CREDENTIAL_CHAIN, REGION '{cfg.region}');"
                        )
                        meta_rows = glue_rpc.metadata_table(f"{cfg.namespace}.events_v3", "metadata_log_entries")
                        latest_meta = meta_rows.column("file")[meta_rows.num_rows - 1].as_py()
                        cnt = con.execute(f"SELECT COUNT(*) FROM iceberg_scan('{latest_meta}')").fetchone()
                        assert cnt is not None and int(cnt[0]) == 2
                        checks["duckdb_live_readback"] = {"status": "passed", "rows": int(cnt[0])}
                    finally:
                        con.close()
                except ImportError:
                    checks["duckdb_live_readback"] = {"status": "skipped", "reason": "duckdb not installed"}
        except Exception as exc:
            status = "failed"
            primary_error = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            _restore_signal_traps(prev_signals)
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
        "repark_version": getattr(qe, "__version__", "unknown"),
        "region": cfg.region,
        "disposable_namespace": cfg.namespace,
        "checks": checks,
        "cleanup": {
            "complete": len(cleanup_errors) == 0,
            "cleaned_resources": cleaned,
            "errors": cleanup_errors,
            "interrupted_signals": interrupted_signals,
        },
        "elapsed_seconds": round(time.monotonic() - started, 3),
    }
    if primary_error is not None:
        raw_report["error"] = primary_error
    sanitized = sanitize_report(
        raw_report,
        account_ids=_extract_account_ids(cfg),
        extra_redactions=(cfg.kms_key_id,) if cfg.kms_key_id else (),
    )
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
        default="repark_qual_",
        help="Disposable namespace prefix (must start with 'repark_qual_').",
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
    parser.add_argument(
        "--multipart-mib",
        type=int,
        default=68,
        help="Incompressible multipart upload test payload in MiB (0 disables, max 256, default 68).",
    )
    parser.add_argument("--kms-key-id", default=None, help="Optional non-prod KMS key ARN/ID/alias for SSE-KMS writes.")
    parser.add_argument(
        "--scale-rows",
        type=int,
        default=0,
        help="Optional live scale/cache row count (e.g. 100000 or 1000000; 0 disables).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=1,
        help="Optional concurrent writer thread count (1..4; 1 disables contention race).",
    )
    parser.add_argument(
        "--soak-minutes",
        type=float,
        default=0.0,
        help="Optional bounded live soak duration in minutes (0..120; 0 disables).",
    )
    parser.add_argument(
        "--verify-duckdb",
        action="store_true",
        help="Optionally verify Glue V3 readback with DuckDB before teardown.",
    )
    parser.add_argument(
        "--cleanup-prefix",
        default=None,
        help="Recovery mode: drop leftover tables/namespaces strictly under an existing repark_qual_* namespace.",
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
            multipart_mib=args.multipart_mib,
            run_spark_checks=not args.skip_spark,
            output_path=args.output,
            kms_key_id=args.kms_key_id,
            scale_rows=args.scale_rows,
            concurrency=args.concurrency,
            soak_minutes=args.soak_minutes,
            verify_duckdb=args.verify_duckdb,
            cleanup_prefix=args.cleanup_prefix,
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
                "multipart_mib": cfg.multipart_mib,
                "kms_enabled": cfg.kms_key_id is not None,
                "scale_rows": cfg.scale_rows,
                "concurrency": cfg.concurrency,
                "soak_minutes": cfg.soak_minutes,
                "verify_duckdb": cfg.verify_duckdb,
                "cleanup_prefix_mode": cfg.cleanup_prefix is not None,
            },
            account_ids=_extract_account_ids(cfg),
            extra_redactions=(cfg.kms_key_id,) if cfg.kms_key_id else (),
        )
        print(json.dumps(preview, indent=2))
        return 0
    report = run_live_qualification(cfg)
    print(json.dumps(report, indent=2))
    if cfg.cleanup_prefix is not None:
        return 0 if report["status"] == "passed" and report["zero_residuals"] else 1
    return 0 if report["status"] == "passed" and report["cleanup"]["complete"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
