"""Offline unit tests for live non-prod AWS qualification safety guards and report sanitization."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest


def _load_live_qual_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_aws_live.py"
    spec = importlib.util.spec_from_file_location("qualify_aws_live_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_live_qualification_guards_fail_closed() -> None:
    mod = _load_live_qual_module()
    base_env = {
        "QENGINE_AWS_LIVE_CONFIRM": "nonprod",
        "AWS_ACCESS_KEY_ID": "AKIAIOSFODNN7EXAMPLE",
        "AWS_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    }

    # Missing or wrong confirmation guard fails closed.
    with pytest.raises(mod.LiveQualificationGuardError, match="QENGINE_AWS_LIVE_CONFIRM=nonprod"):
        mod.validate_live_config(
            region="us-east-1",
            glue_catalog_id="111122223333",
            warehouse_s3="s3://my-dev-lake/qengine-qual/",
            env={"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "y"},
        )

    # Missing credentials fail closed when require_credentials=True.
    with pytest.raises(mod.LiveQualificationGuardError, match="AWS_ACCESS_KEY_ID"):
        mod.validate_live_config(
            region="us-east-1",
            glue_catalog_id="111122223333",
            warehouse_s3="s3://my-dev-lake/qengine-qual/",
            env={"QENGINE_AWS_LIVE_CONFIRM": "nonprod"},
        )

    # Production-like bucket, prefix, ARN, or namespace names are rejected.
    with pytest.raises(mod.LiveQualificationGuardError, match="production-like token"):
        mod.validate_live_config(
            region="us-east-1",
            glue_catalog_id="111122223333",
            warehouse_s3="s3://acme-prod-warehouse/qengine-qual/",
            env=base_env,
        )
    with pytest.raises(mod.LiveQualificationGuardError, match="production-like token"):
        mod.validate_live_config(
            region="us-east-1",
            s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/billing-tables",
            env=base_env,
        )
    with pytest.raises(mod.LiveQualificationGuardError, match="namespace_prefix"):
        mod.validate_live_config(
            region="us-east-1",
            namespace_prefix="custom_ns_",
            s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
            env=base_env,
        )

    # ARN region mismatch is rejected.
    with pytest.raises(mod.LiveQualificationGuardError, match="does not match --region"):
        mod.validate_live_config(
            region="us-east-1",
            s3tables_bucket_arn="arn:aws:s3tables:us-west-2:111122223333:bucket/dev-tables",
            env=base_env,
        )

    # Valid non-prod config succeeds and generates a unique disposable qengine_qual_* namespace.
    cfg = mod.validate_live_config(
        region="us-east-1",
        glue_catalog_id="111122223333",
        warehouse_s3="s3://acme-dev-lake/qengine-qual/",
        s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
        env=base_env,
    )
    assert cfg.namespace.startswith("qengine_qual_")
    assert len(cfg.namespace) == len("qengine_qual_") + 12


def test_live_qualification_report_sanitization_and_dry_run_cli(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_live_qual_module()
    fake_env = {
        "AWS_ACCESS_KEY_ID": "ASIA1234567890ABCDEF",
        "AWS_SECRET_ACCESS_KEY": "super-secret-value-xyz",
        "AWS_SESSION_TOKEN": "tok-very-sensitive-999",
    }
    raw = {
        "status": "passed",
        "arn": "arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
        "error": "Failed with ASIA1234567890ABCDEF / super-secret-value-xyz / tok-very-sensitive-999 in /home/alice/work",
        "account": "111122223333",
    }
    clean = mod.sanitize_report(raw, env=fake_env, account_ids=("111122223333",))
    serialized = json.dumps(clean)
    assert "ASIA1234567890ABCDEF" not in serialized
    assert "super-secret-value-xyz" not in serialized
    assert "tok-very-sensitive-999" not in serialized
    assert "111122223333" not in serialized
    assert "/home/alice" not in serialized
    assert "<redacted-account>" in clean["arn"]
    assert "<redacted-home>" in clean["error"]

    # CLI dry-run fails closed without confirmation env var and passes with it (making zero AWS calls).
    monkeypatch.delenv("QENGINE_AWS_LIVE_CONFIRM", raising=False)
    rc_blocked = mod.main(
        [
            "--dry-run-config",
            "--region",
            "us-east-1",
            "--s3tables-bucket-arn",
            "arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
        ]
    )
    assert rc_blocked == 2

    monkeypatch.setenv("QENGINE_AWS_LIVE_CONFIRM", "nonprod")
    capsys.readouterr()
    rc_ok = mod.main(
        [
            "--dry-run-config",
            "--region",
            "us-east-1",
            "--s3tables-bucket-arn",
            "arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
        ]
    )
    assert rc_ok == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "config_valid"
    assert out["disposable_namespace"].startswith("qengine_qual_")
    assert "111122223333" not in json.dumps(out)


def test_live_qualification_flags_bounds_cleanup_scope_and_signal_traps(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import signal

    mod = _load_live_qual_module()
    base_env = {
        "QENGINE_AWS_LIVE_CONFIRM": "nonprod",
        "AWS_ACCESS_KEY_ID": "AKIAIOSFODNN7EXAMPLE",
        "AWS_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    }

    # Invalid bounds / forbidden KMS / invalid cleanup_prefix all fail closed.
    with pytest.raises(mod.LiveQualificationGuardError, match="scale_rows"):
        mod.validate_live_config(
            region="us-east-1",
            s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
            scale_rows=9_999_999,
            env=base_env,
        )
    with pytest.raises(mod.LiveQualificationGuardError, match="concurrency"):
        mod.validate_live_config(
            region="us-east-1",
            s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
            concurrency=8,
            env=base_env,
        )
    with pytest.raises(mod.LiveQualificationGuardError, match="soak_minutes"):
        mod.validate_live_config(
            region="us-east-1",
            s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
            soak_minutes=200.0,
            env=base_env,
        )
    with pytest.raises(mod.LiveQualificationGuardError, match="kms_key_id"):
        mod.validate_live_config(
            region="us-east-1",
            s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
            kms_key_id="alias/prod-data-key",
            env=base_env,
        )
    with pytest.raises(mod.LiveQualificationGuardError, match="cleanup_prefix"):
        mod.validate_live_config(
            region="us-east-1",
            s3tables_bucket_arn="arn:aws:s3tables:us-east-1:111122223333:bucket/dev-tables",
            cleanup_prefix="other_namespace",
            env=base_env,
        )

    # validate_cleanup_scope strictly rejects non-disposable or prod prefixes.
    with pytest.raises(mod.LiveQualificationGuardError, match="Cleanup namespace"):
        mod.validate_cleanup_scope("s3://acme-dev-lake/qengine-qual/", "sales_db")
    scoped = mod.validate_cleanup_scope("s3://acme-dev-lake/qengine-qual/", "qengine_qual_abc123")
    assert scoped == "s3://acme-dev-lake/qengine-qual/qengine_qual_abc123/"

    # Signal traps install & restore cleanly without leaking custom handlers.
    seen: list[int] = []
    orig_int = signal.getsignal(signal.SIGINT)
    prev = mod._install_signal_traps(seen.append)
    try:
        assert signal.getsignal(signal.SIGINT) is not orig_int
    finally:
        mod._restore_signal_traps(prev)
    assert signal.getsignal(signal.SIGINT) is orig_int

    # Dry-run CLI accepts the multipart, KMS, scale, concurrency, soak, DuckDB and cleanup flags, scrubs KMS key ARN + account ID, and makes zero AWS calls.
    monkeypatch.setenv("QENGINE_AWS_LIVE_CONFIRM", "nonprod")
    capsys.readouterr()
    rc = mod.main(
        [
            "--dry-run-config",
            "--region",
            "us-east-2",
            "--glue-catalog-id",
            "111122223333",
            "--warehouse-s3",
            "s3://acme-dev-lake/qengine-qual/",
            "--s3tables-bucket-arn",
            "arn:aws:s3tables:us-east-2:111122223333:bucket/dev-tables",
            "--multipart-mib",
            "16",
            "--kms-key-id",
            "arn:aws:kms:us-east-2:111122223333:key/12345678-1234-1234-1234-1234567890ab",
            "--scale-rows",
            "100000",
            "--concurrency",
            "3",
            "--soak-minutes",
            "5",
            "--verify-duckdb",
            "--cleanup-prefix",
            "qengine_qual_deadbeef01",
        ]
    )
    assert rc == 0
    raw_out = capsys.readouterr().out
    assert "111122223333" not in raw_out
    assert "12345678-1234-1234-1234-1234567890ab" not in raw_out
    parsed = json.loads(raw_out)
    assert parsed["multipart_mib"] == 16
    assert parsed["kms_enabled"] is True
    assert parsed["scale_rows"] == 100000
    assert parsed["concurrency"] == 3
    assert parsed["soak_minutes"] == 5.0
    assert parsed["verify_duckdb"] is True
    assert parsed["cleanup_prefix_mode"] is True
    assert parsed["disposable_namespace"] == "qengine_qual_deadbeef01"
