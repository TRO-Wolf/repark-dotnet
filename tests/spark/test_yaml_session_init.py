"""Tests for strict YAML 1.2 session config, multi-catalog init, and private session host policy."""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest
from repark_dotnet import ReparkSession
from repark_dotnet.spark.sql._yaml import parse_byte_size, parse_yaml


def _load_aws_qual_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_aws_glue_s3tables.py"
    spec = importlib.util.spec_from_file_location("qualify_aws_glue_s3tables_yaml_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_strict_yaml_parser_handles_nested_configs_lists_and_rejects_unsafe_features() -> None:
    doc = parse_yaml(
        """
version: 1
# Top-level comment
session:
  app_name: "retest"
  batch_size: 65536
catalogs:
  s3tables:
    kind: s3tables
    warehouse: arn:aws:s3tables:us-east-2:600211469453:bucket/dev-bucket
    write-namespaces:
      - testing_ns
      - analytics
    allowed-locations: [s3://bucket-a/, "s3://bucket-b/"]
    read-only: false
"""
    )
    assert isinstance(doc, dict)
    assert doc["version"] == 1
    session = doc["session"]
    assert isinstance(session, dict)
    assert session["app_name"] == "retest"
    assert session["batch_size"] == 65536
    catalogs = doc["catalogs"]
    assert isinstance(catalogs, dict)
    s3tables = catalogs["s3tables"]
    assert isinstance(s3tables, dict)
    assert s3tables["write-namespaces"] == ["testing_ns", "analytics"]
    assert s3tables["allowed-locations"] == ["s3://bucket-a/", "s3://bucket-b/"]
    assert s3tables["read-only"] is False
    assert parse_byte_size("256MiB", name="cap") == 256 << 20
    assert parse_byte_size("1GiB", name="cap") == 1 << 30

    # Reject tabs, duplicate keys, anchors/aliases, and YAML tags.
    with pytest.raises(ValueError, match="Tabs"):
        parse_yaml("a:\n\tb: 1\n")
    with pytest.raises(ValueError, match="Duplicate"):
        parse_yaml("a: 1\na: 2\n")
    with pytest.raises(ValueError, match="anchors"):
        parse_yaml("a: &base\n  x: 1\nb: *base\n")
    with pytest.raises(ValueError, match="tags"):
        parse_yaml("a: !!python/object/apply:os.system ['echo hi']\n")


def test_yaml_profiles_determinism_env_interpolation_and_atomic_catalog_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arn_a = "arn:aws:s3tables:us-east-2:600211469453:bucket/dev-tables-a"
    arn_b = "arn:aws:s3tables:us-east-2:600211469453:bucket/dev-tables-b"
    monkeypatch.setenv("TABLE_BUCKET_ARN", arn_a)
    monkeypatch.setenv("TEST_BUCKET_ARN", arn_b)
    monkeypatch.setenv("REPARK_ENV", "prod")
    for k in list(os.environ):
        if k.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")):
            monkeypatch.delenv(k, raising=False)

    cfg = tmp_path / "reparkdn.yaml"
    cfg.write_text(
        """
version: 1
session:
  app_name: base-app
  target_partitions: 4
  batch_size: 4096
  default_catalog: s3tables
display:
  eager_eval: true
  max_rows: 15
storage:
  region: us-east-2
  scratch_directory: ./work/scratch
  scratch_max_bytes: 256MiB
  journal_directory: ./work/journal
catalogs:
  local:
    kind: sqlite
    warehouse: ./local_lake
  mem:
    kind: memory
  glue_catalog:
    impl: org.apache.iceberg.spark.SparkCatalog
    catalog-impl: org.apache.iceberg.aws.glue.GlueCatalog
    warehouse: s3://vital-fold-spark-iceberg-glue-v1
  s3tables:
    impl: org.apache.iceberg.spark.SparkCatalog
    catalog-impl: org.apache.iceberg.aws.s3tables.S3TablesCatalog
    warehouse: ${TABLE_BUCKET_ARN}
  iceberg_rest_dev:
    impl: software.amazon.s3tables.iceberg.S3TablesCatalog
    warehouse: ${TEST_BUCKET_ARN}
    write-namespaces:
      - testing_ns
profiles:
  prod:
    session:
      app_name: prod-app
      execution_parallelism: 8
    catalogs:
      s3tables:
        kind: s3tables
        warehouse: ${TABLE_BUCKET_ARN}
        read_only: true
""",
        encoding="utf-8",
    )

    # Default call stays deterministic on base even though REPARK_ENV=prod is set!
    with ReparkSession.builder.configFile(cfg).create() as base:
        assert base.appName == "base-app"
        assert base.catalog.listCatalogs() == ["glue_catalog", "iceberg_rest_dev", "local", "mem", "s3tables"]
        assert base.catalog.currentCatalog() == "s3tables"
        assert base._session._catalogs["s3tables"].write_namespaces == frozenset({"*"})
        assert base._session._catalogs["iceberg_rest_dev"].write_namespaces == frozenset({"testing_ns"})
        assert base._session._catalogs["glue_catalog"].write_namespaces == frozenset({"*"})
        assert base._session._catalogs["local"].write_namespaces == frozenset({"*"})
        assert base._session._catalogs["mem"].write_namespaces == frozenset({"*"})
        # Global os.environ was NEVER mutated!
        assert not any(k.startswith("REPARK_ICEBERG_") for k in os.environ)
        # Private worker env contains BOTH S3 Tables bucket ARNs + Glue 'self' + 256MiB cap!
        worker_env = base._session._worker_env
        assert worker_env is not None
        assert json.loads(worker_env["REPARK_ICEBERG_S3TABLES_BUCKET_ARNS"]) == sorted([arn_a, arn_b])
        assert json.loads(worker_env["REPARK_ICEBERG_GLUE_CATALOG_IDS"]) == ["self"]
        assert worker_env["REPARK_ICEBERG_SCRATCH_MAX_BYTES"] == str(256 << 20)
        assert worker_env["REPARK_ICEBERG_REMOTE_CATALOG_WRITE"] == "1"
        # Local + memory catalogs work immediately for SQL writes without extra setup!
        base._session._catalogs["mem"].create_namespace("demo", if_not_exists=True)
        base.createDataFrame([(1, "es")], "id BIGINT, sym STRING").createOrReplaceTempView("src")
        base.sql("CREATE TABLE mem.demo.t USING iceberg AS SELECT id, sym FROM src")
        assert [(r.id, r.sym) for r in base.sql("SELECT id, sym FROM mem.demo.t").collect()] == [(1, "es")]

    # Explicit profile="auto" picks up REPARK_ENV=prod and atomically replaces s3tables as read-only!
    with ReparkSession.builder.configFile(cfg, profile="auto").create() as prod:
        assert prod.appName == "prod-app"
        assert prod._session._catalogs["s3tables"].write_namespaces == frozenset()


def test_yaml_rejects_secret_keys_and_secret_env_placeholders(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "super-secret-do-not-echo")
    bad_key = tmp_path / "bad1.yaml"
    bad_key.write_text("catalogs:\n  s3t:\n    kind: s3tables\n    password: super-secret-do-not-echo\n")
    with pytest.raises(ValueError, match="credential") as err1:
        ReparkSession.builder.configFile(bad_key)
    assert "super-secret-do-not-echo" not in str(err1.value)

    bad_env = tmp_path / "bad2.yaml"
    bad_env.write_text("session:\n  app_name: ${AWS_SECRET_ACCESS_KEY}\n")
    with pytest.raises(ValueError, match="secret") as err2:
        ReparkSession.builder.configFile(bad_env)
    assert "super-secret-do-not-echo" not in str(err2.value)


def test_yaml_multi_catalog_loopback_s3tables_and_glue_without_host_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end loopback test: two S3 Tables buckets + Glue 'self' + local from ONE reparkdn.yaml,
    with ZERO REPARK_ICEBERG_* env vars in os.environ!
    """
    mod = _load_aws_qual_module()
    region = mod.REGION
    arn_1 = f"arn:aws:s3tables:{region}:600211469453:bucket/dev-bucket-one"
    arn_2 = f"arn:aws:s3tables:{region}:600211469453:bucket/dev-bucket-two"

    for k in list(os.environ):
        if k.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")):
            monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", mod.LOOPBACK_ACCESS_KEY)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", mod.LOOPBACK_SECRET_KEY)
    monkeypatch.setenv("AWS_SESSION_TOKEN", mod.LOOPBACK_SESSION_TOKEN)

    state = mod._AwsLoopbackState(
        omit_config_endpoints=True,
        omit_create_vended_creds=True,
        s3t_ambient_no_vending=True,
    )
    state.s3t_buckets[arn_1] = {"arn": arn_1, "name": "dev-bucket-one", "ownerAccountId": "600211469453"}
    state.s3t_buckets[arn_2] = {"arn": arn_2, "name": "dev-bucket-two", "ownerAccountId": "600211469453"}
    state.rest_namespaces[("testing_ns",)] = {"owner": "yaml-test"}
    state.glue_databases["analytics"] = {"Name": "analytics", "LocationUri": f"s3://{mod.WAREHOUSE_BUCKET}/analytics"}

    server = mod._LoopbackHttpServer(("127.0.0.1", 0), mod._make_handler(state))
    port = server.server_address[1]
    base = f"http://127.0.0.1:{port}"
    import threading

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yaml_path = tmp_path / "reparkdn.yaml"
        yaml_path.write_text(
            f"""
version: 1
session:
  app_name: multi-cat-loopback
  default_catalog: s3t_one
storage:
  region: {region}
  s3_endpoint: {base}/
  scratch_directory: ./scratch
  scratch_max_bytes: 128MiB
  journal_directory: ./journal
catalogs:
  local:
    kind: memory
  glue_cat:
    impl: org.apache.iceberg.spark.SparkCatalog
    catalog-impl: org.apache.iceberg.aws.glue.GlueCatalog
    warehouse: s3://{mod.WAREHOUSE_BUCKET}
    uri: {base}/
  s3t_one:
    impl: org.apache.iceberg.spark.SparkCatalog
    catalog-impl: org.apache.iceberg.aws.s3tables.S3TablesCatalog
    warehouse: {arn_1}
    uri: {base}/iceberg/
  s3t_two:
    impl: software.amazon.s3tables.iceberg.S3TablesCatalog
    warehouse: {arn_2}
    uri: {base}/iceberg/
""",
            encoding="utf-8",
        )

        # Start ONE session from YAML with zero manual REPARK_ICEBERG_* env vars!
        with ReparkSession.builder.configFile(yaml_path).create() as reparkdn:
            assert not any(k.startswith("REPARK_ICEBERG_") for k in os.environ)
            assert [r.namespace for r in reparkdn.sql("SHOW NAMESPACES IN s3t_one;").collect()] == ["testing_ns"]
            assert [r.namespace for r in reparkdn.sql("SHOW NAMESPACES IN s3t_two;").collect()] == ["testing_ns"]
            assert [r.namespace for r in reparkdn.sql("SHOW NAMESPACES IN glue_cat;").collect()] == ["analytics"]

            reparkdn.createDataFrame([(1, 100), (2, 200)], "id BIGINT, v BIGINT").createOrReplaceTempView("seed")
            reparkdn.sql("CREATE TABLE s3t_one.testing_ns.tbl_a USING iceberg AS SELECT id, v FROM seed")
            reparkdn.sql("CREATE TABLE s3t_two.testing_ns.tbl_b USING iceberg AS SELECT id, v * 2 AS v FROM seed")
            reparkdn.sql("CREATE TABLE glue_cat.analytics.tbl_g USING iceberg AS SELECT id, v * 3 AS v FROM seed")

            assert [
                (r.id, r.v) for r in reparkdn.sql("SELECT id, v FROM s3t_one.testing_ns.tbl_a ORDER BY id").collect()
            ] == [
                (1, 100),
                (2, 200),
            ]
            assert [
                (r.id, r.v) for r in reparkdn.sql("SELECT id, v FROM s3t_two.testing_ns.tbl_b ORDER BY id").collect()
            ] == [
                (1, 200),
                (2, 400),
            ]
            assert [
                (r.id, r.v) for r in reparkdn.sql("SELECT id, v FROM glue_cat.analytics.tbl_g ORDER BY id").collect()
            ] == [
                (1, 300),
                (2, 600),
            ]
            assert state.ambient_table_s3_puts >= 2

            # Glue RPC DROP NAMESPACE must fail closed while database is non-empty, and DROP TABLE PURGE must reject
            with pytest.raises(Exception, match="non-empty"):
                reparkdn.sql("DROP NAMESPACE glue_cat.analytics")
            with pytest.raises(Exception, match="PURGE"):
                reparkdn.sql("DROP TABLE glue_cat.analytics.tbl_g PURGE")
            reparkdn.sql("DROP TABLE glue_cat.analytics.tbl_g")
            reparkdn.sql("DROP NAMESPACE glue_cat.analytics")
            assert reparkdn.sql("SHOW NAMESPACES IN glue_cat").collect() == []

        # Hardened host lockdown: when host pre-sets REPARK_ICEBERG_REMOTE_CATALOG_WRITE=0, YAML cannot override!
        monkeypatch.setenv("REPARK_ICEBERG_REMOTE_CATALOG_WRITE", "0")
        with ReparkSession.builder.configFile(yaml_path).create() as locked:
            assert locked._session._worker_env is None
            locked.createDataFrame([(1,)], "id BIGINT").createOrReplaceTempView("seed2")
            with pytest.raises(PermissionError, match="pre-existing"):
                locked.sql("CREATE TABLE s3t_one.testing_ns.denied USING iceberg AS SELECT id FROM seed2")
    finally:
        server.shutdown()
        server.server_close()


def test_audit_security_hardening_profile_env_lockdown_plural_scratch_and_ipv6(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from repark_dotnet.spark.sql._iceberg import _canonical_origin, build_session_host_env, configured_catalogs
    from repark_dotnet.spark.sql._profiles import read_profile

    # 1. profile_env cannot reference secret env vars and never echoes env values on unknown profile
    secret_val = "super-secret-value-never-echo"
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", secret_val)
    evil_yaml = tmp_path / "evil_profile_env.yaml"
    evil_yaml.write_text("version: 1\nprofile_env: AWS_SECRET_ACCESS_KEY\n", encoding="utf-8")
    with pytest.raises(ValueError) as exc_info:
        read_profile(evil_yaml)
    assert secret_val not in str(exc_info.value)

    monkeypatch.setenv("REPARK_APP_ENV", "unconfigured_secret_tag")
    unknown_yaml = tmp_path / "unknown_profile_env.yaml"
    unknown_yaml.write_text("version: 1\nprofile_env: REPARK_APP_ENV\n", encoding="utf-8")
    with pytest.raises(ValueError) as exc_info2:
        read_profile(unknown_yaml)
    assert "unconfigured_secret_tag" not in str(exc_info2.value)

    # 2. Any REPARK_ICEBERG_* env var (including REST_TOKEN and SCRATCH_MAX_BYTES) engages lockdown
    for k in list(os.environ):
        if k.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")):
            monkeypatch.delenv(k, raising=False)
    arn = "arn:aws:s3tables:us-east-2:600211469453:bucket/lockdown-test-bucket"
    settings = {
        "spark.sql.catalog.s3t": "software.amazon.s3tables.iceberg.S3TablesCatalog",
        "spark.sql.catalog.s3t.warehouse": arn,
        "spark.sql.catalog.s3t.scratch-directory": str(tmp_path / "s1"),
        "spark.sql.catalog.s3t.scratch-max-bytes": str(2 << 30),
    }
    cats = configured_catalogs(settings, default_scratch_dir=tmp_path / "def")
    # scratch_max_bytes up to 16GiB passes through; > 16GiB clamps maxStagedObjectBytes to 16GiB
    assert json.loads(cats["s3t"]._remote_json or "{}")["storage"]["maxStagedObjectBytes"] == (2 << 30)
    clamped = configured_catalogs(
        {**settings, "spark.sql.catalog.s3t.scratch-max-bytes": str(20 << 30)},
        default_scratch_dir=tmp_path / "def",
    )
    assert json.loads(clamped["s3t"]._remote_json or "{}")["storage"]["maxStagedObjectBytes"] == (16 << 30)

    monkeypatch.setenv("REPARK_ICEBERG_REST_TOKEN", "bearer-xyz")
    assert build_session_host_env(cats, settings, default_scratch_dir=tmp_path / "def") is None
    monkeypatch.delenv("REPARK_ICEBERG_REST_TOKEN")

    monkeypatch.setenv("REPARK_ICEBERG_SCRATCH_MAX_BYTES", "1048576")
    assert build_session_host_env(cats, settings, default_scratch_dir=tmp_path / "def") is None
    monkeypatch.delenv("REPARK_ICEBERG_SCRATCH_MAX_BYTES")

    # 3. Disjoint scratch directories emit REPARK_ICEBERG_SCRATCH_ROOTS instead of widening commonpath to "/"
    dir_a = tmp_path / "scratch_a"
    dir_b = tmp_path / "scratch_b"
    multi_settings = {
        "spark.sql.catalog.a": "software.amazon.s3tables.iceberg.S3TablesCatalog",
        "spark.sql.catalog.a.warehouse": arn,
        "spark.sql.catalog.a.scratch-directory": str(dir_a),
        "spark.sql.catalog.b": "org.apache.iceberg.aws.glue.GlueCatalog",
        "spark.sql.catalog.b.warehouse": "s3://my-glue-wh",
        "spark.sql.catalog.b.client.region": "us-east-2",
        "spark.sql.catalog.b.scratch-directory": str(dir_b),
    }
    multi_cats = configured_catalogs(multi_settings, default_scratch_dir=tmp_path / "def")
    host_env = build_session_host_env(multi_cats, multi_settings, default_scratch_dir=tmp_path / "def")
    assert host_env is not None
    assert "REPARK_ICEBERG_SCRATCH_ROOT" not in host_env
    assert json.loads(host_env["REPARK_ICEBERG_SCRATCH_ROOTS"]) == sorted([str(dir_a.resolve()), str(dir_b.resolve())])

    # 4. IPv6 origins keep brackets
    assert _canonical_origin("http://[::1]:9000/iceberg/") == "http://[::1]:9000/"
    assert _canonical_origin("https://[2001:db8::1]/") == "https://[2001:db8::1]/"


def test_yaml_parser_hardening_profiles_and_get_or_create_edge_cases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from repark_dotnet.spark.sql._iceberg import _read_aws_config_region, configured_catalogs
    from repark_dotnet.spark.sql._profiles import read_profile

    for k in list(os.environ):
        if k.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")):
            monkeypatch.delenv(k, raising=False)

    # 1. YAML parser: apostrophes in plain scalars, JSON flow mappings, nested inline sequences
    parsed = parse_yaml(
        """
app: John's App
meta: {"k":1,"v":"ok"}
matrix:
  - - 1
    - 2
"""
    )
    assert isinstance(parsed, dict)
    assert parsed["app"] == "John's App"
    assert parsed["meta"] == {"k": 1, "v": "ok"}
    assert parsed["matrix"] == [[1, 2]]

    # 2. YAML parser rejects mutual-recursion depth DoS, empty flow items, trailing garbage, flow anchors/merge, block scalars
    deep = "".join("  " * i + "- a:\n" for i in range(40)) + "  " * 40 + "1\n"
    with pytest.raises(ValueError, match="depth"):
        parse_yaml(deep)
    for bad in (
        "a: [, 1]\n",
        "a: [1, , 2]\n",
        "a: {: 1}\n",
        'a: "ok" trailing\n',
        "a: {<<: 1}\n",
        "note: |2\n    indented\n",
        "note: >-2\n    folded\n",
    ):
        with pytest.raises(ValueError):
            parse_yaml(bad)

    # 3. Reject version: true, empty interpolated path, top-level keys in profile override, camelCase & inactive secrets
    for content in (
        "version: true\n",
        "version: 1\ncatalogs:\n  local:\n    kind: sqlite\n    warehouse: ${EMPTY_WH_VAR:-}\n",
        "version: 1\nprofiles:\n  dev:\n    version: 1\n",
        "version: 1\nprofiles:\n  unused:\n    catalogs:\n      x:\n        awsSecretAccessKey: nope\n",
    ):
        p = tmp_path / f"bad_{abs(hash(content))}.yaml"
        p.write_text(content, encoding="utf-8")
        with pytest.raises(ValueError):
            read_profile(p, "dev" if "dev:" in content else None)

    # 4. read_only: false stays writable; profile storage override applies to base catalogs; spill_directory auto-created
    arn = "arn:aws:s3tables:us-east-2:600211469453:bucket/profile-storage-test"
    cfg = tmp_path / "profile_storage.yaml"
    cfg.write_text(
        f"""
version: 1
session:
  app_name: John's App
  spill_directory: ./auto_spill_dir
storage:
  region: us-east-1
  scratch_max_bytes: 64MiB
catalogs:
  local:
    kind: sqlite
    warehouse: ./local_wh
    read_only: false
  s3t:
    kind: s3tables
    warehouse: {arn}
    io-impl: org.apache.iceberg.aws.s3.S3FileIO
profiles:
  prod:
    storage:
      region: us-east-2
      scratch_max_bytes: 256MiB
""",
        encoding="utf-8",
    )
    with ReparkSession.builder.configFile(cfg, profile="prod").create() as spark:
        assert spark.appName == "John's App"
        assert (tmp_path / "auto_spill_dir").is_dir()
        assert spark._session._catalogs["local"].write_namespaces == frozenset({"*"})
        s3t_remote = json.loads(spark._session._catalogs["s3t"]._remote_json or "{}")
        assert s3t_remote["storage"]["region"] == "us-east-2"
        assert s3t_remote["storage"]["maxScratchBytes"] == (256 << 20)

    # 5. Direct GlueCatalog / S3TablesCatalog with s3.endpoint and io-impl accepted as modern_style
    direct_cats = configured_catalogs(
        {
            "spark.sql.catalog.g": "org.apache.iceberg.aws.glue.GlueCatalog",
            "spark.sql.catalog.g.warehouse": "s3://my-bucket",
            "spark.sql.catalog.g.client.region": "us-east-2",
            "spark.sql.catalog.g.s3.endpoint": "http://127.0.0.1:9000/",
            "spark.sql.catalog.g.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        },
        default_scratch_dir=tmp_path / "sc",
    )
    assert "g" in direct_cats

    # 6. getOrCreate() with repeat inline memory catalog is idempotent (no tempdir leak),
    # and adding a remote catalog onto an already active session raises ValueError
    mem_cfg = {
        "spark.sql.catalog.mem": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.mem.type": "memory",
    }
    with ReparkSession.builder.config(map=mem_cfg).getOrCreate() as first:
        tempdir_count = len(first._session._owned_tempdirs)
        second = ReparkSession.builder.config(map=mem_cfg).getOrCreate()
        assert second is first
        assert len(first._session._owned_tempdirs) == tempdir_count
        with pytest.raises(ValueError, match="Cannot add remote catalog"):
            ReparkSession.builder.config(
                map={
                    "spark.sql.catalog.s3t": "software.amazon.s3tables.iceberg.S3TablesCatalog",
                    "spark.sql.catalog.s3t.warehouse": arn,
                }
            ).getOrCreate()

    # 7. _read_aws_config_region matches C# AwsProfileConfig (comments, sub-keys, bare profile, credentials fallback)
    aws_dir = tmp_path / "aws"
    aws_dir.mkdir()
    aws_cfg = aws_dir / "config"
    aws_creds = aws_dir / "credentials"
    aws_cfg.write_text(
        """
[profile work]
s3 =
    region = wrong-subkey
region = us-west-2 # inline comment
[bareprof]
region = eu-central-1 ; semicolon comment
""",
        encoding="utf-8",
    )
    aws_creds.write_text("[creds_only]\nregion = ap-south-1\n", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(aws_cfg))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(aws_creds))
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    monkeypatch.setenv("AWS_PROFILE", "work")
    assert _read_aws_config_region() == "us-west-2"
    monkeypatch.setenv("AWS_PROFILE", "bareprof")
    assert _read_aws_config_region() == "eu-central-1"
    monkeypatch.setenv("AWS_PROFILE", "creds_only")
    assert _read_aws_config_region() == "ap-south-1"


def test_sse_kms_path_style_and_vended_empty_locations_yaml_and_builder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from repark_dotnet.spark.sql._iceberg import configured_catalogs

    for k in list(os.environ):
        if k.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")):
            monkeypatch.delenv(k, raising=False)

    cfg = tmp_path / "sse_kms.yaml"
    cfg.write_text(
        """
version: 1
storage:
  region: us-east-1
  sse_type: kms
  sse_kms_key_id: arn:aws:kms:us-east-1:123456789012:key/demo-key
  sse_bucket_key_enabled: true
  path_style_access: false
catalogs:
  glue_rest:
    kind: glue
    glue_use_rest: true
    vended_credentials: true
    glue_id: "123456789012"
  minio_rest:
    kind: rest
    uri: https://catalog.example/
    warehouse: minio_wh
    vended_credentials: true
    s3_endpoint: https://minio.example/
    path_style_access: true
    sse_type: AES256
""",
        encoding="utf-8",
    )
    with ReparkSession.builder.configFile(cfg).create() as spark:
        glue_remote = json.loads(spark._session._catalogs["glue_rest"]._remote_json or "{}")
        assert glue_remote["requestVendedCredentials"] is True
        assert glue_remote["storage"]["allowedLocations"] == []
        assert glue_remote["storage"]["sseType"] == "aws:kms"
        assert glue_remote["storage"]["sseKmsKeyId"] == "arn:aws:kms:us-east-1:123456789012:key/demo-key"
        assert glue_remote["storage"]["sseBucketKeyEnabled"] is True
        assert "forcePathStyle" not in glue_remote["storage"]

        minio_remote = json.loads(spark._session._catalogs["minio_rest"]._remote_json or "{}")
        assert minio_remote["storage"]["forcePathStyle"] is True
        assert minio_remote["storage"]["sseType"] == "AES256"
        assert "sseKmsKeyId" not in minio_remote["storage"]

    # Reject invalid SSE combinations cleanly
    with pytest.raises(ValueError, match="sse_kms_key_id"):
        configured_catalogs(
            {
                "spark.sql.catalog.bad": "org.apache.iceberg.aws.glue.GlueCatalog",
                "spark.sql.catalog.bad.warehouse": "s3://my-bucket",
                "spark.sql.catalog.bad.client.region": "us-east-1",
                "spark.sql.catalog.bad.s3.sse.type": "AES256",
                "spark.sql.catalog.bad.s3.sse.key": "alias/wrong",
            },
            default_scratch_dir=tmp_path / "sc",
        )


def test_yaml_auto_wires_spill_directory_from_scratch_and_toml_parses_spill_and_byte_sizes(tmp_path: Path) -> None:
    from repark_dotnet.spark.sql._profiles import read_profile

    yaml_auto = tmp_path / "auto_spill.yaml"
    yaml_auto.write_text(
        """
version: 1
storage:
  scratch_directory: ./work/scratch
catalogs:
  local:
    kind: memory
""",
        encoding="utf-8",
    )
    prof_auto = read_profile(yaml_auto)
    assert prof_auto.settings["repark.spillDirectory"] == str((tmp_path / "work" / "scratch" / "spill").resolve())

    yaml_explicit = tmp_path / "explicit_spill.yaml"
    yaml_explicit.write_text(
        """
version: 1
session:
  spill_directory: ./custom_spill
storage:
  scratch_directory: ./work/scratch
catalogs:
  local:
    kind: memory
""",
        encoding="utf-8",
    )
    prof_explicit = read_profile(yaml_explicit)
    assert prof_explicit.settings["repark.spillDirectory"] == str((tmp_path / "custom_spill").resolve())

    toml_path = tmp_path / "profile.toml"
    toml_path.write_text(
        """
[default.session]
spill_directory = "./toml_spill"
max_memory_bytes = "512MiB"
max_spill_bytes = "2GiB"
""",
        encoding="utf-8",
    )
    prof_toml = read_profile(toml_path)
    assert prof_toml.settings["repark.spillDirectory"] == str((tmp_path / "toml_spill").resolve())
    assert prof_toml.settings["repark.maxMemoryBytes"] == 512 << 20
    assert prof_toml.settings["repark.maxSpillBytes"] == 2 << 30


def test_local_only_session_with_cache_enabled_does_not_crash_and_get_or_create_checks_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for k in list(os.environ):
        if k.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")):
            monkeypatch.delenv(k, raising=False)

    cfg = tmp_path / "local_cache.yaml"
    cfg.write_text(
        f"""
version: 1
cache:
  enabled: true
  directory: {tmp_path / "cache_dir"}
  max_disk_bytes: 64MiB
catalogs:
  local:
    kind: memory
""",
        encoding="utf-8",
    )
    with ReparkSession.builder.configFile(cfg).create() as spark:
        assert spark.sql("SELECT 42 AS answer").collect()[0].answer == 42

    # getOrCreate rejects changing fixed cache settings on an active session
    with ReparkSession.builder.appName("cache-fixed").config("repark.cache.enabled", "false").getOrCreate() as active:
        assert active.sql("SELECT 1 AS ok").collect()[0].ok == 1
        with pytest.raises(ValueError, match="fixed at session creation"):
            ReparkSession.builder.appName("cache-fixed").config("repark.cache.enabled", "true").getOrCreate()


def test_wave4_legacy_profile_overrides_env_fallback_and_snapshot_pipeline_compat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib

    import pyarrow as pa
    import repark_dotnet as rpdn
    from repark_dotnet.pipeline import SnapshotPipeline
    from repark_dotnet.snapshots import load_snapshot, write_snapshot
    from repark_dotnet.spark.sql._profiles import read_profile

    # 1. YAML profile override using legacy qengine.* overrides default canonical repark.* instead of getting clobbered
    yaml_cfg = tmp_path / "legacy_override.yaml"
    yaml_cfg.write_text(
        """
version: 1
session:
  max_memory_bytes: 512MiB
profiles:
  prod:
    conf:
      qengine.maxMemoryBytes: 1073741824
""",
        encoding="utf-8",
    )
    prof = read_profile(yaml_cfg, profile="prod")
    assert prof.settings["repark.maxMemoryBytes"] == 1073741824
    assert "qengine.maxMemoryBytes" not in prof.settings

    # Duplicate canonical + legacy key in the same layer fails closed
    dup_yaml = tmp_path / "dup_legacy.yaml"
    dup_yaml.write_text(
        """
version: 1
conf:
  repark.batchSize: 1024
  qengine.batchSize: 2048
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate configuration key"):
        read_profile(dup_yaml)

    # 2. TOML profile override using legacy qengine.* overrides [default] canonical repark.* + QENGINE_ENV fallback
    toml_cfg = tmp_path / "legacy_override.toml"
    toml_cfg.write_text(
        """
[default.session]
batch_size = 2048

[staging.conf]
"qengine.batchSize" = 4096
""",
        encoding="utf-8",
    )
    monkeypatch.delenv("REPARK_ENV", raising=False)
    monkeypatch.setenv("QENGINE_ENV", "staging")
    prof_toml = read_profile(toml_cfg, profile="auto")
    assert prof_toml.name == "staging"
    assert prof_toml.settings["repark.batchSize"] == 4096
    assert "qengine.batchSize" not in prof_toml.settings

    # 3. SnapshotPipeline accepts pre-rename "qengine-append-projection-v1" committed checkpoints
    src_dir = tmp_path / "pipe_src"
    sink_dir = tmp_path / "pipe_sink"
    sql_text = "SELECT id, id * 2 AS doubled FROM input"
    with rpdn.Session() as sess:
        write_snapshot(sess.createDataFrame(pa.table({"id": [1, 2]})), src_dir, "create", None, 1000)
        src_v1 = load_snapshot(src_dir, 1)
        legacy_identity: dict[str, str | int] = {
            "kind": "qengine-append-projection-v1",
            "sourcePath": str(src_dir.resolve()),
            "sourceTableId": src_v1.table_id,
            "inputVersion": src_v1.version,
            "transformRevision": "1",
            "inputManifestSha256": src_v1.digest,
            "transformSha256": hashlib.sha256(sql_text.encode("utf-8")).hexdigest(),
        }
        legacy_commit_id = hashlib.sha256(
            json.dumps(legacy_identity, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        write_snapshot(
            sess.createDataFrame(pa.table({"id": [1, 2], "doubled": [2, 4]})),
            sink_dir,
            "create",
            None,
            1000,
            transaction={**legacy_identity, "commitId": legacy_commit_id},
        )
        write_snapshot(sess.createDataFrame(pa.table({"id": [3]})), src_dir, "append", 1, 1000)
        pipe = SnapshotPipeline(src_dir, sink_dir, sql_text)
        drained = pipe.drain(sess)
        assert drained.commits_written == 1
        assert drained.checkpoint_version == 2
        assert sess.read.snapshot(sink_dir).orderBy("id").collect() == [
            {"id": 1, "doubled": 2},
            {"id": 2, "doubled": 4},
            {"id": 3, "doubled": 6},
        ]


def test_wave5_yaml_vended_credentials_legacy_journal_guard_and_replace_table_receipt_kind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from repark_dotnet.iceberg._dotnet_receipts import _KINDS
    from repark_dotnet.spark.sql._iceberg import build_session_host_env, configured_catalogs
    from repark_dotnet.spark.sql._profiles import read_profile
    from repark_dotnet.spark.sql._yaml import check_nonsecret_key

    # L2: icebergReplaceTable maps to "data" in _KINDS
    assert _KINDS["icebergReplaceTable"] == "data"

    # M4: spark.sql.catalog.<alias>.rest.vended-credentials is accepted, while actual secret keys remain rejected
    check_nonsecret_key("spark.sql.catalog.my_cat.rest.vended-credentials")
    check_nonsecret_key("spark.sql.catalog.s3t.rest.vendedCredentials")
    with pytest.raises(ValueError, match="credential"):
        check_nonsecret_key("spark.sql.catalog.my_cat.rest.credentials")
    with pytest.raises(ValueError, match="credential"):
        check_nonsecret_key("spark.sql.catalog.my_cat.rest.token")

    vended_yaml = tmp_path / "vended_conf.yaml"
    vended_yaml.write_text(
        """
version: 1
conf:
  spark.sql.catalog.s3t.rest.vended-credentials: true
""",
        encoding="utf-8",
    )
    prof = read_profile(vended_yaml)
    assert prof.settings["spark.sql.catalog.s3t.rest.vended-credentials"] is True

    # H2: build_session_host_env fails closed when legacy ~/.cache/qengine/journal/iceberg-publications.db exists
    #     and ~/.cache/repark-dotnet/journal/iceberg-publications.db does not (with REPARK_ICEBERG_REST_JOURNAL unset)
    for k in list(os.environ):
        if k.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")):
            monkeypatch.delenv(k, raising=False)
    fake_home = tmp_path / "home"
    legacy_journal = fake_home / ".cache" / "qengine" / "journal"
    legacy_journal.mkdir(parents=True)
    (legacy_journal / "iceberg-publications.db").write_bytes(b"sqlite-placeholder")
    monkeypatch.setenv("HOME", str(fake_home))

    arn = "arn:aws:s3tables:us-east-2:600211469453:bucket/journal-guard-test"
    settings = {
        "spark.sql.catalog.s3t": "software.amazon.s3tables.iceberg.S3TablesCatalog",
        "spark.sql.catalog.s3t.warehouse": arn,
        "spark.sql.catalog.s3t.write-namespaces": "analytics",
    }
    cats = configured_catalogs(settings, default_scratch_dir=tmp_path / "sc")
    with pytest.raises(ValueError, match="Legacy QEngine REST publication journal"):
        build_session_host_env(cats, settings, default_scratch_dir=tmp_path / "sc")

    # Succeeds once the new RePark journal exists or an explicit journal-directory override is set.
    explicit_settings = {**settings, "spark.sql.catalog.s3t.journal-directory": str(tmp_path / "explicit_journal")}
    env = build_session_host_env(cats, explicit_settings, default_scratch_dir=tmp_path / "sc")
    assert env is not None
    assert env["REPARK_ICEBERG_REST_JOURNAL"] == str((tmp_path / "explicit_journal").resolve())

    new_journal = fake_home / ".cache" / "repark-dotnet" / "journal"
    new_journal.mkdir(parents=True)
    (new_journal / "iceberg-publications.db").write_bytes(b"sqlite-new")
    env2 = build_session_host_env(cats, settings, default_scratch_dir=tmp_path / "sc")
    assert env2 is not None
    assert env2["REPARK_ICEBERG_REST_JOURNAL"] == str(new_journal.resolve())
