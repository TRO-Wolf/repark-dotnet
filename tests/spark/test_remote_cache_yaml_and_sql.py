"""Remote cache tests: YAML cache config, SQL CLEAR CACHE / REFRESH TABLE / CALL system.cache_stats(), and persistent disk cache."""

from __future__ import annotations

import importlib.util
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import ModuleType

import pytest
from qengine.spark.sql import SparkSession
from qengine.spark.sql._profiles import read_profile


def _load_aws_qual_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_aws_glue_s3tables.py"
    spec = importlib.util.spec_from_file_location("qualify_aws_glue_s3tables_cache_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_yaml_cache_block_parsing_profile_overrides_and_validation(tmp_path: Path) -> None:
    cfg = tmp_path / "reparkdn.yaml"
    cfg.write_text(
        """
version: 1
session:
  app_name: cache-yaml-test
cache:
  enabled: true
  directory: ./local_cache
  max_disk_bytes: 2GiB
  max_memory_bytes: 128MiB
  block_size: 1MiB
  validation_mode: immutable
  catalog_head_ttl_seconds: 0
profiles:
  strict:
    cache:
      validation_mode: etag
      catalog_head_ttl_seconds: 15
""".lstrip(),
        encoding="utf-8",
    )

    default_prof = read_profile(cfg)
    assert default_prof.settings["qengine.cache.enabled"] == "true"
    assert default_prof.settings["qengine.cache.directory"] == str((tmp_path / "local_cache").resolve())
    assert default_prof.settings["qengine.cache.maxDiskBytes"] == 2 << 30
    assert default_prof.settings["qengine.cache.maxMemoryBytes"] == 128 << 20
    assert default_prof.settings["qengine.cache.blockSizeBytes"] == 1 << 20
    assert default_prof.settings["qengine.cache.validationMode"] == "immutable"
    assert default_prof.settings["qengine.cache.catalogHeadTtlSeconds"] == 0

    strict_prof = read_profile(cfg, profile="strict")
    assert strict_prof.settings["qengine.cache.validationMode"] == "etag"
    assert strict_prof.settings["qengine.cache.catalogHeadTtlSeconds"] == 15

    bad = tmp_path / "bad.yaml"
    bad.write_text("version: 1\ncache:\n  validation_mode: bogus\n", encoding="utf-8")
    with pytest.raises(ValueError, match="validation_mode"):
        read_profile(bad)


def test_yaml_end_to_end_ram_disk_cache_restart_profile_and_sql_controls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mod = _load_aws_qual_module()
    for var in list(os.environ):
        if var.startswith("QENGINE_ICEBERG_"):
            monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", mod.LOOPBACK_ACCESS_KEY)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", mod.LOOPBACK_SECRET_KEY)
    monkeypatch.setenv("AWS_SESSION_TOKEN", mod.LOOPBACK_SESSION_TOKEN)

    state = mod._AwsLoopbackState()
    server = mod._LoopbackHttpServer(("127.0.0.1", 0), mod._make_handler(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        origin = f"http://127.0.0.1:{server.server_port}/"
        scratch = tmp_path / "scratch"
        cache_dir = tmp_path / "cache"
        journal = tmp_path / "journal"
        cfg = tmp_path / "reparkdn.yaml"
        cfg.write_text(
            f"""
version: 1
session:
  app_name: cache-e2e-test
  default_catalog: s3tables
storage:
  region: {mod.REGION}
  s3_endpoint: {origin}
  scratch_directory: {scratch}
  scratch_max_bytes: 128MiB
  journal_directory: {journal}
cache:
  enabled: true
  directory: {cache_dir}
  max_disk_bytes: 128MiB
  max_memory_bytes: 64MiB
  block_size: 256KiB
  validation_mode: immutable
  catalog_head_ttl_seconds: 0
catalogs:
  s3tables:
    kind: s3tables
    warehouse: {mod.BUCKET_ARN}
    uri: {origin}iceberg/
""".lstrip(),
            encoding="utf-8",
        )

        # Session 1: Create table, cold read, warm RAM read, CALL system.cache_stats(), REFRESH TABLE, mutation auto-invalidation
        with SparkSession.builder.configFile(cfg).create() as spark1:
            spark1.sql("CREATE NAMESPACE IF NOT EXISTS s3tables.analytics")
            spark1.range(200).createOrReplaceTempView("src_init")
            spark1.sql(
                """
                CREATE TABLE s3tables.analytics.sales USING iceberg
                TBLPROPERTIES ('format-version'='3') AS
                SELECT id, id * 10 AS amount FROM src_init
                """
            )
            cold_rows = spark1.sql("SELECT COUNT(*) AS c, SUM(amount) AS s FROM s3tables.analytics.sales").collect()
            assert (cold_rows[0].c, cold_rows[0].s) == (200, sum(i * 10 for i in range(200)))
            stats_after_cold = spark1.cache_stats()
            assert stats_after_cold["enabled"] is True
            assert stats_after_cold["diskEntries"] > 0

            # Warm RAM query: profile reports 0 S3 GETs & > 0 cacheRamHits!
            warm_df = spark1.sql("SELECT COUNT(*) AS c, SUM(amount) AS s FROM s3tables.analytics.sales")
            warm_profile = warm_df._frame.profile()
            assert warm_profile.get("s3GetRequests", 0) == 0
            assert warm_profile.get("cacheRamHits", 0) > 0

            # CALL system.cache_stats() returns typed 1-row DataFrame
            cs_rows = spark1.sql("CALL s3tables.system.cache_stats()").collect()
            assert len(cs_rows) == 1
            assert cs_rows[0].enabled is True
            assert cs_rows[0].ram_hits > 0
            assert cs_rows[0].disk_entries > 0

            # REFRESH TABLE works cleanly
            spark1.sql("REFRESH TABLE s3tables.analytics.sales")

            # Mutation immediately visible (auto-invalidates table cache & checks live head)
            spark1.range(50).createOrReplaceTempView("src_delta")
            spark1.sql(
                "INSERT INTO s3tables.analytics.sales SELECT id + 200 AS id, (id + 200) * 10 AS amount FROM src_delta"
            )
            after_insert = spark1.sql("SELECT COUNT(*) AS c FROM s3tables.analytics.sales").collect()
            assert after_insert[0].c == 250

            # Scratch directory stays completely clean (zero leftover staged temp files; spill/ subdir may exist empty)
            assert not scratch.exists() or not any(p.is_file() for p in scratch.rglob("*"))

        # Session 2: Fresh worker process pointing at the SAME cache_dir -> warm persistent disk hits!
        with SparkSession.builder.configFile(cfg).create() as spark2:
            rows2 = spark2.sql("SELECT COUNT(*) AS c, SUM(amount) AS s FROM s3tables.analytics.sales").collect()
            assert (rows2[0].c, rows2[0].s) == (250, sum(i * 10 for i in range(250)))
            stats2 = spark2.cache_stats()
            assert stats2["enabled"] is True
            assert stats2["diskHits"] > 0
            assert stats2["bytesFromDisk"] > 0

            # CLEAR CACHE empties both RAM and disk
            spark2.sql("CLEAR CACHE")
            cleared = spark2.cache_stats()
            assert cleared["ramEntries"] == 0
            assert cleared["diskEntries"] == 0
    finally:
        server.shutdown()
        server.server_close()


def test_concurrent_sessions_open_shared_disk_cache_and_observe_live_stats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib
    import sqlite3
    from contextlib import closing

    cache_dir = tmp_path / "shared_cache"
    limit = str(32 << 20)
    for var in list(os.environ):
        if var.startswith("QENGINE_ICEBERG_"):
            monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("QENGINE_ICEBERG_CACHE_ROOT", str(cache_dir))
    monkeypatch.setenv("QENGINE_ICEBERG_CACHE_ENABLED", "0")
    monkeypatch.setenv("QENGINE_ICEBERG_CACHE_MAX_BYTES", limit)

    with (
        SparkSession.builder.config("qengine.cache.enabled", "true")
        .config("qengine.cache.directory", str(cache_dir))
        .config("qengine.cache.maxDiskBytes", limit)
        .create() as init
    ):
        assert init.cache_stats()["diskEntries"] == 0

    entry_count = 64
    with closing(sqlite3.connect(cache_dir / "cache_index.sqlite")) as con, con:
        for i in range(entry_count):
            key = hashlib.sha256(f"concurrent-open-{i}".encode()).hexdigest()
            blob = hashlib.shake_128(key.encode()).digest(1024)
            path = cache_dir / "blobs" / key[:2] / f"{key}.bin"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(blob)
            con.execute(
                "INSERT INTO cache_entries(key_hash,size_bytes,sha256,last_access_ms) VALUES (?,?,?,?)",
                (key, len(blob), hashlib.sha256(blob).hexdigest(), i),
            )

    barrier = threading.Barrier(4)

    def open_and_check() -> tuple[int, int, int]:
        barrier.wait()
        with (
            SparkSession.builder.config("qengine.cache.enabled", "true")
            .config("qengine.cache.directory", str(cache_dir))
            .config("qengine.cache.maxDiskBytes", limit)
            .create() as spark
        ):
            first = spark.cache_stats()
            second = spark.cache_stats()
            assert first["diskEntries"] == second["diskEntries"] == entry_count
            assert first["diskBytes"] == second["diskBytes"] == entry_count * 1024
            worker = spark._session._worker
            assert worker is not None and worker._process is not None
            return (first["diskEntries"], first["diskBytes"], worker._process.pid)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = [fut.result() for fut in [pool.submit(open_and_check) for _ in range(4)]]

    assert len({pid for _, _, pid in results}) == 4
    assert all(entries == entry_count and size == entry_count * 1024 for entries, size, _ in results)
