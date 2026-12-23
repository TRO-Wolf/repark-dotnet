"""Tier 3 offline/local AWS scale, spill, >5 MiB multipart, paired cache benchmark, and optional cross-engine interop.

Reproduces the 1,000,000-row S3 Tables & Glue workflow (CTAS -> paired uncached vs cached SELECT
(cold, warm RAM, fresh-session warm disk) -> MOR & COW MERGE resident + forced spill ->
UPDATE -> DELETE -> OPTIMIZE -> post-compaction SELECT) against strict loopback AWS emulators.

Run locally under loopback isolation and resource supervision:
    scripts/iceberg/offline.sh python scripts/ci/watch_resources.py \
        --report /tmp/qengine-scale-resources.json -- \
        python scripts/iceberg/qualify_aws_scale_and_cache.py --rows 1000000 --runs 3
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import importlib.util
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
from typing import Any
from uuid import uuid4

import pyarrow as pa
import qengine as qe
from qengine.iceberg import Catalog, NativeCatalog, s3_storage
from qengine.spark.sql import SparkSession


def _load_aws_loopback_module() -> ModuleType:
    path = Path(__file__).resolve().parent / "qualify_aws_glue_s3tables.py"
    spec = importlib.util.spec_from_file_location("_qualify_aws_glue_s3tables_scale", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _tree_rss_bytes(pid: int) -> int:
    visited: set[int] = set()
    pending = [pid]
    total = 0
    page_size = os.sysconf("SC_PAGE_SIZE")
    while pending:
        cur = pending.pop()
        if cur in visited:
            continue
        visited.add(cur)
        proc = Path("/proc") / str(cur)
        try:
            total += int((proc / "statm").read_text().split()[1]) * page_size
            for entry in (proc / "task").glob("*/children"):
                try:
                    pending.extend(int(x) for x in entry.read_text().split())
                except (FileNotFoundError, ProcessLookupError, ValueError):
                    continue
        except (FileNotFoundError, ProcessLookupError, ValueError):
            continue
    return total


def _git_revision() -> str:
    try:
        out = subprocess.check_output(["git", "rev-parse", "--short=12", "HEAD"], text=True, stderr=subprocess.DEVNULL)
        return out.strip()
    except Exception:
        return "unknown"


def _build_synthetic_bars(num_rows: int, *, start_idx: int = 0, scale_mult: float = 1.0) -> pa.Table:
    """Generate deterministic futures-style OHLCV bars with string ticker_epoch key."""
    # Vectorized Arrow construction stays fast and low-memory even at 1,000,000 rows.
    symbols_pool = ("ESZ26", "NQZ26", "CLF27", "GCG27")
    base_day = datetime(2026, 1, 2, tzinfo=UTC).date()
    idxs = list(range(start_idx, start_idx + num_rows))
    symbols = [symbols_pool[i & 3] for i in idxs]
    ticker_epochs = [f"{symbols_pool[i & 3]}_{1_700_000_000 + i:010d}" for i in idxs]
    dates = [base_day + timedelta(days=(i % 30)) for i in idxs]
    opens = [round((100.0 + (i % 500) * 0.25) * scale_mult, 2) for i in idxs]
    highs = [round(v + 2.5, 2) for v in opens]
    lows = [round(v - 2.5, 2) for v in opens]
    closes = [round(v + 0.75, 2) for v in opens]
    vols = [int(10 + (i % 250)) for i in idxs]
    return pa.table(
        {
            "contract_symbol": pa.array(symbols, pa.string()),
            "ticker_epoch": pa.array(ticker_epochs, pa.string()),
            "event_date": pa.array(dates, pa.date32()),
            "open": pa.array(opens, pa.float64()),
            "high": pa.array(highs, pa.float64()),
            "low": pa.array(lows, pa.float64()),
            "close": pa.array(closes, pa.float64()),
            "total_volume": pa.array(vols, pa.int64()),
        }
    )


def _open_spark(
    *,
    catalog_alias: str,
    catalog: NativeCatalog,
    spill_dir: Path,
    max_memory_bytes: int,
    cache_enabled: bool,
    cache_dir: Path | None,
    cache_memory_bytes: int = 256 << 20,
    cache_disk_bytes: int = 1 << 30,
    cache_block_bytes: int = 2 << 20,
) -> SparkSession:
    builder = (
        SparkSession.builder.config("qengine.maxMemoryBytes", str(max_memory_bytes))
        .config("qengine.spillDirectory", str(spill_dir))
        .config("qengine.maxSpillBytes", str(2 << 30))
        .config("qengine.executionParallelism", "4")
        .config("qengine.parquetParallelism", "4")
    )
    if cache_enabled and cache_dir is not None:
        builder = (
            builder.config("qengine.cache.enabled", "true")
            .config("qengine.cache.directory", str(cache_dir))
            .config("qengine.cache.maxDiskBytes", str(cache_disk_bytes))
            .config("qengine.cache.maxMemoryBytes", str(cache_memory_bytes))
            .config("qengine.cache.blockSizeBytes", str(cache_block_bytes))
            .config("qengine.cache.validationMode", "immutable")
            .config("qengine.cache.catalogHeadTtlSeconds", "0")
        )
    else:
        builder = builder.config("qengine.cache.enabled", "false")
    spark = builder.create()
    spark.register_catalog(catalog_alias, catalog)
    return spark


def _summarize_ms(samples: list[float]) -> dict[str, Any]:
    return {
        "samples_ms": [round(x, 2) for x in samples],
        "median_ms": round(statistics.median(samples), 2),
        "min_ms": round(min(samples), 2),
        "max_ms": round(max(samples), 2),
    }


def _run_real_multipart_check(
    mod: ModuleType,
    *,
    base: str,
    state: object,
    scratch: Path,
    part_mib: int,
) -> dict[str, Any]:
    """Exercise genuine >=5 MiB/part S3 multipart upload, 503 retry, and AbortMultipartUpload."""
    st: Any = state
    part_bytes = part_mib * (1 << 20)
    total_bytes = part_bytes * 2 + (512 << 10)  # 2 full >=5 MiB parts + 512 KiB trailing part = 3 parts!
    # Generate incompressible pseudo-random payload via SHA-256 counter blocks so Parquet won't shrink below threshold.
    row_payload_len = 256
    n_rows = (total_bytes // row_payload_len) + 512
    # Each row has unique incompressible hex string (256 bytes) -> Parquet file > 2 * part_bytes!
    blobs = [
        hashlib.sha256(f"mp-{i}-a".encode()).hexdigest()
        + hashlib.sha256(f"mp-{i}-b".encode()).hexdigest()
        + hashlib.sha256(f"mp-{i}-c".encode()).hexdigest()
        + hashlib.sha256(f"mp-{i}-d".encode()).hexdigest()
        for i in range(n_rows)
    ]
    tbl = pa.table({"id": pa.array(range(n_rows), pa.int64()), "payload": pa.array(blobs, pa.string())})

    storage_mp = s3_storage(
        endpoint=f"{base}/",
        region=mod.REGION,
        allowed_locations=[f"s3://{mod.WAREHOUSE_BUCKET}/"],
        scratch_directory=scratch,
        force_path_style=True,
        multipart_threshold_bytes=part_bytes,
        multipart_part_bytes=part_bytes,
    )
    glue_mp = Catalog.glue(
        region=mod.REGION,
        catalog_id=mod.ACCOUNT_ID,
        warehouse=f"s3://{mod.WAREHOUSE_BUCKET}/mp-scale/",
        storage=storage_mp,
        endpoint=f"{base}/",
        use_rest=False,
        write_namespaces=("mp",),
    )
    glue_mp.create_namespace("mp")
    completes_before = st.multipart_completes
    parts_before = st.multipart_parts
    aborts_before = st.multipart_aborts
    s3_503_before = st.s3_503_injected

    t0 = time.perf_counter()
    with qe.Session() as sess:
        sess.register_catalog("glue_mp", glue_mp)
        st.inject_s3_put_503 = 1
        sess.createDataFrame(tbl).write_iceberg("glue_mp.mp.large_file", mode="create", commit_id=uuid4())
        # Verify exact row count read back from assembled multipart Parquet object
        assert qe.read_iceberg("glue_mp.mp.large_file", session=sess).num_rows == n_rows

        # Force 403 on part 2 -> verify AbortMultipartUpload fires cleanly!
        st.inject_multipart_part2_403 = True
        aborted = False
        try:
            sess.createDataFrame(tbl).write_iceberg("glue_mp.mp.large_file", mode="append", commit_id=uuid4())
        except Exception:
            aborted = True
        assert aborted, "Expected multipart part-2 403 failure"

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    completes_delta = st.multipart_completes - completes_before
    parts_delta = st.multipart_parts - parts_before
    aborts_delta = st.multipart_aborts - aborts_before
    s3_503_delta = st.s3_503_injected - s3_503_before
    assert completes_delta >= 1, f"Expected >=1 multipart complete, got {completes_delta}"
    assert parts_delta >= 3, f"Expected >=3 multipart parts (>=5 MiB each), got {parts_delta}"
    assert aborts_delta >= 1, f"Expected >=1 multipart abort, got {aborts_delta}"
    assert s3_503_delta >= 1, f"Expected >=1 mid-part 503 retry, got {s3_503_delta}"
    return {
        "status": "passed",
        "part_mib": part_mib,
        "rows": n_rows,
        "multipart_completes": completes_delta,
        "multipart_parts": parts_delta,
        "multipart_aborts": aborts_delta,
        "mid_part_503_retried": s3_503_delta,
        "elapsed_ms": elapsed_ms,
    }


def _try_duckdb_s3_interop(
    *,
    base: str,
    region: str,
    access_key: str,
    secret_key: str,
    session_token: str,
    metadata_location: str,
    expected_rows: int,
    expected_vol_sum: int,
) -> dict[str, Any]:
    """Optional DuckDB readback verification of QEngine-written S3 Iceberg table."""
    try:
        import duckdb
    except ImportError:
        return {"status": "skipped", "reason": "duckdb not installed in current environment"}

    con = duckdb.connect()
    try:
        try:
            con.execute("LOAD iceberg; LOAD httpfs;")
        except Exception:
            return {"status": "skipped", "reason": "duckdb iceberg/httpfs extensions unavailable offline"}
        endpoint_host = base.removeprefix("http://").removeprefix("https://").rstrip("/")
        con.execute(
            f"""
            CREATE SECRET s3_loop (
                TYPE S3,
                KEY_ID '{access_key}',
                SECRET '{secret_key}',
                SESSION_TOKEN '{session_token}',
                REGION '{region}',
                ENDPOINT '{endpoint_host}',
                URL_STYLE 'path',
                USE_SSL false
            );
            """
        )
        row = con.execute(f"SELECT COUNT(*), SUM(total_volume) FROM iceberg_scan('{metadata_location}')").fetchone()
        assert row is not None
        got_rows, got_vol = int(row[0]), int(row[1])
        assert got_rows == expected_rows, f"DuckDB row mismatch: {got_rows} != {expected_rows}"
        assert got_vol == expected_vol_sum, f"DuckDB sum mismatch: {got_vol} != {expected_vol_sum}"
        return {
            "status": "passed",
            "duckdb_version": getattr(duckdb, "__version__", "unknown"),
            "verified_rows": got_rows,
            "verified_total_volume": got_vol,
        }
    finally:
        con.close()


def run_scale_and_cache_qualification(
    *,
    rows: int = 1_000_000,
    runs: int = 3,
    multipart_part_mib: int = 5,
    verify_interop: bool = False,
    backends: tuple[str, ...] = ("s3tables", "glue"),
) -> dict[str, Any]:
    """Run paired uncached vs cached benchmark + MOR/COW resident & forced-spill MERGE + DML + OPTIMIZE."""
    mod = _load_aws_loopback_module()
    state = mod._AwsLoopbackState(
        omit_config_endpoints=True,
        omit_create_vended_creds=True,
        s3t_ambient_no_vending=True,
        strict_s3_tables_wire=True,
    )
    server = mod._LoopbackHttpServer(("127.0.0.1", 0), mod._make_handler(state))
    base = f"http://{server.server_address[0]!s}:{int(server.server_address[1])}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        with TemporaryDirectory(dir="/tmp", prefix="aq-scale-") as tmp:
            root = Path(tmp)
            scratch = root / "scratch"
            scratch.mkdir()
            spill_dir = root / "spill"
            spill_dir.mkdir()
            journal_dir = root / "journal"
            journal_dir.mkdir()
            cache_dir = root / "cache"
            cache_dir.mkdir()

            env_updates = {
                "AWS_ACCESS_KEY_ID": mod.LOOPBACK_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": mod.LOOPBACK_SECRET_KEY,
                "AWS_SESSION_TOKEN": mod.LOOPBACK_SESSION_TOKEN,
                "QENGINE_ICEBERG_S3_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_GLUE_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_S3TABLES_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_GLUE_CATALOG_ID": mod.ACCOUNT_ID,
                "QENGINE_ICEBERG_S3TABLES_BUCKET_ARN": mod.BUCKET_ARN,
                "QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([f"s3://{mod.WAREHOUSE_BUCKET}/"]),
                "QENGINE_ICEBERG_SCRATCH_ROOT": str(scratch),
                "QENGINE_ICEBERG_REST_JOURNAL": str(journal_dir),
                "QENGINE_ICEBERG_REMOTE_CATALOG_WRITE": "1",
                "QENGINE_ICEBERG_CACHE_ROOT": str(cache_dir),
                "QENGINE_ICEBERG_CACHE_MAX_BYTES": str(1 << 30),
            }
            old_env = {k: os.environ.get(k) for k in env_updates}
            os.environ.update(env_updates)
            try:
                t_gen = time.perf_counter()
                seed_table = _build_synthetic_bars(rows, start_idx=0, scale_mult=1.0)
                # Build MERGE source: updates 10% of rows + inserts 5% brand-new rows!
                update_n = max(10, rows // 10)
                insert_n = max(10, rows // 20)
                merge_updates = _build_synthetic_bars(update_n, start_idx=0, scale_mult=2.0)
                merge_inserts = _build_synthetic_bars(insert_n, start_idx=rows, scale_mult=1.5)
                merge_table = pa.concat_tables([merge_updates, merge_inserts])
                gen_ms = round((time.perf_counter() - t_gen) * 1000.0, 2)

                expected_seed_vol = sum(10 + (i % 250) for i in range(rows))
                expected_merged_rows = rows + insert_n
                expected_merged_vol = sum(10 + (i % 250) for i in range(expected_merged_rows))
                peak_rss = _tree_rss_bytes(os.getpid())

                backend_reports: dict[str, Any] = {}
                for backend in backends:
                    b_scratch = scratch / backend
                    b_scratch.mkdir(parents=True, exist_ok=True)
                    b_cache = cache_dir / backend
                    b_cache.mkdir(parents=True, exist_ok=True)
                    storage = s3_storage(
                        endpoint=f"{base}/",
                        region=mod.REGION,
                        allowed_locations=[f"s3://{mod.WAREHOUSE_BUCKET}/"],
                        scratch_directory=b_scratch,
                        force_path_style=True,
                    )
                    if backend == "s3tables":
                        cat = Catalog.s3_tables(
                            table_bucket_arn=mod.BUCKET_ARN,
                            region=mod.REGION,
                            storage=storage,
                            endpoint=f"{base}/iceberg/",
                            write_namespaces=("scale",),
                        )
                    else:
                        cat = Catalog.glue(
                            region=mod.REGION,
                            catalog_id=mod.ACCOUNT_ID,
                            warehouse=f"s3://{mod.WAREHOUSE_BUCKET}/scale-glue/",
                            storage=storage,
                            endpoint=f"{base}/",
                            use_rest=False,
                            write_namespaces=("scale",),
                        )
                    cat.create_namespace("scale")

                    tbl_mor = f"{backend}.scale.bars_mor"
                    tbl_cow = f"{backend}.scale.bars_cow"
                    query_sql = (
                        f"SELECT COUNT(*) AS n, SUM(total_volume) AS vol, "
                        f"ROUND(AVG(close), 2) AS avg_close FROM {tbl_mor}"
                    )

                    # 1. CTAS 1M rows (MOR V2 table matching the starter notebook)
                    with _open_spark(
                        catalog_alias=backend,
                        catalog=cat,
                        spill_dir=spill_dir,
                        max_memory_bytes=1 << 30,
                        cache_enabled=False,
                        cache_dir=None,
                    ) as sp_setup:
                        sp_setup.createDataFrame(seed_table).createOrReplaceTempView("seed_bars")
                        t_ctas = time.perf_counter()
                        sp_setup.sql(
                            f"""
                            CREATE TABLE {tbl_mor}
                            USING iceberg
                            TBLPROPERTIES (
                                'format-version'='2',
                                'write.delete.mode'='merge-on-read',
                                'write.update.mode'='merge-on-read',
                                'write.merge.mode'='merge-on-read'
                            )
                            AS SELECT contract_symbol, ticker_epoch, event_date, open, high, low, close, total_volume
                            FROM seed_bars
                            """
                        )
                        ctas_ms = round((time.perf_counter() - t_ctas) * 1000.0, 2)
                        # Also create a smaller COW copy (or same rows) for COW MERGE verification
                        cow_rows = min(rows, 200_000)
                        sp_setup.createDataFrame(seed_table.slice(0, cow_rows)).createOrReplaceTempView("cow_seed")
                        sp_setup.sql(
                            f"""
                            CREATE TABLE {tbl_cow}
                            USING iceberg
                            TBLPROPERTIES (
                                'format-version'='3',
                                'write.delete.mode'='copy-on-write',
                                'write.update.mode'='copy-on-write',
                                'write.merge.mode'='copy-on-write'
                            )
                            AS SELECT contract_symbol, ticker_epoch, event_date, open, high, low, close, total_volume
                            FROM cow_seed
                            """
                        )
                        peak_rss = max(peak_rss, _tree_rss_bytes(os.getpid()))

                    # 2. Paired alternating uncached vs cached SELECT timing (AGENTS.md: alternate order, separate profiling!)
                    # Each fresh session starts its worker on the first action, so a first query includes
                    # process start and JIT. Compare first queries only with first queries, and the warm
                    # RAM-cache query only with the second query of an uncached session.
                    uncached_samples: list[float] = []
                    uncached_same_session_samples: list[float] = []
                    cold_cached_samples: list[float] = []
                    warm_ram_samples: list[float] = []
                    warm_disk_samples: list[float] = []

                    def _measure_uncached() -> tuple[float, float]:
                        with _open_spark(
                            catalog_alias=backend,
                            catalog=cat,
                            spill_dir=spill_dir,
                            max_memory_bytes=1 << 30,
                            cache_enabled=False,
                            cache_dir=None,
                        ) as sp_u:
                            t0 = time.perf_counter()
                            res = sp_u.sql(query_sql).collect()
                            first_ms = (time.perf_counter() - t0) * 1000.0
                            assert res[0].n == rows and res[0].vol == expected_seed_vol

                            t1 = time.perf_counter()
                            res = sp_u.sql(query_sql).collect()
                            second_ms = (time.perf_counter() - t1) * 1000.0
                            assert res[0].n == rows and res[0].vol == expected_seed_vol
                            return first_ms, second_ms

                    def _measure_cached_round(round_idx: int) -> tuple[float, float, float]:
                        rcache = b_cache / f"r{round_idx}"
                        rcache.mkdir(parents=True, exist_ok=True)
                        with _open_spark(
                            catalog_alias=backend,
                            catalog=cat,
                            spill_dir=spill_dir,
                            max_memory_bytes=1 << 30,
                            cache_enabled=True,
                            cache_dir=rcache,
                        ) as sp_c1:
                            t0 = time.perf_counter()
                            r_cold = sp_c1.sql(query_sql).collect()
                            cold_ms = (time.perf_counter() - t0) * 1000.0
                            assert r_cold[0].n == rows and r_cold[0].vol == expected_seed_vol

                            t1 = time.perf_counter()
                            r_ram = sp_c1.sql(query_sql).collect()
                            ram_ms = (time.perf_counter() - t1) * 1000.0
                            assert r_ram[0].n == rows and r_ram[0].vol == expected_seed_vol

                        # Fresh SparkSession (new worker process) hitting warm disk cache!
                        with _open_spark(
                            catalog_alias=backend,
                            catalog=cat,
                            spill_dir=spill_dir,
                            max_memory_bytes=1 << 30,
                            cache_enabled=True,
                            cache_dir=rcache,
                        ) as sp_c2:
                            t2 = time.perf_counter()
                            r_disk = sp_c2.sql(query_sql).collect()
                            disk_ms = (time.perf_counter() - t2) * 1000.0
                            assert r_disk[0].n == rows and r_disk[0].vol == expected_seed_vol
                        return cold_ms, ram_ms, disk_ms

                    # Alternate AB / BA order across runs!
                    for r_idx in range(runs):
                        if r_idx % 2 == 0:
                            u_first, u_second = _measure_uncached()
                            c_ms, ram_ms, d_ms = _measure_cached_round(r_idx)
                        else:
                            c_ms, ram_ms, d_ms = _measure_cached_round(r_idx)
                            u_first, u_second = _measure_uncached()
                        uncached_samples.append(u_first)
                        uncached_same_session_samples.append(u_second)
                        cold_cached_samples.append(c_ms)
                        warm_ram_samples.append(ram_ms)
                        warm_disk_samples.append(d_ms)
                        peak_rss = max(peak_rss, _tree_rss_bytes(os.getpid()))

                    # Separate profiling pass (AGENTS.md: profile separately from timed execution!)
                    prof_cache = b_cache / "profile_pass"
                    prof_cache.mkdir(parents=True, exist_ok=True)
                    for f in b_scratch.rglob("*"):
                        if f.is_file():
                            f.unlink()
                    with _open_spark(
                        catalog_alias=backend,
                        catalog=cat,
                        spill_dir=spill_dir,
                        max_memory_bytes=1 << 30,
                        cache_enabled=False,
                        cache_dir=None,
                    ) as sp_p0:
                        p_uncached = sp_p0.sql(query_sql).profile()
                        p_uncached_second = sp_p0.sql(query_sql).profile()
                        assert int(p_uncached.get("s3GetRequests", 0)) > 0
                    with _open_spark(
                        catalog_alias=backend,
                        catalog=cat,
                        spill_dir=spill_dir,
                        max_memory_bytes=1 << 30,
                        cache_enabled=True,
                        cache_dir=prof_cache,
                    ) as sp_p1:
                        p_cold = sp_p1.sql(query_sql).profile()
                        p_warm_ram = sp_p1.sql(query_sql).profile()
                        assert int(p_cold.get("s3GetRequests", 0)) > 0
                        assert int(p_warm_ram.get("s3GetRequests", 0)) == 0
                        assert int(p_warm_ram.get("cacheRamHits", 0)) > 0
                    with _open_spark(
                        catalog_alias=backend,
                        catalog=cat,
                        spill_dir=spill_dir,
                        max_memory_bytes=1 << 30,
                        cache_enabled=True,
                        cache_dir=prof_cache,
                    ) as sp_p2:
                        p_warm_disk = sp_p2.sql(query_sql).profile()
                        assert int(p_warm_disk.get("s3GetRequests", 0)) == 0
                        assert int(p_warm_disk.get("cacheDiskHits", 0)) > 0
                        assert not any(p.is_file() for p in b_scratch.rglob("*")), (
                            "Warm cached read created scratch files"
                        )

                    # 3. MOR MERGE INTO (resident 1 GiB) + forced-spill MOR MERGE (tight 64 MiB) + COW MERGE + UPDATE + DELETE + OPTIMIZE
                    with _open_spark(
                        catalog_alias=backend,
                        catalog=cat,
                        spill_dir=spill_dir,
                        max_memory_bytes=1 << 30,
                        cache_enabled=True,
                        cache_dir=prof_cache,
                    ) as sp_dml:
                        sp_dml.createDataFrame(merge_table).createOrReplaceTempView("sub_df")
                        t_merge_res = time.perf_counter()
                        sp_dml.sql(
                            f"""
                            MERGE INTO {tbl_mor} AS target
                            USING sub_df AS source
                            ON target.ticker_epoch = source.ticker_epoch
                            WHEN MATCHED THEN UPDATE SET *
                            WHEN NOT MATCHED THEN INSERT *
                            """
                        )
                        mor_merge_resident_ms = round((time.perf_counter() - t_merge_res) * 1000.0, 2)
                        res_after_merge = sp_dml.sql(query_sql).collect()[0]
                        assert res_after_merge.n == expected_merged_rows
                        assert res_after_merge.vol == expected_merged_vol
                        peak_rss = max(peak_rss, _tree_rss_bytes(os.getpid()))

                        # UPDATE + DELETE + OPTIMIZE on MOR table
                        t_upd = time.perf_counter()
                        sp_dml.sql(
                            f"UPDATE {tbl_mor} SET total_volume = total_volume + 1 WHERE contract_symbol = 'ESZ26'"
                        )
                        update_ms = round((time.perf_counter() - t_upd) * 1000.0, 2)

                        t_del = time.perf_counter()
                        sp_dml.sql(
                            f"DELETE FROM {tbl_mor} WHERE ticker_epoch = '{seed_table.column('ticker_epoch')[0].as_py()}'"
                        )
                        delete_ms = round((time.perf_counter() - t_del) * 1000.0, 2)

                        t_opt = time.perf_counter()
                        # Pass explicit limits for large 1M+ row compaction
                        mor_info = cat.inspect("scale.bars_mor")
                        cat.compact(
                            "scale.bars_mor",
                            expected_table_uuid=mor_info["uuid"],
                            expected_snapshot_id=mor_info["snapshot_id"],
                            expected_schema_id=mor_info["schema_id"],
                            commit_id=uuid4(),
                            small_file_bytes=256 << 20,
                            max_input_bytes=1 << 30,
                            max_rows=max(2_000_000, expected_merged_rows + 100),
                            max_decoded_bytes=1 << 30,
                            max_output_bytes=1 << 30,
                        )
                        optimize_ms = round((time.perf_counter() - t_opt) * 1000.0, 2)
                        assert sp_dml.sql(f"SELECT COUNT(*) AS n FROM {tbl_mor}").collect()[0].n == (
                            expected_merged_rows - 1
                        )

                        # COW MERGE on V3 table
                        cow_sub_n = max(10, cow_rows // 10)
                        cow_sub = pa.concat_tables(
                            [
                                _build_synthetic_bars(cow_sub_n, start_idx=0, scale_mult=1.25),
                                _build_synthetic_bars(cow_sub_n, start_idx=cow_rows, scale_mult=1.25),
                            ]
                        )
                        sp_dml.createDataFrame(cow_sub).createOrReplaceTempView("cow_sub")
                        t_cow = time.perf_counter()
                        sp_dml.sql(
                            f"""
                            MERGE INTO {tbl_cow} AS target
                            USING cow_sub AS source
                            ON target.ticker_epoch = source.ticker_epoch
                            WHEN MATCHED THEN UPDATE SET *
                            WHEN NOT MATCHED THEN INSERT *
                            """
                        )
                        cow_merge_ms = round((time.perf_counter() - t_cow) * 1000.0, 2)
                        assert sp_dml.sql(f"SELECT COUNT(*) AS n FROM {tbl_cow}").collect()[0].n == (
                            cow_rows + cow_sub_n
                        )

                    # Forced-spill MERGE under tight memory cap (64 MiB — smaller than 1M-row source index when rows>=200k,
                    # or tight 2 MiB when rows is tiny in smoke tests!)
                    tight_mem = (64 << 20) if rows >= 100_000 else (2 << 20)
                    tbl_spill = f"{backend}.scale.bars_spill"
                    with _open_spark(
                        catalog_alias=backend,
                        catalog=cat,
                        spill_dir=spill_dir,
                        max_memory_bytes=tight_mem,
                        cache_enabled=False,
                        cache_dir=None,
                    ) as sp_spill:
                        sp_spill.createDataFrame(seed_table).createOrReplaceTempView("spill_seed")
                        sp_spill.sql(
                            f"""
                            CREATE TABLE {tbl_spill}
                            USING iceberg
                            TBLPROPERTIES (
                                'format-version'='2',
                                'write.delete.mode'='merge-on-read',
                                'write.update.mode'='merge-on-read',
                                'write.merge.mode'='merge-on-read'
                            )
                            AS SELECT contract_symbol, ticker_epoch, event_date, open, high, low, close, total_volume
                            FROM spill_seed
                            """
                        )
                        sp_spill.createDataFrame(merge_table).createOrReplaceTempView("spill_src")
                        t_spill = time.perf_counter()
                        sp_spill.sql(
                            f"""
                            MERGE INTO {tbl_spill} AS target
                            USING spill_src AS source
                            ON target.ticker_epoch = source.ticker_epoch
                            WHEN MATCHED THEN UPDATE SET *
                            WHEN NOT MATCHED THEN INSERT *
                            """
                        )
                        mor_merge_spill_ms = round((time.perf_counter() - t_spill) * 1000.0, 2)
                        r_sp = sp_spill.sql(
                            f"SELECT COUNT(*) AS n, SUM(total_volume) AS vol FROM {tbl_spill}"
                        ).collect()[0]
                        assert r_sp.n == expected_merged_rows
                        assert r_sp.vol == expected_merged_vol
                        peak_rss = max(peak_rss, _tree_rss_bytes(os.getpid()))

                    interop_report: dict[str, Any] = {"status": "skipped", "reason": "--verify-interop not set"}
                    if verify_interop and backend == "glue":
                        meta_loc = state.glue_tables[("scale", "bars_spill")]["Parameters"]["metadata_location"]
                        interop_report = _try_duckdb_s3_interop(
                            base=base,
                            region=mod.REGION,
                            access_key=mod.LOOPBACK_ACCESS_KEY,
                            secret_key=mod.LOOPBACK_SECRET_KEY,
                            session_token=mod.LOOPBACK_SESSION_TOKEN,
                            metadata_location=meta_loc,
                            expected_rows=expected_merged_rows,
                            expected_vol_sum=expected_merged_vol,
                        )

                    def _ratio(candidate: list[float], control: list[float]) -> float | None:
                        control_med = statistics.median(control)
                        return round(statistics.median(candidate) / control_med, 3) if control_med else None

                    def _transfer(profile: dict[str, Any]) -> dict[str, int]:
                        return {
                            key: int(profile.get(key, 0))
                            for key in ("s3GetRequests", "s3HeadRequests", "s3FetchedBytes", "s3ObjectBytes")
                        }

                    backend_reports[backend] = {
                        "ctas_ms": ctas_ms,
                        # First query of a fresh session: includes worker start. Controls cold cached and warm disk.
                        "select_uncached_fresh_session": _summarize_ms(uncached_samples),
                        # Second query in the same uncached session: the control for the warm RAM cache.
                        "select_uncached_same_session": _summarize_ms(uncached_same_session_samples),
                        "select_cold_cached": _summarize_ms(cold_cached_samples),
                        "select_warm_ram": _summarize_ms(warm_ram_samples),
                        "select_warm_disk_fresh_session": _summarize_ms(warm_disk_samples),
                        "cold_cached_vs_uncached_fresh_ratio": _ratio(cold_cached_samples, uncached_samples),
                        "warm_disk_vs_uncached_fresh_ratio": _ratio(warm_disk_samples, uncached_samples),
                        "warm_ram_vs_uncached_same_session_ratio": _ratio(
                            warm_ram_samples, uncached_same_session_samples
                        ),
                        "profile_uncached": _transfer(p_uncached),
                        "profile_uncached_second": _transfer(p_uncached_second),
                        "profile_cold": {
                            **_transfer(p_cold),
                            "cacheMisses": int(p_cold.get("cacheMisses", 0)),
                            "cacheBytesFromS3": int(p_cold.get("cacheBytesFromS3", 0)),
                        },
                        "profile_warm_ram": {
                            "s3GetRequests": int(p_warm_ram.get("s3GetRequests", 0)),
                            "cacheRamHits": int(p_warm_ram.get("cacheRamHits", 0)),
                            "cacheBytesFromRam": int(p_warm_ram.get("cacheBytesFromRam", 0)),
                        },
                        "profile_warm_disk": {
                            "s3GetRequests": int(p_warm_disk.get("s3GetRequests", 0)),
                            "cacheDiskHits": int(p_warm_disk.get("cacheDiskHits", 0)),
                            "cacheBytesFromDisk": int(p_warm_disk.get("cacheBytesFromDisk", 0)),
                        },
                        "mor_merge_resident_ms": mor_merge_resident_ms,
                        "mor_merge_tight_cap_ms": mor_merge_spill_ms,
                        "tight_cap_bytes": tight_mem,
                        "cow_merge_v3_ms": cow_merge_ms,
                        "update_ms": update_ms,
                        "delete_ms": delete_ms,
                        "optimize_ms": optimize_ms,
                        "duckdb_s3_interop": interop_report,
                    }

                multipart_report: dict[str, Any] = {"status": "skipped", "reason": "multipart_part_mib == 0"}
                if multipart_part_mib > 0:
                    multipart_report = _run_real_multipart_check(
                        mod, base=base, state=state, scratch=scratch / "mp", part_mib=multipart_part_mib
                    )

                assert state.s3t_forbidden_s3_ops_rejected == 0
                return {
                    "status": "passed",
                    "qengine_version": importlib.metadata.version("qengine"),
                    "git_revision": _git_revision(),
                    "rows": rows,
                    "merge_source_rows": merge_table.num_rows,
                    "paired_runs": runs,
                    "input_generation_ms": gen_ms,
                    "peak_tree_rss_mib": round(peak_rss / (1 << 20), 2),
                    "s3t_forbidden_s3_ops_rejected": state.s3t_forbidden_s3_ops_rejected,
                    "backends": backend_reports,
                    "multipart_real_5mib": multipart_report,
                    "unmeasured_effects": [
                        "The S3 endpoint is an in-process loopback emulator; live AWS latency, throughput and "
                        "cache benefit are unmeasured.",
                        "Operator profiler measures allocations on the driving thread only; whole-process RSS is sampled separately via /proc.",
                    ],
                }
            finally:
                for k, v in old_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v
    finally:
        server.shutdown()
        server.server_close()


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Tier 3 offline 1M-row AWS S3 Tables/Glue scale, spill, >5 MiB multipart & paired cache benchmark."
    )
    parser.add_argument("--rows", type=int, default=1_000_000, help="Target table row count (default: 1,000,000).")
    parser.add_argument("--runs", type=int, default=3, help="Paired alternating cache/uncached runs (default: 3).")
    parser.add_argument(
        "--multipart-part-mib",
        type=int,
        default=5,
        help="Real multipart part size in MiB (default: 5; set 0 to skip multipart test).",
    )
    parser.add_argument(
        "--backends",
        default="s3tables,glue",
        help="Comma-separated backends to run (s3tables,glue).",
    )
    parser.add_argument(
        "--verify-interop",
        action="store_true",
        help="Also verify DuckDB S3 readback if duckdb + iceberg/httpfs extensions are installed.",
    )
    parser.add_argument("--output", type=Path, default=None, help="Optional JSON report path outside the repository.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    backends = tuple(b.strip() for b in args.backends.split(",") if b.strip())
    report = run_scale_and_cache_qualification(
        rows=args.rows,
        runs=args.runs,
        multipart_part_mib=args.multipart_part_mib,
        verify_interop=args.verify_interop,
        backends=backends,
    )
    text = json.dumps(report, indent=2)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
