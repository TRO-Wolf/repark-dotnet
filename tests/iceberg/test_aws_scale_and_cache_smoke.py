"""Fast CI smoke check for Tier 3 offline AWS scale, spill & paired cache benchmark script."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType


def _load_scale_module() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "scripts/iceberg/qualify_aws_scale_and_cache.py"
    spec = importlib.util.spec_from_file_location("qualify_aws_scale_and_cache_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_aws_scale_and_cache_runner_smoke() -> None:
    """Exercise paired uncached vs cached benchmark, tight-cap MERGE, DML & OPTIMIZE at small scale."""
    mod = _load_scale_module()
    report = mod.run_scale_and_cache_qualification(
        rows=1500,
        runs=2,
        multipart_part_mib=0,
        verify_interop=False,
        backends=("s3tables", "glue"),
    )
    assert report["status"] == "passed"
    assert report["s3t_forbidden_s3_ops_rejected"] == 0
    for backend in ("s3tables", "glue"):
        entry = report["backends"][backend]
        assert entry["profile_uncached"]["s3GetRequests"] > 0
        for key in (
            "select_uncached_fresh_session",
            "select_uncached_same_session",
            "select_cold_cached",
            "select_warm_ram",
            "select_warm_disk_fresh_session",
        ):
            assert len(entry[key]["samples_ms"]) == 2
        assert entry["warm_ram_vs_uncached_same_session_ratio"] is not None
        assert entry["profile_cold"]["s3GetRequests"] > 0
        assert entry["profile_warm_ram"]["s3GetRequests"] == 0
        assert entry["profile_warm_ram"]["cacheRamHits"] > 0
        assert entry["profile_warm_disk"]["s3GetRequests"] == 0
        assert entry["profile_warm_disk"]["cacheDiskHits"] > 0
        assert entry["mor_merge_resident_ms"] > 0
        assert entry["mor_merge_tight_cap_ms"] > 0
        assert entry["optimize_ms"] > 0
