"""Admission decisions affect only the amount of decoded data retained."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session

ROWS = 131_072
GROUP = 8192


@pytest.mark.parametrize("adaptive,passes,reused", [(True, 2, 0), (False, 2, 4), (True, 3, 8)])
def test_replay_credit_and_rollback(tmp_path: Path, adaptive: bool, passes: int, reused: int) -> None:
    path = tmp_path / "events.parquet"
    pq.write_table(pa.table({"k": range(ROWS)}), path, row_group_size=GROUP)
    with Session(adaptive_parquet_pages=adaptive, max_state_rows=4 * GROUP) as s:
        part = s.read.parquet(path)
        query = part.unionAll(part)
        if passes == 3:
            query = query.unionAll(part)
        assert query.toArrow().column(0).to_pylist() == list(range(ROWS)) * passes
        p = query.profile()
        assert p["parquetPageCacheBypasses"] == int(reused == 0)
        assert p["parquetPageReuseGroups"] == reused
        assert p["parquetRowGroupsRead"] + reused == passes * (ROWS // GROUP)
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


@pytest.mark.parametrize("adaptive,step,groups", [(True, 1, 0), (False, 1, 4), (True, 4, 16)])
def test_filtered_coverage_retains_the_exact_mask(tmp_path: Path, adaptive: bool, step: int, groups: int) -> None:
    path = tmp_path / "filtered.parquet"
    pq.write_table(
        pa.table({"v": range(ROWS), "x": [i % step for i in range(ROWS)]}),
        path,
        row_group_size=GROUP,
        write_statistics=False,
    )
    with Session(adaptive_parquet_pages=adaptive, max_state_rows=4 * GROUP, parquet_parallelism=3) as s:
        df = s.read.parquet(path)
        part = df.filter(df["x"] == 0).select("v")
        query = part.unionAll(part)
        assert query.toArrow().column(0).to_pylist() == list(range(0, ROWS, step)) * 2
        p = query.profile()
        assert p["parquetPageCacheBypasses"] == int(groups == 0)
        assert p["parquetPageReuseGroups"] == groups
        assert p["parquetFilterReuseRows"] == ROWS
        assert p["parquetColumnChunksRead"] == 3 * (ROWS // GROUP) - groups
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


def test_admission_uses_byte_limit_and_resets_between_actions(tmp_path: Path) -> None:
    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"k": range(ROWS)}), path, row_group_size=GROUP)
    with Session(max_memory_bytes=2**20, reuse_worker=True) as s:
        part = s.read.parquet(path)
        query = part.unionAll(part)
        assert query.profile()["parquetPageCacheBypasses"] == 1
        pq.write_table(pa.table({"k": range(GROUP)}), path, row_group_size=GROUP)
        p = query.profile()
        assert p["parquetPageCacheBypasses"] == 0 and p["parquetPageReuseRows"] == GROUP
        assert query.toArrow().column(0).to_pylist() == list(range(GROUP)) * 2


@pytest.mark.parametrize("option", ["adaptive_parquet_pages", "clustered_distinct_count"])
def test_adaptive_controls_validate_booleans(option: str) -> None:
    with pytest.raises(ValueError, match=option):
        Session(**{option: 1})  # type: ignore[arg-type]
