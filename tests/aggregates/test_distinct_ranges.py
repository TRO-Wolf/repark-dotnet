"""Range decisions must be sound for every page, including hidden columns and equal edges."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F

PAIR_COUNT = "SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT v, k FROM t) AS pairs GROUP BY k"


@pytest.mark.parametrize("readers", [1, 3])
@pytest.mark.parametrize("ranges,direct", [(True, True), (True, False), (False, True), (False, False)])
def test_disjoint_key_ranges_survive_filters_aliases_and_physical_reordering(
    tmp_path: Path, readers: int, ranges: bool, direct: bool
) -> None:
    path = tmp_path / "pairs.parquet"
    # Each row group is internally unordered. A filtered-out group separates
    # the two surviving ranges, and two predicate fields disappear in turn.
    items = [
        (group * 20 + 8 - i % 9, None if i % 4 == 1 else i % 7, group % 3, i % 5)
        for group in range(9)
        for i in range(63)
    ]
    pq.write_table(
        pa.table(
            {
                "unused": ["skip"] * len(items),
                "f1": [x[2] for x in items],
                "v": pa.array([x[1] for x in items], pa.int32()),
                "f2": [x[3] for x in items],
                "raw": [x[0] for x in items],
            }
        ),
        path,
        row_group_size=63,
    )
    matched = [(k, v) for k, v, f1, f2 in items if f1 > 0 and f2 < 4]
    expected = Counter(k for k, _ in set(matched))
    with Session(
        spill_directory=tmp_path,
        batch_size=19,
        parquet_parallelism=readers,
        range_distinct_count=ranges,
        direct_pair_reduction=direct,
    ) as s:
        t = s.read.parquet(path).filter(F.col("f1") > 0).filter(F.col("f2") < 4)
        t.createOrReplaceTempView("t")
        q = s.sql(PAIR_COUNT.replace("v, k FROM", "v, raw AS k FROM"))
        assert q.collect() == [{"k": k, "n": expected[k]} for k in sorted(expected)]
        p = q.profile()
        assert p["distinctCountInputRows"] == p["typedDistinctCountRows"] == len(matched)
        assert p["distinctCountUniqueRows"] == len(set(matched))
        assert p["directPairReductionRows"] == (len(matched) if direct else 0)
        assert (p["rangeDistinctSegments"] >= 2) is ranges
        assert p["rangeDistinctRows"] == (len(matched) if ranges else 0)
        assert p["parquetRowGroupsRead"] + p["parquetRowGroupsSkipped"] == 9
        assert p["parquetColumnChunksRead"] == 4 * p["parquetRowGroupsRead"]
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize(
    "keys,stats",
    [
        ([0, 1, 2, 3, -3, 0], True),  # A late group invalidates an apparent early split.
        ([0, 1, 1, 2, 2, 3], True),  # Equal edges are one group for COUNT.
        ([None, 1, 2, 3, None, 4], True),
        ([0, 1, 2, 3, 4, 5], False),
    ],
)
def test_crossing_or_unproven_bounds_keep_one_sort(tmp_path: Path, keys: list[int | None], stats: bool) -> None:
    path = tmp_path / "input.parquet"
    values = [None, 3, 3, 5, None, None]
    pq.write_table(pa.table({"k": keys, "v": values}), path, row_group_size=2, write_statistics=stats)
    expected = Counter(k for k, _ in set(zip(keys, values, strict=True)))
    with Session(batch_size=1, spill_directory=tmp_path, parquet_parallelism=2) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        q = s.sql(PAIR_COUNT)
        rows = q.collect()
        assert len(rows) == len(expected)
        assert {row["k"]: row["n"] for row in rows} == expected
        p = q.profile()
        assert p["rangeDistinctSegments"] == p["rangeDistinctRows"] == 0
        assert p["distinctCountInputRows"] == len(keys)


def test_late_cast_errors_remain_visible_below_a_limit(tmp_path: Path) -> None:
    path = tmp_path / "late.parquet"
    pq.write_table(pa.table({"k": range(512), "v": range(512), "s": ["1"] * 511 + ["bad"]}), path, row_group_size=32)
    with Session(batch_size=4, spill_directory=tmp_path) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        for sql in (
            PAIR_COUNT.replace("FROM t", "FROM t WHERE CAST(s AS INT) > 0"),
            PAIR_COUNT.replace("DISTINCT v,", "DISTINCT CAST(s AS INT) AS v,"),
        ):
            with pytest.raises(QueryError):
                s.sql(sql).limit(1).collect()
        assert s.sql(PAIR_COUNT).limit(1).collect() == [{"k": 0, "n": 1}]
    assert list(tmp_path.iterdir()) == [path]


def test_range_and_reduction_switches_require_booleans() -> None:
    for option in ("range_distinct_count", "direct_pair_reduction", "unique_join_bounds"):
        with pytest.raises(ValueError, match=option):
            Session(**{option: 1})  # type: ignore[arg-type]


@pytest.mark.parametrize("readers", [1, 2])
def test_parent_sort_can_exceed_the_row_limit_while_individual_ranges_fit(tmp_path: Path, readers: int) -> None:
    path = tmp_path / "grouped.parquet"
    # Every key occurs in two adjacent groups. The only legal gap is between
    # rows 512 and 513, even though the file has four separate row groups.
    keys = [0] * 512 + [1] * 512
    values = [i % 11 if i % 5 else None for i in range(1024)]
    pq.write_table(pa.table({"k": keys, "v": values}), path, row_group_size=256)
    for enabled in (False, True):
        with Session(
            spill_directory=tmp_path,
            max_state_rows=512,
            max_spill_bytes=1,
            batch_size=41,
            parquet_parallelism=readers,
            range_distinct_count=enabled,
        ) as s:
            s.read.parquet(path).createOrReplaceTempView("t")
            q = s.sql(PAIR_COUNT)
            if not enabled:
                with pytest.raises(QueryError, match="maxSpillBytes"):
                    q.collect()
                continue
            assert q.collect() == [{"k": 0, "n": 12}, {"k": 1, "n": 12}]
            p = q.profile()
            assert p["rangeDistinctSegments"] == 2
            assert p["directPairReductionRows"] == p["rangeDistinctRows"] == len(keys)
            assert p["spillBytesWritten"] == p["currentMemoryBytes"] == 0
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("disordered", [False, True])
def test_clustered_counts_validate_the_final_batch(tmp_path: Path, enabled: bool, disordered: bool) -> None:
    pairs: list[tuple[int | None, int | None]] = [(None, None), (None, None)]
    pairs.extend((i // 5, i % 3 if i % 4 else None) for i in range(263))
    if disordered:
        pairs.append((0, 7))
    counts = Counter(k for k, _ in set(pairs))
    with Session(spill_directory=tmp_path, batch_size=7, clustered_distinct_count=enabled) as s:
        s.createDataFrame({"k": [k for k, _ in pairs], "v": [v for _, v in pairs]}).createOrReplaceTempView("t")
        query = s.sql(PAIR_COUNT)
        rows = query.collect()
        assert len(rows) == len(counts)
        assert {row["k"]: row["n"] for row in rows} == counts
        p = query.profile()
        assert p["clusteredDistinctCountRows"] == (len(pairs) if enabled and not disordered else 0)
        assert p["distinctCountUniqueRows"] == len(set(pairs))
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
