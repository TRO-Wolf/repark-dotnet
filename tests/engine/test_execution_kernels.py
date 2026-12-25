"""Execution paths shared by the Python DataFrame API and SQL."""

from __future__ import annotations

from collections import Counter
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("limit", [3, 1000])
def test_filter_earlier_dimension_only_with_a_complete_resident_index(
    tmp_path: Path, enabled: bool, limit: int
) -> None:
    with Session(spill_directory=tmp_path, max_state_rows=limit, batch_size=5, runtime_join_filters=enabled) as s:
        facts = s.createDataFrame({"id": [*range(50)] * 2})
        suppliers = s.createDataFrame({"id": [*range(50), 4], "region": [*range(49), None, 4]})
        regions = s.createDataFrame({"region": [4, 4, 7, 8, None], "tax": [1, 2, 3, 4, 5]})
        result = facts.join(suppliers, "id").join(regions, "region")
        expected = Counter({(4, 1): 4, (4, 2): 4, (7, 3): 2, (8, 4): 2})
        for _ in range(2):
            assert Counter((r["id"], r["tax"]) for r in result.collect()) == expected
        profile = result.profile()
        assert ("canFilterInput=1" in result.explain()) == enabled
        assert profile["joinOrders"][0]["steps"][1]["canFilterInput"] == (1 if enabled else None)
        active = enabled and limit == 1000
        assert profile["joinChainFilterRows"] == (51 if active else 0)
        assert profile["joinChainFilterRejectedRows"] == (47 if active else 0)
        assert profile["joinOrders"][0]["steps"][0]["outputRows"] == (8 if active else 102)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("reorder", [True, False])
def test_known_prefix_preserves_uncosted_suffix_and_logical_schema(tmp_path: Path, reorder: bool) -> None:
    with Session(spill_directory=tmp_path, reorder_joins=reorder) as s:
        base = s.createDataFrame({"id": range(80), "region": [1] * 80})
        costs = s.createDataFrame({"id": range(400), "amount": range(400)})
        regions = s.createDataFrame({"region": [1], "r": [10]})
        unknown = s.createDataFrame({"id": [2, 4, 4]}).withColumn("n", F.col("id") + 1)
        query = base.join(costs, "id").join(regions, "region").join(unknown, "id")
        (order,) = query.profile()["joinOrders"]
        assert order["reason"] == ("costed-prefix" if reorder else "preserve-order")
        assert [step["input"] for step in order["steps"]] == ([2, 1, 3] if reorder else [1, 2, 3])
        table = query.toArrow()
        assert table.column_names == ["id", "region", "amount", "r", "n"]
        assert sorted(table["n"].to_pylist()) == [3, 5, 5]


@pytest.mark.parametrize("enabled", [True, False])
def test_decimal_and_string_paths_are_independent_of_results(tmp_path: Path, enabled: bool) -> None:
    table = pa.table(
        {
            "a": ["a", "b", "a", None] * 80,
            "b": ["S", "T", "S", "T"] * 80,
            "price": pa.array([Decimal("12.50"), None, Decimal("1.50"), Decimal("5.00")] * 80, pa.decimal128(15, 2)),
            "discount": pa.array([Decimal("0.10")] * 320, pa.decimal128(15, 2)),
        }
    )
    with Session(spill_directory=tmp_path, compact_string_groups=enabled, batch_decimal_expressions=enabled) as s:
        s.createDataFrame(table).createOrReplaceTempView("sales")
        q = s.sql("SELECT a,b,SUM(price * (1 - discount)) AS net FROM sales GROUP BY a,b")
        assert {(r["a"], r["b"]): r["net"] for r in q.collect()} == {
            ("a", "S"): Decimal("1008"),
            ("b", "T"): None,
            (None, "T"): Decimal("360"),
        }
        p = q.profile()
        assert p["batchDecimalRows"] == (320 if enabled else 0)
        assert (p["compactStringGroupHits"] > 0) == enabled
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
def test_distinct_pair_multilevel_merge_keeps_nulls_extremes_and_duplicate_tuples(
    tmp_path: Path, reverse: bool, enabled: bool
) -> None:
    # More than 64 full runs exercises a second consolidation level and a partial tail.
    pairs = [(None if i % 9 == 0 else (i % 13) - 6, [None, -(2**63), 0, 2**63 - 1, i % 97][i % 5]) for i in range(4609)]
    table = pa.table(
        {"k": pa.array([x for x, _ in pairs], pa.int32()), "v": pa.array([y for _, y in pairs], pa.int64())}
    )
    group = "v" if reverse else "k"
    expected = Counter(pair[int(reverse)] for pair in set(pairs))
    with Session(spill_directory=tmp_path, max_state_rows=64, batch_size=31, fuse_distinct_count=enabled) as s:
        s.createDataFrame(table).createOrReplaceTempView("t")
        query = s.sql(f"SELECT {group}, COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS pairs GROUP BY {group}")
        assert ("fused distinct count" in query.explain()) == enabled
        actual = query.collect()
        assert len(actual) == len(expected)
        assert {r[group]: r["n"] for r in actual} == expected
        p = query.profile()
        assert p["integerPairSortRows"] == (len(pairs) if enabled else 0)
        assert p["distinctCountUniqueRows"] == (len(set(pairs)) if enabled else 0)
        assert p["spillRuns"] > 64 and p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_pair_sort_respects_disk_quota_and_releases_failed_attempt(tmp_path: Path) -> None:
    with Session(max_state_rows=64, max_spill_bytes=512, spill_directory=tmp_path) as s:
        s.createDataFrame({"k": range(1024), "v": range(1024)}).createOrReplaceTempView("t")
        q = s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k")
        with pytest.raises(QueryError, match="maxSpillBytes"):
            q.collect()
        assert s.createDataFrame({"v": [42]}).collect() == [{"v": 42}]
    assert not list(tmp_path.iterdir())


def test_kernel_controls_require_booleans() -> None:
    with pytest.raises(ValueError, match="fuse_distinct_count"):
        Session(fuse_distinct_count=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="compact_string_groups"):
        Session(compact_string_groups="no")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="batch_decimal_expressions"):
        Session(batch_decimal_expressions=0)  # type: ignore[arg-type]
