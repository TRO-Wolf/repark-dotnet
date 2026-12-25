"""Verify necessary input filters against the original post-join predicate."""

from __future__ import annotations

from pathlib import Path

import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


def test_join_controls_reject_non_booleans() -> None:
    with pytest.raises(ValueError, match="join_predicate_pushdown"):
        Session(join_predicate_pushdown=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="batch_join_probe"):
        Session(batch_join_probe=1)  # type: ignore[arg-type]


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
def test_disjunction_retains_residual_across_duplicate_matches(tmp_path: Path, spill: bool, enabled: bool) -> None:
    with Session(
        spill_directory=tmp_path if spill else None,
        batch_size=2,
        join_predicate_pushdown=enabled,
    ) as s:
        left = s.createDataFrame({"k": [1, 1, 1, 1, 2, None], "qty": [2, 8, 40, None, 8, 2]})
        right = s.createDataFrame({"k": [1, 1, 1, 2, 2, None], "brand": ["A", "B", "B", "X", None, "A"]})
        qty, brand = F.col("qty"), F.col("brand")
        result = left.join(right, "k").filter(((qty < 5) & (brand == "A")) | ((qty == 8) & (brand == "B")))
        # Every retained key 1 row has two branch combinations. Only correlated
        # pairs may survive, and duplicate right rows must remain duplicates.
        assert result.orderBy("qty").collect() == [
            {"k": 1, "qty": 2, "brand": "A"},
            {"k": 1, "qty": 8, "brand": "B"},
            {"k": 1, "qty": 8, "brand": "B"},
        ]
        p = result.profile()
        assert p["preJoinFilterRows"] == (12 if enabled else 0)
        assert p["preJoinFilterRejectedRows"] == (4 if enabled else 0)
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_partial_or_and_mixed_not_cannot_eliminate_candidates() -> None:
    with Session() as s:
        left = s.createDataFrame({"k": [1, 2, 3, 4], "a": [1, -1, None, -1]})
        right = s.createDataFrame({"k": [1, 2, 3, 4], "b": [-1, 1, 1, None]})
        a, b = F.col("a"), F.col("b")
        joined = left.join(right, "k")
        for predicate in ((a > 0) | (b > 0), ~((a <= 0) & (b <= 0))):
            q = joined.filter(predicate)
            assert [row["k"] for row in q.orderBy("k").collect()] == [1, 2, 3]
            assert q.profile()["preJoinFilterRows"] == 0


def test_only_guaranteed_conjunct_is_derived() -> None:
    with Session() as s:
        left = s.createDataFrame({"k": [1, 2, 3], "a": [0, 1, 2]})
        right = s.createDataFrame({"k": [1, 2, 3], "b": [3, 2, 1]})
        a, b = F.col("a"), F.col("b")
        q = left.join(right, "k").filter((a > 0) & ((b == 2) | (a == 2)))
        assert q.count() == 2
        p = q.profile()
        assert p["preJoinFilterRows"] == 3 and p["preJoinFilterRejectedRows"] == 1


def test_outer_join_and_checked_arithmetic_keep_original_evaluation() -> None:
    with Session() as s:
        left = s.createDataFrame({"k": [1, 2], "a": [2**63 - 1, 0]})
        right = s.createDataFrame({"k": [1], "b": [0]})
        assert left.join(right, "k", "left").filter(F.col("b") == 1).profile()["preJoinFilterRows"] == 0
        checked = (F.col("a") + 1) > 0
        reject = F.col("b") == 1
        joined = left.join(right, "k")
        with pytest.raises(QueryError):
            joined.filter(checked & reject).collect()
        safe = joined.filter(reject & checked)
        assert safe.collect() == [] and safe.profile()["preJoinFilterRows"] == 0


@pytest.mark.parametrize("enabled", [False, True])
def test_probe_control_and_dense_integer_results(enabled: bool) -> None:
    with Session(join_strategy="build_right", batch_join_probe=enabled) as s:
        left = s.createDataFrame({"k": [None, -100, *range(4096)]})
        right = s.createDataFrame({"k": range(2048), "value": range(2048)})
        result = left.join(right, "k")
        assert result.orderBy("k").toArrow()["value"].to_pylist() == list(range(2048))
        p = result.profile()
        assert p["batchJoinProbeRows"] == (4098 if enabled else 0)
        assert p["currentMemoryBytes"] == 0
