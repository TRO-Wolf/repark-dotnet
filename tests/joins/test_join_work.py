"""Resident join ordering and borrowed runtime indexes reduce intermediate work."""

from pathlib import Path

import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


@pytest.mark.parametrize("reorder", [False, True])
def test_resident_costed_prefix_stays_before_unknown_suffix(reorder: bool) -> None:
    with Session(reorder_joins=reorder, runtime_join_filters=False, join_strategy="build_right") as s:
        fact = s.createDataFrame({"id": range(20), "region": [0] * 20})
        large = s.createDataFrame({"id": range(100), "payload": range(100)})
        small = s.createDataFrame({"region": [0]})
        unknown = s.createDataFrame({"id": range(20)}).withColumn("derived", F.col("id") + 1)
        query = fact.join(large, "id").join(small, "region").join(unknown, "id")
        assert len(query.collect()) == 20
        order = query.profile()["joinOrders"][0]
        assert [step["input"] for step in order["steps"]] == ([2, 1, 3] if reorder else [1, 2, 3])
        assert order["reason"] == ("costed-prefix" if reorder else "preserve-order")


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("spill", [False, True])
def test_chain_index_filters_resident_producer(tmp_path: Path, enabled: bool, spill: bool) -> None:
    with Session(
        runtime_join_filters=enabled,
        reorder_joins=False,
        join_strategy="build_right",
        spill_directory=tmp_path if spill else None,
        batch_size=3,
    ) as s:
        fact = s.createDataFrame({"id": [*range(20), 0, None]})
        bridge = s.createDataFrame({"id": range(20), "region": [i % 4 for i in range(20)]})
        regions = s.createDataFrame({"region": [1, 1, None], "tag": ["a", "b", "null"]})
        query = fact.join(bridge, "id").join(regions, "region")
        assert sorted((r["id"], r["tag"]) for r in query.collect()) == [
            (i, tag) for i in range(1, 20, 4) for tag in ("a", "b")
        ]
        profile = query.profile()
        assert profile["joinChainFilterRows"] == (20 if enabled else 0)
        assert profile["joinChainFilterRejectedRows"] == (15 if enabled else 0)
        assert profile["joinOrders"][0]["steps"][0]["outputRows"] == (5 if enabled else 21)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("enabled", [False, True])
def test_last_selective_index_can_filter_base_input(enabled: bool) -> None:
    with Session(runtime_join_filters=enabled, reorder_joins=False, join_strategy="build_right", batch_size=3) as s:
        fact = s.createDataFrame({"id": list(range(20)) + [None], "region": [0] * 21})
        regions = s.createDataFrame({"region": [0, 0], "label": ["a", "b"]})
        selected = (
            s.createDataFrame({"id": [0, 0, 5, None], "flag": [1, 1, 1, 1]}).filter(F.col("flag") == 1).select("id")
        )
        query = fact.join(regions, "region").join(selected, "id")
        assert sorted((r["id"], r["label"]) for r in query.collect()) == [
            (0, "a"),
            (0, "a"),
            (0, "b"),
            (0, "b"),
            (5, "a"),
            (5, "b"),
        ]
        profile = query.profile()
        assert profile["joinChainFilterRows"] == (21 if enabled else 0)
        assert profile["joinChainFilterRejectedRows"] == (19 if enabled else 0)
        steps = profile["joinOrders"][0]["steps"]
        assert steps[0]["outputRows"] == (4 if enabled else 42)
        assert steps[1]["canFilterInput"] == (0 if enabled else None)
        assert profile["currentMemoryBytes"] == 0


@pytest.mark.parametrize("span", [3, 31, 2**64 - 1])
@pytest.mark.parametrize("batch_probe", [False, True])
def test_chain_membership_edges_and_duplicate_matches(span: int, batch_probe: bool) -> None:
    low = -(2**63)
    high = low + span
    with Session(batch_join_probe=batch_probe, reorder_joins=False, join_strategy="build_right", batch_size=2) as s:
        fact = s.createDataFrame({"id": range(6)})
        bridge = s.createDataFrame({"id": range(6), "key": [low, None, low + 1, high, 2**63 - 2, low]})
        dimension = s.createDataFrame({"key": [high, low, low], "value": [0, 1, 2]})
        query = fact.join(bridge, "id").join(dimension, "key")
        assert sorted((r["id"], r["value"]) for r in query.collect()) == [(0, 1), (0, 2), (3, 0), (5, 1), (5, 2)]
        profile = query.profile()
        assert profile["joinChainFilterRows"] == 6
        assert profile["joinChainFilterRejectedRows"] == 3
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


@pytest.mark.parametrize("reorder", [False, True])
def test_subset_probe_keeps_small_left_build(reorder: bool) -> None:
    with Session(reorder_joins=reorder, runtime_join_filters=False, batch_size=16) as s:
        orders = s.createDataFrame({"id": range(100), "customer": [i % 10 for i in range(100)]})
        chosen = s.createDataFrame({"id": [1]})
        lines = s.createDataFrame({"id": [i % 100 for i in range(1000)], "quantity": range(1000)})
        customers = s.createDataFrame({"customer": range(10), "name": ["c"] * 10})
        query = orders.join(chosen, "id", "left_semi").join(lines, "id").join(customers, "customer")
        assert len(query.collect()) == 10
        profile = query.profile()
        steps = profile["joinOrders"][0]["steps"]
        assert [step["input"] for step in steps] == [1, 2]
        assert steps[0]["preservedSubsetProbe"] is reorder
        decision = next(d for d in profile["joinDecisions"] if d["keys"] == ["id"])
        assert decision["buildSide"] == "left" and decision["buildRows"] == 1
        assert profile["currentMemoryBytes"] == 0


def test_costed_prefix_does_not_bypass_resident_row_limit() -> None:
    with Session(max_state_rows=3, join_strategy="build_right") as s:
        fact = s.createDataFrame({"id": [1], "region": [0]})
        large = s.createDataFrame({"id": range(20)})
        small = s.createDataFrame({"region": [0]})
        unknown = s.createDataFrame({"id": [1]}).withColumn("value", F.col("id") + 1)
        query = fact.join(large, "id").join(small, "region").join(unknown, "id")
        with pytest.raises(QueryError) as error:
            query.collect()
        assert error.value.code == "resource_limit"
