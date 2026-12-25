"""Costed inner join chains, ordered output fields and spill-time filtering."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize("reorder", [False, True])
def test_costed_chain_preserves_schema_and_multiplicity(tmp_path: Path, spill: bool, reorder: bool) -> None:
    with Session(
        batch_size=3,
        max_state_rows=9 if spill else 1000,
        spill_directory=tmp_path if spill else None,
        reorder_joins=reorder,
    ) as s:
        fact = s.createDataFrame({"id": [0, 1, None, 2, 3, 0], "region": [5, 5, 5, None, 6, 5]})
        prices = s.createDataFrame({"id": [*range(80), 1], "price": [*range(80), 20]})
        regions = s.createDataFrame({"region": [5, 5, None], "name": ["a", "b", "other"]})
        query = fact.join(prices, "id").join(regions, "region")
        table = query.toArrow()
        assert table.column_names == ["id", "region", "price", "name"]
        assert sorted((r["id"], r["price"], r["name"]) for r in table.to_pylist()) == sorted(
            (key, amount, name) for key, amount in ((0, 0), (0, 0), (1, 1), (1, 20)) for name in ("a", "b")
        )
        profile = query.profile()
        (order,) = profile["joinOrders"]
        assert order["reason"] == ("lower-build-cost" if reorder else "preserve-order")
        assert [step["input"] for step in order["steps"]] == ([2, 1] if reorder else [1, 2])
        assert [step["outputRows"] for step in order["steps"]] == ([8, 8] if reorder else [6, 8])
        assert order["steps"][0]["outputRowsUpperBound"] == 6 * (3 if reorder else 81)
        assert ("[2,1]" if reorder else "[1,2]") in query.explain()
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        if reorder and not spill:
            decision = next(d for d in profile["joinDecisions"] if d["keys"] == ["id"])
            assert decision["left"]["source"] == "inner-join"
            assert not decision["left"]["exactRows"]
    assert not list(tmp_path.iterdir())


def test_join_order_tracks_key_dependencies_and_fresh_parquet_stats(tmp_path: Path) -> None:
    path = tmp_path / "catalog.parquet"
    pq.write_table(pa.table({"id": range(400), "item": range(400)}), path)
    with Session() as s:
        s.createDataFrame({"id": [0], "code": [2]}).createOrReplaceTempView("facts")
        s.read.parquet(path).createOrReplaceTempView("catalog")
        s.createDataFrame({"code": range(32), "country": range(32)}).createOrReplaceTempView("codes")
        s.createDataFrame({"country": [2], "code": [2], "tax": [99]}).createOrReplaceTempView("taxes")
        query = s.sql(
            "SELECT * FROM facts JOIN catalog USING (id) JOIN codes USING (code) JOIN taxes USING (country, code)"
        )
        assert "[2,3,1]" in query.explain()
        assert query.collect() == [{"id": 0, "code": 2, "item": 0, "country": 2, "tax": 99}]
        pq.write_table(pa.table({"id": [0], "item": [15]}), path)
        assert "[1,2,3]" in query.explain()
        assert query.collect()[0]["item"] == 15


def test_chain_barriers_unknown_inputs_limits_and_validation() -> None:
    with Session() as s:
        a = s.createDataFrame({"id": [1], "k": [2]})
        b = s.createDataFrame({"id": range(50)})
        c = s.createDataFrame({"k": [2]})
        assert "reason=unknown-input" in a.join(b.withColumn("v", F.col("id") + 1), "id").join(c, "k").explain()
        assert a.join(b, "id", "left").join(c, "k").profile()["joinOrders"] == []
        assert a.join(b, "id").limit(1).join(c, "k").profile()["joinOrders"] == []
        with pytest.raises(QueryError, match="Unknown column"):
            a.join(s.createDataFrame({"missing": [0]}), "missing").join(
                s.createDataFrame({"k": [2], "missing": [0]}), "k"
            ).explain()
    with Session(max_state_rows=3) as s:
        left = s.createDataFrame({"id": [1], "k": [2]})
        large = s.createDataFrame({"id": range(100)})
        small = s.createDataFrame({"k": [2]})
        q = left.join(large, "id").join(small, "k")
        assert "reason=build-row-limit" in q.explain()
        assert q.collect() == [{"id": 1, "k": 2}]


@pytest.mark.parametrize("enabled", [True, False])
def test_sparse_probe_filter_and_opt_out(tmp_path: Path, enabled: bool) -> None:
    with Session(max_state_rows=13, spill_directory=tmp_path, runtime_join_filters=enabled) as s:
        left = s.createDataFrame({"key": range(2500)})
        right = s.createDataFrame({"key": range(0, 100, 2)})
        joined = left.join(right, "key")
        assert sorted(row["key"] for row in joined.collect()) == list(range(0, 100, 2))
        stats = joined.profile()
        assert stats["joinFilterProbeRows"] == (2500 if enabled else 0)
        assert (stats["joinFilterRejectedRows"] > 2200) if enabled else stats["joinFilterRejectedRows"] == 0
        assert (stats["joinFilterBytes"] > 0) == enabled
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_join_switches_require_booleans() -> None:
    with pytest.raises(ValueError, match="reorder_joins"):
        Session(reorder_joins=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="runtime_join_filters"):
        Session(runtime_join_filters="yes")  # type: ignore[arg-type]


def test_subset_bounds_and_incomplete_profile_counts() -> None:
    with Session(batch_size=2, join_strategy="auto") as s:
        a = s.createDataFrame({"id": range(7), "region": range(7)})
        b = s.createDataFrame({"id": range(50)})
        c = s.createDataFrame({"region": range(4)})
        for subset, source, bound, exact in (
            (a.limit(3), "limit", 3, True),
            (a.distinct(), "distinct", 7, False),
            (a.join(c, "region", "left_semi"), "left-semi", 7, False),
            (a.join(c, "region", "left_anti"), "left-anti", 7, False),
        ):
            (choice,) = subset.join(b, "id").profile()["joinDecisions"]
            assert choice["left"]["source"] == source
            assert choice["left"]["rows"] == bound
            assert choice["left"]["exactRows"] == exact
        (order,) = a.join(b, "id").join(c, "region").limit(1).profile()["joinOrders"]
        assert order["steps"][-1]["outputRows"] is None


@pytest.mark.parametrize(
    "filtered,spill,limit,first",
    [(False, False, 128, 2), (True, False, 128, 1), (False, True, 128, 2), (True, True, 128, 1), (True, True, 127, 2)],
)
def test_filtered_key_only_parquet_join_can_reduce_probe_work(
    tmp_path: Path, filtered: bool, spill: bool, limit: int, first: int
) -> None:
    path = tmp_path / "dim.parquet"
    pq.write_table(pa.table({"key": list(range(127)) + [0], "flag": list(range(127)) + [0]}), path)
    fact_path = tmp_path / "fact.parquet"
    pq.write_table(pa.table({"key": [i % 128 for i in range(4096)], "other": [0] * 4096}), fact_path)
    payload_path = tmp_path / "payload.parquet"
    pq.write_table(pa.table({"other": [0], "label": ["v"]}), payload_path)
    with Session(spill_directory=tmp_path if spill else None, max_state_rows=limit) as session:
        dim = session.read.parquet(path)
        if filtered:
            dim = dim.filter(F.col("flag") == 0)
        query = (
            session.read.parquet(fact_path)
            .join(dim.select("key"), "key")
            .join(session.read.parquet(payload_path), "other")
        )
        steps = query.profile()["joinOrders"][0]["steps"]
        assert steps[0]["input"] == first
        assert steps[0]["preservedFilteredKeys"] is (first == 1)
        # A later filtered join can reject non-matches early, but only
        # the join itself emits the second copy of each matching key.
        if filtered:
            assert steps[0]["outputRows"] == (64 if first == 1 else 32)
            assert steps[1]["outputRows"] == 64
            assert query.collect() == [{"key": 0, "other": 0, "label": "v"}] * 64
        else:
            assert steps[0]["outputRows"] == 4096
