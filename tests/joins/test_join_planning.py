"""Physical join selection, limits and diagnostics through the packaged Python client."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


@pytest.mark.parametrize("strategy", ["left", "", None, 1])
def test_strategy_validation(strategy: object) -> None:
    with pytest.raises(ValueError, match="join_strategy"):
        Session(join_strategy=strategy)  # type: ignore[arg-type]


@pytest.mark.parametrize("strategy", ["auto", "build_right"])
def test_staged_build_choice_and_execution_counters(strategy: str) -> None:
    with Session(join_strategy=strategy, batch_size=3) as s:
        batches = pa.table({"id": [1, 1, 2, None], "tag": ["a", "b", "c", "d"]}).to_reader(max_chunksize=2)
        small = s.createDataFrame(batches).select(F.col("id").alias("k"), "tag")
        large = s.createDataFrame({"k": range(120), "value": range(120)})
        query = small.join(large, "k")
        expected = "left" if strategy == "auto" else "right"
        assert f"build={expected}" in query.explain()
        assert query.orderBy("tag").collect() == [
            {"k": 1, "tag": "a", "value": 1},
            {"k": 1, "tag": "b", "value": 1},
            {"k": 2, "tag": "c", "value": 2},
        ]
        profile = query.profile()
        (decision,) = profile["joinDecisions"]
        assert decision["buildSide"] == expected and decision["keys"] == ["k"]
        assert decision["buildRows"] == (4 if expected == "left" else 120)
        assert decision["distinctKeys"] == (2 if expected == "left" else 120)
        assert 0 < decision["buildStateBytes"] <= profile["peakMemoryBytes"]
        assert profile["currentMemoryBytes"] == 0 and profile["arrowRowsRead"] == 124
        if strategy == "auto":
            assert decision["reason"] == "lower-build-cost"
            assert decision["left"]["source"] == "staged-ipc" and decision["left"]["rows"] == 4
        else:
            assert decision["reason"] == "fixed-right" and decision["left"] is None
        assert small.profile()["joinDecisions"] == []


def test_auto_respects_limits_and_preserves_fixed_right_option() -> None:
    for strategy in ("auto", "build_right"):
        with Session(max_state_rows=3, join_strategy=strategy) as s:
            query = s.createDataFrame({"k": [3, 4]}).join(s.createDataFrame({"k": range(50)}), "k")
            if strategy == "auto":
                assert "reason=right-row-limit" in query.explain()
                assert query.collect() == [{"k": 3}, {"k": 4}]
            else:
                with pytest.raises(QueryError) as error:
                    query.collect()
                assert error.value.code == "resource_limit"


def test_fresh_parquet_cost_and_residual_uncertainty(tmp_path: Path) -> None:
    path = tmp_path / "value.parquet"
    pq.write_table(pa.table({"k": range(100), "payload": range(100)}), path, row_group_size=10)
    with Session() as s:
        keys = s.createDataFrame({"k": [1, 3, 5, 7]})
        values = s.read.parquet(path)
        query = keys.join(values, "k")
        assert "build=left" in query.explain()
        assert query.profile()["joinDecisions"][0]["right"]["rows"] == 100
        filtered = keys.join(values.filter(F.col("k") < 3), "k")
        (decision,) = filtered.profile()["joinDecisions"]
        assert decision["reason"] == "uncertain-right" and not decision["right"]["exactRows"]
        assert decision["right"]["rows"] == 10 and decision["buildRows"] == 3
        pq.write_table(pa.table({"k": [5], "payload": [77]}), path)
        assert "build=right" in query.explain()
        assert query.collect() == [{"k": 5, "payload": 77}]
        assert query.profile()["joinDecisions"][0]["buildRows"] == 1


def test_unknown_computed_input_and_non_inner_paths(tmp_path: Path) -> None:
    with Session() as s:
        left = s.createDataFrame({"k": [1, 2]})
        right = s.createDataFrame({"k": range(50)})
        assert "reason=unknown-input" in left.join(right.withColumn("v", F.col("k") + 1), "k").explain()
        assert "reason=prefer-right" in left.join(left, "k").explain()
        for how in ("left", "left_semi", "left_anti"):
            assert left.join(right, "k", how).profile()["joinDecisions"] == []
    with Session(spill_directory=tmp_path, max_state_rows=2) as s:
        query = s.createDataFrame({"k": [2]}).join(s.createDataFrame({"k": range(9)}), "k")
        assert query.collect() == [{"k": 2}]
        assert query.profile()["joinDecisions"] == []
        assert not list(tmp_path.iterdir())


def test_memory_estimate_breaks_a_close_tie_without_relaxing_accounting() -> None:
    with Session(max_memory_bytes=280_000) as s:
        small = s.createDataFrame({"k": range(800)})
        large = s.createDataFrame({"k": range(1000)})
        (decision,) = small.join(large, "k").profile()["joinDecisions"]
        assert decision["reason"] == "right-memory-estimate"
        assert decision["left"]["buildBytes"] <= 280_000 < decision["right"]["buildBytes"]
        assert decision["buildRows"] == 800 and decision["buildStateBytes"] < 280_000
    with Session(max_memory_bytes=500) as s:
        query = s.createDataFrame({"k": range(5)}).join(s.createDataFrame({"k": range(10)}), "k")
        assert "reason=left-memory-estimate" in query.explain()
        with pytest.raises(QueryError) as error:
            query.collect()
        assert error.value.code == "resource_limit"


def test_estimates_include_retained_payload_width() -> None:
    with Session() as s:
        left = s.createDataFrame({"k": range(30)})
        right = s.createDataFrame({"k": range(20), "payload": ["x" * 2048] * 20})
        (decision,) = left.join(right, "k").profile()["joinDecisions"]
        assert decision["buildSide"] == "left"
        assert decision["left"]["rows"] > decision["right"]["rows"]
        assert decision["left"]["buildBytes"] < decision["right"]["buildBytes"]
