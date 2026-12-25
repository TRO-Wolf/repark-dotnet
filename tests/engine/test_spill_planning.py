"""Spill planning, physical key ownership, fallback and resource accounting."""

from __future__ import annotations

import math
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session
from repark_dotnet import functions as F


@pytest.mark.parametrize("strategy", ["auto", "build_right"])
def test_spill_orientation_keeps_left_keys_and_duplicate_rows(tmp_path: Path, strategy: str) -> None:
    with Session(batch_size=4, max_state_rows=5, spill_directory=tmp_path, join_strategy=strategy) as session:
        left = session.createDataFrame({"v": ["a", "b", "skip"], "k": [-0.0, -0.0, None]})
        right = session.createDataFrame({"k": [0.0, None, 0.0, *range(1, 36)], "w": list(range(38))})
        query = left.join(right, "k")
        table = query.toArrow()
        assert table.column_names == ["v", "k", "w"]
        assert sorted(zip(table["v"].to_pylist(), table["w"].to_pylist(), strict=True)) == [
            ("a", 0),
            ("a", 2),
            ("b", 0),
            ("b", 2),
        ]
        assert all(math.copysign(1, key) == -1 for key in table["k"].to_pylist())
        profile = query.profile()
        (choice,) = profile["spillJoinDecisions"]
        auto = strategy == "auto"
        assert choice["buildSide"] == ("left" if auto else "right")
        assert choice["buildSpilled"] is not auto
        assert choice["buildRows"] == (2 if auto else 37)
        assert (profile["spillBytesWritten"] == 0) == auto
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        assert f"build={choice['buildSide']}" in query.explain()
    assert not list(tmp_path.iterdir())


def test_duplicate_prefix_exceeds_prediction_and_spills_without_losing_matches(tmp_path: Path) -> None:
    with Session(max_state_rows=10, batch_size=8, spill_directory=tmp_path) as session:
        a = session.createDataFrame({"id": [1] * 6, "fk": [2] * 6})
        b = session.createDataFrame({"id": [1] * 6, "b": range(6)})
        c = session.createDataFrame({"fk": range(100), "c": range(100)})
        query = a.join(b, "id").join(c, "fk")
        assert query.toArrow().num_rows == 36
        profile = query.profile()
        prefix = profile["joinOrders"][0]["steps"][0]
        assert prefix["outputRowsUpperBound"] == prefix["outputRows"] == 36
        choice = profile["spillJoinDecisions"][-1]
        assert choice["reason"] == "smaller-lookup-prefix"
        assert choice["left"]["isPrediction"] and choice["left"]["rows"] == 6
        assert choice["buildRows"] == 36 and choice["buildSpilled"]
        assert "rows~6" in query.explain()
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_spill_switches_require_booleans() -> None:
    with pytest.raises(ValueError, match="arrow_join_spill"):
        Session(arrow_join_spill=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="partial_aggregation"):
        Session(partial_aggregation=1)  # type: ignore[arg-type]


def test_swapped_composite_skew_preserves_rows_across_replay(tmp_path: Path) -> None:
    with Session(batch_size=3, max_state_rows=3, spill_directory=tmp_path) as session:
        left = session.createDataFrame({"k": [3] * 8, "s": ["x"] * 8, "a": range(8)})
        right = session.createDataFrame({"k": [3] * 41, "s": ["x"] * 40 + ["y"], "b": range(41)})
        q = left.join(right, ["s", "k"])
        batches = list(q.iter_batches())
        table = pa.Table.from_batches(batches)
        assert sorted((r["a"], r["b"]) for r in table.to_pylist()) == [(i, j) for i in range(8) for j in range(40)]
        choice = q.profile()["spillJoinDecisions"][0]
        assert choice["buildSide"] == "left" and choice["buildSpilled"]
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("statistics", [False, True])
def test_range_prediction_never_prunes_skewed_matches(tmp_path: Path, statistics: bool) -> None:
    path = tmp_path / "skew.parquet"
    table = pa.table({"key": [1] * 100, "v": [-(2**63), *([5] * 98), 2**63 - 1]})
    pq.write_table(table, path, write_statistics=statistics)
    with Session(spill_directory=tmp_path, max_state_rows=8) as session:
        left = session.read.parquet(path)
        right = session.createDataFrame({"key": range(40)})
        query = left.filter((F.col("v") >= 4) & (F.col("v") < 6)).join(right, "key")
        assert query.toArrow().num_rows == 98
        (choice,) = query.profile()["spillJoinDecisions"]
        assert choice["left"]["isPrediction"] == statistics
        assert choice["left"]["rows"] == (1 if statistics else 100)
        assert choice["buildSide"] == ("left" if statistics else "right")
        assert choice["buildRows"] == (98 if statistics else 40)
        assert choice["buildSpilled"]
        either = left.filter((F.col("v") < 6) | (F.col("v") > 80)).join(right, "key")
        assert either.toArrow().num_rows == 100
        assert not either.profile()["spillJoinDecisions"][0]["left"]["isPrediction"]
