"""Typed two-integer keys preserve matching, nulls, limits and control paths."""

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet import functions as F


@pytest.mark.parametrize(
    "types", [(pa.int32(), pa.int32()), (pa.int32(), pa.int64()), (pa.int64(), pa.int32()), (pa.int64(), pa.int64())]
)
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("strategy", ["auto", "build_right"])
def test_pair_probe_preserves_duplicates_nulls_and_orientation(
    types: tuple[pa.DataType, pa.DataType], enabled: bool, strategy: str
) -> None:
    with Session(batch_size=3, batch_join_probe=enabled, join_strategy=strategy) as s:
        a, b = types
        left = (
            s.createDataFrame(
                pa.table(
                    {
                        "a": pa.array([-1, 0, 1, 1, None, 2, 4], type=a),
                        "b": pa.array([-1, 0, 1, 1, 1, None, 4], type=b),
                        "tag": ["prefix", "zero", "one", "duplicate", "nulla", "nullb", "miss"],
                        "keep": [False, True, True, True, True, True, True],
                    }
                )
            )
            .filter(F.col("keep"))
            .select("a", "b", "tag")
        )
        right = s.createDataFrame(
            pa.table(
                {
                    "a": pa.array([0, 1, 1, 5, *range(100, 140)], type=a),
                    "b": pa.array([0, 1, 1, 5, *range(100, 140)], type=b),
                    "payload": ["r0", "ra", "rb", "r5", *["other"] * 40],
                }
            )
        )
        query = left.join(right, ["a", "b"])
        assert sorted((r["tag"], r["payload"]) for r in query.collect()) == [
            ("duplicate", "ra"),
            ("duplicate", "rb"),
            ("one", "ra"),
            ("one", "rb"),
            ("zero", "r0"),
        ]
        profile = query.profile()
        assert profile["batchJoinProbeRows"] == ((44 if strategy == "auto" else 6) if enabled else 0)
        assert profile["joinDecisions"][0]["buildSide"] == ("left" if strategy == "auto" else "right")
        assert profile["currentMemoryBytes"] == 0
        outer = left.join(right, ["a", "b"], "left").collect()
        assert len(outer) == 8 and sum(r["payload"] is None for r in outer) == 3


@pytest.mark.parametrize("enabled", [False, True])
def test_pair_probe_integer_extremes_and_optional_scratch(enabled: bool) -> None:
    with Session(batch_size=2, max_memory_bytes=6000, batch_join_probe=enabled, join_strategy="build_right") as s:
        left = s.createDataFrame({"a": [-(2**63), 2**63 - 1, 0], "b": [2**63 - 1, -(2**63), 0]})
        right = s.createDataFrame({"a": [2**63 - 1, -(2**63)], "b": [-(2**63), 2**63 - 1]})
        query = left.join(right, ["a", "b"])
        assert query.collect() == [{"a": -(2**63), "b": 2**63 - 1}, {"a": 2**63 - 1, "b": -(2**63)}]
        profile = query.profile()
        assert profile["batchJoinProbeRows"] == 0
        assert profile["peakMemoryBytes"] <= 6000 and profile["currentMemoryBytes"] == 0


def test_pair_probe_spill_keeps_existing_fallback(tmp_path: Path) -> None:
    with Session(batch_size=2, spill_directory=tmp_path, max_state_rows=2, join_strategy="build_right") as s:
        left = s.createDataFrame({"a": range(12), "b": range(12)})
        right = s.createDataFrame({"a": range(5), "b": range(5)})
        query = left.join(right, ["a", "b"])
        assert sorted(r["a"] for r in query.collect()) == list(range(5))
        profile = query.profile()
        assert profile["batchJoinProbeRows"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
