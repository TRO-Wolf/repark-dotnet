from __future__ import annotations

from collections import Counter
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("how", ["inner", "left"])
def test_skewed_partition_replays_without_losing_matches(tmp_path: Path, how: str) -> None:
    # Both sides of the hot composite key exceed the row cap by an order of magnitude.
    left = [(1, "hot", i) for i in range(57)] + [(2, "cold", 57), (3, "missing", 58), (None, "hot", 59), (1, None, 60)]
    right = [(1, "hot", i) for i in range(73)] + [(2, "cold", 73), (None, "hot", 74), (1, None, 75)]
    expected: list[tuple[int | None, str | None, int, int | None]] = []
    for k, q, a in left:
        matches = [b for rk, rq, b in right if k is not None and q is not None and (k, q) == (rk, rq)]
        expected.extend((k, q, a, b) for b in matches)
        if how == "left" and not matches:
            expected.append((k, q, a, None))

    with Session(batch_size=11, max_state_rows=5, max_memory_bytes=24 * 1024, spill_directory=tmp_path) as s:
        lhs = s.createDataFrame(dict(zip(("k", "q", "a"), zip(*left))))
        rhs = s.createDataFrame(dict(zip(("k", "q", "b"), zip(*right))))
        query = lhs.join(rhs, ["k", "q"], how)
        result = query.toArrow()
        assert result.column_names == ["k", "q", "a", "b"]
        assert max(batch.num_rows for batch in result.to_batches()) <= 11
        assert Counter(tuple(row.values()) for row in result.to_pylist()) == Counter(expected)
        stats = query.profile()
        assert stats["outputRows"] == len(expected)
        assert stats["spillRuns"] >= 2
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        assert 0 < stats["peakMemoryBytes"] <= 24 * 1024
        assert not list(tmp_path.iterdir())


def test_small_build_stays_in_memory_and_empty_outer_side_has_schema(tmp_path: Path) -> None:
    with Session(batch_size=5, max_state_rows=20, spill_directory=tmp_path) as s:
        lhs = s.createDataFrame({"key": [1, None, 2]})
        rhs = s.createDataFrame({"key": [1, None], "payload": ["mapped", "null"]})
        query = lhs.join(rhs, "key", "left")
        assert query.profile()["spillRuns"] == 0
        assert query.collect() == [
            {"key": 1, "payload": "mapped"},
            {"key": None, "payload": None},
            {"key": 2, "payload": None},
        ]
        empty = lhs.join(
            s.createDataFrame(pa.table({"key": pa.array([], pa.int64()), "data": pa.array([], pa.string())})),
            "key",
            "inner",
        ).toArrow()
        assert empty.num_rows == 0 and empty.column_names == ["key", "data"]
        assert not list(tmp_path.iterdir())


def test_byte_pressure_spills_and_join_cleans_up_early_consumer(tmp_path: Path) -> None:
    sentinel = tmp_path / "caller-data"
    sentinel.write_text("keep")
    with Session(batch_size=4, max_state_rows=10000, max_memory_bytes=32 * 1024, spill_directory=tmp_path) as s:
        lhs = s.createDataFrame({"k": [i % 5 for i in range(100)], "a": list(range(100))})
        rhs = s.createDataFrame({"k": [i % 5 for i in range(80)], "b": ["wide" * 50 for _ in range(80)]})
        query = lhs.join(rhs, "k", "inner")
        profile = query.profile()
        assert profile["outputRows"] == 1600 and profile["spillBytesWritten"] > 0
        with query.iter_batches() as batches:
            first = next(batches)
            assert first.num_rows and first.column("b")[0].as_py() == "wide" * 50
        assert list(tmp_path.iterdir()) == [sentinel]


def test_join_quota_failure_removes_partial_partitions(tmp_path: Path) -> None:
    with Session(max_state_rows=2, spill_directory=tmp_path, max_spill_bytes=800) as s:
        left = s.createDataFrame({"k": [1] * 150})
        right = s.createDataFrame({"k": [1] * 100, "b": ["payload"] * 100})
        with pytest.raises(QueryError) as exc:
            left.join(right, "k").collect()
        assert exc.value.code == "resource_limit" and "maxSpillBytes" in str(exc.value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("how", ["left_semi", "left_anti"])
@pytest.mark.parametrize("state_limit", [3, 200])
def test_existence_join_keeps_left_multiplicity_and_bounds_spill(tmp_path: Path, how: str, state_limit: int) -> None:
    with Session(batch_size=4, max_state_rows=state_limit, max_memory_bytes=512 << 10, spill_directory=tmp_path) as s:
        # Colliding payload names are legal. No payload from the right may enter a spill page.
        lhs = s.createDataFrame({"id": list(range(24)), "k": [1, 2, None, 1] * 6, "q": ["x", "y", "x", None] * 6})
        rhs = s.createDataFrame({"k": [1] * 60 + [None, 1], "id": ["z" * 300_000] * 62, "q": ["x"] * 61 + [None]})
        query = lhs.join(rhs, ["q", "k"], how)
        result = query.toArrow()
        assert result.column_names == ["q", "k", "id"]
        assert sorted(result["id"].to_pylist()) == [i for i in range(24) if (i % 4 == 0) == (how == "left_semi")]
        stats = query.profile()
        assert (stats["spillRuns"] > 0) == (state_limit == 3)
        assert stats["peakSpillBytes"] < 300_000
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        assert not list(tmp_path.iterdir())


def test_existence_join_only_retains_distinct_keys_and_reads_key_chunks(tmp_path: Path) -> None:
    import pyarrow.parquet as pq

    path = tmp_path / "right.parquet"
    pq.write_table(pa.table({"id": [1] * 1000, "payload": ["unused"] * 1000}), path)
    with Session(batch_size=5, max_state_rows=1, max_memory_bytes=8 << 10) as s:
        lhs = s.createDataFrame({"payload": ["a", "b", "c", "d"], "id": [1, None, 1, 2]})
        rhs = s.read.parquet(path)
        matched = lhs.join(rhs, "id", "left_semi")
        assert matched.collect() == [{"id": 1, "payload": "a"}, {"id": 1, "payload": "c"}]
        assert matched.profile()["parquetColumnChunksRead"] == 1
        assert lhs.join(rhs, "id", "left_anti").collect() == [{"id": None, "payload": "b"}, {"id": 2, "payload": "d"}]
        with pytest.raises(QueryError, match="maxStateRows"):
            lhs.join(s.createDataFrame({"id": [1, 2]}), "id", "left_semi").collect()
