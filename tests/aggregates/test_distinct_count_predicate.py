"""Exact counts over distinct integer pairs with a key-only result."""

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session

_COUNTS = """
    SELECT order_id, COUNT(*) AS suppliers
    FROM (SELECT DISTINCT id AS order_id, supplier FROM events) AS pairs
    GROUP BY order_id
"""


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize("fused", [True, False])
def test_key_only_filtered_counts_preserve_null_pairs_and_reset(tmp_path: Path, spill: bool, fused: bool) -> None:
    # The null supplier is a distinct tuple. Repeated pairs cross batch and spill boundaries.
    keys: list[int | None] = [None, *range(-80, 80)]
    pairs = [(key, None) for key in keys] + [(key, 3) for key in keys if key is None or key < 0]
    table = pa.table(
        {
            "id": pa.array([k for k, _ in pairs * 2], pa.int64()),
            "supplier": pa.array([v for _, v in pairs * 2], pa.int32()),
        }
    )
    with Session(
        batch_size=13,
        max_state_rows=64 if spill else 1024,
        spill_directory=tmp_path if spill else None,
        fuse_distinct_count=fused,
        reuse_worker=True,
    ) as session:
        session.createDataFrame(table.to_reader(max_chunksize=17)).createOrReplaceTempView("events")
        query = session.sql(f"SELECT order_id AS k FROM ({_COUNTS}) AS c WHERE suppliers > 1 ORDER BY k")
        result = query.toArrow()
        assert result.schema.equals(pa.schema([pa.field("k", pa.int64(), nullable=True)]))
        assert result.column("k").to_pylist() == [None, *range(-80, 0)]
        profile = query.profile()
        assert profile["filteredDistinctCountGroups"] == (len(keys) if fused else 0)
        assert profile["filteredDistinctCountRejectedGroups"] == (80 if fused else 0)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        if spill:
            assert profile["spillBytesWritten"] > 0

        counts = session.sql(f"SELECT order_id, suppliers FROM ({_COUNTS}) AS c WHERE suppliers = 1 ORDER BY order_id")
        assert counts.collect() == [{"order_id": k, "suppliers": 1} for k in range(80)]
        next_profile = counts.profile()
        assert next_profile["workerPid"] == profile["workerPid"]
        assert next_profile["filteredDistinctCountGroups"] == 0
        assert next_profile["filteredDistinctCountRejectedGroups"] == 0
        assert next_profile["currentMemoryBytes"] == next_profile["currentSpillBytes"] == 0


def test_count_filter_can_be_isolated_without_disabling_typed_reduction() -> None:
    with pytest.raises(ValueError, match="filter_distinct_count must be a boolean"):
        Session(filter_distinct_count=1)  # type: ignore[arg-type]
    with Session(filter_distinct_count=False) as session:
        session.createDataFrame({"id": [1, 1, 2], "supplier": [3, 4, 3]}).createOrReplaceTempView("events")
        query = session.sql(f"SELECT order_id FROM ({_COUNTS}) AS c WHERE suppliers > 1")
        assert query.collect() == [{"order_id": 1}]
        profile = query.profile()
        assert profile["typedDistinctCountRows"] == 3
        assert profile["distinctCountUniqueRows"] == 3
        assert profile["filteredDistinctCountGroups"] == 0
        assert profile["filteredDistinctCountRejectedGroups"] == 0


def test_clustered_count_selection_uses_no_additional_state_when_pair_fills_quota() -> None:
    # The integer hash reducer charges 256 bytes of overhead, 112 for the key and 80 for the pair.
    with Session(batch_size=8, max_memory_bytes=448) as session:
        session.createDataFrame({"id": [1, 1], "supplier": [7, 7]}).createOrReplaceTempView("events")
        for comparison, expected in (("= 1", [{"k": 1, "alias_id": 1}]), ("> 1", [])):
            query = session.sql(
                f"SELECT order_id AS k, order_id AS alias_id FROM ({_COUNTS}) AS c WHERE suppliers {comparison}"
            )
            assert query.collect() == expected
            profile = query.profile()
            assert profile["peakMemoryBytes"] == 448
            assert profile["filteredDistinctCountGroups"] == 1
            assert profile["filteredDistinctCountRejectedGroups"] == (0 if expected else 1)
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
