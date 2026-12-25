"""Ordered partial aggregation on generated Arrow streams, including late disorder."""

from collections import Counter
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("bits", [32, 64])
@pytest.mark.parametrize("layout", ["resident", "disk", "early", "boundary", "late", "late_null"])
def test_verified_prefix_and_disordered_suffix(tmp_path: Path, bits: int, layout: str) -> None:
    low, high = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
    groups: list[int | None] = [None, low, *range(598 if layout == "resident" else 4094), high]
    if layout == "early":
        groups.insert(401, low)
    elif layout == "boundary":
        groups.insert(2048, 0)
    elif layout == "late":
        # The suffix spans several additional sort runs. Revisit both the
        # earliest spilled groups and a key in the first disordered page.
        groups.extend([low, 4093, *range(8200, 100, -1), low, 4093])
    elif layout == "late_null":
        groups.extend([None, -9, 0])
    keys = [k for k in groups for _ in range(5)]
    amounts = [None if k is None or i % 5 == 0 else Decimal("2.75") for i, k in enumerate(keys)]
    table = pa.table(
        {
            "k": pa.array(keys, pa.int32() if bits == 32 else pa.int64()),
            "v": pa.array(amounts, pa.decimal128(15, 2)),
        }
    )
    with Session(
        batch_size=1024,
        max_state_rows=1024,
        max_memory_bytes=16 << 20,
        adaptive_aggregation=False,
        spill_directory=tmp_path,
        reuse_worker=True,
    ) as session:
        session.createDataFrame(table.to_reader(max_chunksize=823)).createOrReplaceTempView("events")
        frame = session.sql("SELECT k, SUM(v) AS total, COUNT(*) AS n, COUNT(v) AS present FROM events GROUP BY k")
        result = frame.toArrow()
        assert result.schema.field("k").type == table.schema.field("k").type
        assert result.schema.field("total").type == pa.decimal128(25, 2)
        assert result.schema.field("n").type == pa.int64()
        assert max(b.num_rows for b in result.to_batches()) <= 1024
        expected = Counter(groups)
        rows = result.to_pylist()
        assert len(rows) == len(expected)
        for row in rows:
            key = row["k"]
            count = expected[key]
            assert row["n"] == 5 * count
            assert row["present"] == (0 if key is None else 4 * count)
            assert row["total"] == (None if key is None else Decimal("11.00") * count)
        assert {row["k"] for row in rows} == set(expected)
        profile = frame.profile()
        assert profile["arrowScans"] == 1 and profile["arrowRowsRead"] == len(keys)
        assert profile["partialAggregationOutputRows"] == len(groups)
        if layout in ("resident", "disk"):
            assert profile["orderedPartialRows"] == profile["finalPartialRows"] == len(groups)
            assert profile["partialOrderFallbacks"] == 0
            assert profile["spillRuns"] == (0 if layout == "resident" else 1)
        else:
            assert profile["partialOrderFallbacks"] == 1 and profile["finalPartialRows"] == 0
            if layout == "early":
                assert profile["orderedPartialRows"] == 0
            else:
                assert 1024 < profile["orderedPartialRows"] < len(groups)
        assert profile["peakMemoryBytes"] <= 16 << 20
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        with frame.iter_batches() as batches:
            first = next(batches)
        assert first.column("n").to_pylist()[0] >= 5
    assert not list(tmp_path.iterdir())


def test_equal_partials_across_page_boundary_require_reduction(tmp_path: Path) -> None:
    # The first partial of key 255 ends the first 256-row page.
    keys = [key for key in range(255) for _ in range(4)] + [255] * 65539 + [256] * 5
    with Session(batch_size=1024, max_state_rows=1024, adaptive_aggregation=False, spill_directory=tmp_path) as session:
        frame = session.createDataFrame({"k": keys}).groupBy("k").count()
        assert {row["k"]: row["count"] for row in frame.collect()} == Counter(keys)
        profile = frame.profile()
        assert profile["partialAggregationOutputRows"] == profile["orderedPartialRows"] == 258
        assert profile["partialOrderFallbacks"] == profile["finalPartialRows"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


def test_ordered_run_quota_cleanup_and_recovery(tmp_path: Path) -> None:
    with Session(
        batch_size=1024,
        max_state_rows=1024,
        max_spill_bytes=16384,
        adaptive_aggregation=False,
        spill_directory=tmp_path,
        reuse_worker=True,
    ) as session:
        keys = [key for key in range(4096) for _ in range(4)]
        with pytest.raises(QueryError, match="maxSpillBytes"):
            session.createDataFrame({"k": keys}).groupBy("k").count().collect()
        assert not list(tmp_path.iterdir())
        assert session.sql("SELECT 1 AS ok").collect() == [{"ok": 1}]


def test_ordered_prefix_spills_on_bytes_before_row_limit(tmp_path: Path) -> None:
    # The compact pages fit the row allowance, but exceed a third of 2 MiB.
    groups = 40000
    keys = pa.array([i // 4 for i in range(4 * groups)], pa.int64())
    with Session(
        batch_size=2048,
        max_state_rows=131072,
        max_memory_bytes=2 << 20,
        max_spill_bytes=4 << 20,
        adaptive_aggregation=False,
        spill_directory=tmp_path,
    ) as session:
        frame = session.createDataFrame(pa.table({"k": keys})).groupBy("k").count()
        result = frame.toArrow()
        assert result.num_rows == groups
        assert result["count"].to_pylist() == [4] * groups
        profile = frame.profile()
        assert profile["orderedPartialRows"] == profile["finalPartialRows"] == groups
        assert profile["spillRuns"] == 1
        assert 0 < profile["peakMemoryBytes"] <= 2 << 20
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("bits", [32, 64])
@pytest.mark.parametrize("spill", [True, False])
def test_partial_pages_reset_each_sum_and_count_slot(tmp_path: Path, bits: int, spill: bool) -> None:
    low, high = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
    groups: list[int | None] = [None, low, *range(1300 if spill else 544), high]
    keys = [k for k in groups for _ in range(5)]
    # Page two reuses the first page's slots. Its first sum is all null
    # and its second sum changes sign and has a different scale.
    first = [None if (i // 1280) % 2 else 3 for i in range(len(keys))]
    second = [None if i % 5 == 0 else (-7 if (i // 1280) % 2 else 1) for i in range(len(keys))]
    table = pa.table(
        {
            "k": pa.array(keys, pa.int32() if bits == 32 else pa.int64()),
            "a": pa.array(first, pa.decimal128(15, 2)),
            "b": pa.array(second, pa.decimal128(28, 5)),
        }
    )
    with Session(batch_size=1024, max_state_rows=1024, adaptive_aggregation=False, spill_directory=tmp_path) as session:
        session.createDataFrame(table.to_reader(max_chunksize=523)).createOrReplaceTempView("events")
        frame = session.sql("SELECT k, SUM(a) AS x, COUNT(b) AS n, SUM(b) AS y, COUNT(a) AS m FROM events GROUP BY k")
        result = frame.toArrow()
        assert result.schema.field("k").type == table.schema.field("k").type
        assert result.schema.field("x").type == pa.decimal128(25, 2)
        assert result.schema.field("y").type == pa.decimal128(38, 5)
        assert not result.schema.field("n").nullable and not result.schema.field("m").nullable
        assert result.column("k").to_pylist() == groups
        for index, row in enumerate(result.to_pylist()):
            odd = (index // 256) % 2
            assert row["x"] == (None if odd else Decimal(15))
            assert row["y"] == (Decimal(-28) if odd else Decimal(4))
            assert row["n"] == 4 and row["m"] == (0 if odd else 5)
        profile = frame.profile()
        assert profile["partialAggregationInputRows"] == len(keys)
        assert profile["partialAggregationOutputRows"] == profile["finalPartialRows"] == len(groups)
        assert (profile["spillRuns"] > 0) == spill
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
