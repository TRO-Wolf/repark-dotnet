"""Exact integer reductions, mixed-width IPC runs and unique-key inner joins."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session


@pytest.mark.parametrize("limit", [1024, 8192])
@pytest.mark.parametrize("width", [32, 64])
def test_dense_unique_join_keeps_probe_rows_through_bitmap_spill(tmp_path: Path, limit: int, width: int) -> None:
    dtype = pa.int32() if width == 32 else pa.int64()
    keys = [i for i in range(-2048, 2048) if i % 5 != 2]
    probe = [None, -2048, -2047, 0, 0, 63, 64, 1024, 2046, 2047, 2048, -2047]
    build = pa.table({"k": pa.array([None, *keys, 0], dtype), "v": range(len(keys) + 2)})
    expected = [(i, k) for i, k in enumerate(probe) if k in keys]
    with Session(batch_size=127, max_state_rows=limit, spill_directory=tmp_path) as session:
        left = session.createDataFrame(pa.table({"seq": range(len(probe)), "k": pa.array(probe, dtype)}))
        session.createDataFrame(build).createOrReplaceTempView("build")
        right = session.sql(
            "SELECT k FROM (SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT k, v FROM build) AS pairs "
            "GROUP BY k) AS counts WHERE n > 0"
        )
        query = left.join(right, "k")
        batches = list(query.iter_batches())
        metrics = query.profile()
        assert metrics["compactBitmapBuildRows"] == (len(keys) if limit >= len(keys) else 0)
        assert metrics["compactKeyBuildRows"] == metrics["compactBitmapBuildRows"]
        assert metrics["spillJoinDecisions"][0]["buildSpilled"] == (limit < len(keys))
        assert metrics["currentMemoryBytes"] == metrics["currentSpillBytes"] == 0
    output = pa.Table.from_batches(batches)
    assert output.schema.field("k").type == dtype
    actual = list(zip(output["seq"].to_pylist(), output["k"].to_pylist(), strict=True))
    assert (sorted(actual) if limit < len(keys) else actual) == expected
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("width", [32, 64])
@pytest.mark.parametrize("limit", [5, 80])
@pytest.mark.parametrize("compact", [True, False])
def test_unique_join_keeps_left_schema_and_resumes_build(tmp_path: Path, width: int, limit: int, compact: bool) -> None:
    dtype = pa.int32() if width == 32 else pa.int64()
    low, high = -(2 ** (width - 1)), 2 ** (width - 1) - 1
    eligible = [low, *range(-13, 21), high]
    probe = [*eligible, None, 100, low, 0, 0, high]
    with Session(batch_size=7, max_state_rows=limit, spill_directory=tmp_path, compact_key_join=compact) as s:
        left = s.createDataFrame(pa.table({"seq": range(len(probe)), "k": pa.array(probe, dtype)}))
        s.createDataFrame(pa.table({"raw": pa.array([None, *eligible, high, 0, 0], dtype)})).createOrReplaceTempView(
            "t"
        )
        right = s.sql("SELECT raw AS k FROM (SELECT raw, COUNT(*) AS n FROM t GROUP BY raw) AS counts WHERE n > 0")
        query = left.join(right, "k")
        output = query.toArrow()
        assert output.column_names == ["seq", "k"] and output.schema.field("k").type == dtype
        assert sorted(zip(output["seq"].to_pylist(), output["k"].to_pylist(), strict=True)) == [
            (i, k) for i, k in enumerate(probe) if k in eligible
        ]
        p = query.profile()
        (decision,) = p["spillJoinDecisions"]
        assert decision["buildRows"] == len(eligible)
        assert decision["buildSpilled"] == (limit < len(eligible))
        assert (decision["reason"] == "unique-key") is compact
        resident = compact and limit >= len(eligible)
        assert p["compactKeyBuildRows"] == (len(eligible) if resident else 0)
        assert p["compactKeyProbeRows"] == (len(probe) if resident else 0)
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_projection_cannot_invent_uniqueness(tmp_path: Path) -> None:
    with Session(spill_directory=tmp_path) as s:
        left = s.createDataFrame({"k": [1, 1, 2, None]})
        s.createDataFrame({"k": [1, 1, 2, None], "v": [0, 1, 1, 1]}).createOrReplaceTempView("t")
        for sql, expected in [
            ("SELECT k FROM (SELECT DISTINCT k, v FROM t) AS d", 5),
            ("SELECT n AS k FROM (SELECT v, COUNT(*) AS n FROM t GROUP BY v) AS d", 2),
            ("SELECT k FROM t", 5),
        ]:
            q = left.join(s.sql(sql), "k")
            assert q.toArrow().num_rows == expected
            assert q.profile()["compactKeyBuildRows"] == 0
        empty = left.join(s.sql("SELECT DISTINCT k FROM t WHERE k IS NULL"), "k")
        assert empty.toArrow().num_rows == 0
        assert empty.profile()["compactKeyProbeRows"] == 0


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("reverse", [False, True])
def test_mixed_width_pair_runs_restore_logical_types_and_save_disk(tmp_path: Path, workers: int, reverse: bool) -> None:
    # Integer widths vary independently across generation runs. The first eight
    # runs consolidate, then merge with the partial tail and disjoint prefixes.
    pairs: list[tuple[int | None, int | None]] = []
    for i in range(2048 * 10 + 513):
        k = i // 7
        v = None if i % 13 == 0 else 7 - i % 7
        pairs.append((k, v))
    pairs[3] = (None, -(2**63))
    pairs[2049] = (2**63 - 1, None)
    pairs[4103] = (-(2**31) - 1, 2**31)
    pairs[8193] = (-(2**31), 2**31 - 1)
    pairs.extend([pairs[3], pairs[2049], pairs[-1]])
    expected = Counter(k for k, _ in set(pairs))
    data = pa.table(
        {"k": pa.array([k for k, _ in pairs], pa.int64()), "v": pa.array([v for _, v in pairs], pa.int64())}
    )
    spill: list[int] = []
    for enabled in (False, True):
        with Session(
            batch_size=2048,
            max_state_rows=2048,
            execution_parallelism=workers,
            spill_directory=tmp_path,
            narrow_pair_spill=enabled,
            typed_distinct_count=enabled,
            clustered_pair_sort=enabled,
        ) as s:
            s.createDataFrame(data).createOrReplaceTempView("t")
            columns = "v, k" if reverse else "k, v"
            q = s.sql(f"SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT {columns} FROM t) AS d GROUP BY k")
            result = q.toArrow()
            assert result.schema.field("k").type == pa.int64()
            assert result.num_rows == len(expected)
            assert dict(zip(result["k"].to_pylist(), result["n"].to_pylist(), strict=True)) == expected
            p = q.profile()
            assert p["typedDistinctCountRows"] == (len(pairs) if enabled else 0)
            assert (p["clusteredPairSortRows"] > 0) is enabled
            assert (0 < p["narrowedPairSpillRows"] < len(pairs)) is enabled
            assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
            spill.append(p["spillBytesWritten"])
    assert 0 < spill[1] < spill[0]
    assert not list(tmp_path.iterdir())


def test_integer_controls_reject_non_booleans() -> None:
    for option in ("compact_key_join", "narrow_pair_spill", "typed_distinct_count", "clustered_pair_sort"):
        with pytest.raises(ValueError, match=option):
            Session(**{option: 1})  # type: ignore[arg-type]
