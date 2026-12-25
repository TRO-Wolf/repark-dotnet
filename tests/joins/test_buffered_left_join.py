"""Generated Arrow inputs for resident left joins and mid-stream fallback."""

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session


@pytest.mark.parametrize("wide", [False, True])
@pytest.mark.parametrize("fallback", ["none", "rows", "scalar", "payload"])
def test_buffered_left_join_preserves_build_order_and_misses(tmp_path: Path, wide: bool, fallback: str) -> None:
    width = pa.int64() if wide else pa.int32()
    least = -(1 << (63 if wide else 31))
    build: list[int | None] = [None, least, -1, 0, 1, *range(-4, 56), None, least, -1, 0, 1]
    probes: list[int | None] = [None, -1, least, 0, 56, 2, 1, -1, None, 1]
    values = pa.array([None if i % 11 == 0 else 500 - i for i in range(len(build))], pa.int64())
    if fallback == "payload":
        values = values.cast(pa.string())
    lhs = pa.table({"k": pa.array(probes, width), "ordinal": range(len(probes))})
    rhs = pa.table({"cost": values, "k": pa.array(build, width)})
    with Session(
        batch_size=11,
        max_state_rows=19 if fallback == "rows" else 1024,
        max_memory_bytes=8 << 20,
        spill_directory=tmp_path,
        arrow_join_spill=fallback != "scalar",
        reuse_worker=True,
    ) as session:
        left = session.createDataFrame(lhs.to_reader(max_chunksize=3))
        right = session.createDataFrame(rhs.to_reader(max_chunksize=9))
        query = left.join(right, "k", "left")
        table = query.toArrow().sort_by("ordinal")
        assert table["cost"].type == values.type
        assert table.schema.field("cost").nullable
        expected: list[dict[str, object]] = []
        for ordinal, key in enumerate(probes):
            matches = [values[i].as_py() for i, value in enumerate(build) if key is not None and key == value]
            expected.extend({"k": key, "ordinal": ordinal, "cost": cost} for cost in matches or [None])
        assert table.to_pylist() == expected
        stats = query.profile()
        assert stats["bufferedLeftJoinRows"] == (len(build) if fallback == "none" else 0)
        assert (stats["spillRuns"] > 0) == (fallback == "rows")
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        with query.iter_batches() as batches:
            first = next(batches)
        assert first.num_rows
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("bits", [32, 64])
@pytest.mark.parametrize(
    "case",
    [
        "dense",
        "upper",
        "duplicates",
        "first",
        "middle",
        "last",
        "cap",
        "sparse",
        "all_null",
        "holes",
        "near_high",
        "filled",
        "widen",
        "distant",
        "row_limit",
        "growing",
        "added",
    ],
)
def test_buffered_left_build_range_includes_early_and_late_extremes(tmp_path: Path, bits: int, case: str) -> None:
    field = pa.int32() if bits == 32 else pa.int64()
    low = -(2 ** (bits - 1))
    high = 2 ** (bits - 1) - 1
    start = high - 6 if case == "upper" else low
    values: list[int | None] = [None if i % 19 == 0 else start + i % 7 for i in range(1024)]
    if case in ("first", "middle", "last"):
        values[{"first": 1, "middle": 666, "last": -1}[case]] = high
    elif case in ("holes", "near_high", "filled", "widen", "distant", "row_limit", "growing", "added"):
        base = high - 350 if case == "near_high" else low
        values = [None if i % 23 == 0 else base + (i % 2) * 350 for i in range(1024)]
        if case == "filled":
            values[640:991] = range(base, base + 351)
        elif case == "growing":
            values[730:1024] = range(base + 1, base + 295)
        elif case == "added":
            values[1012:1024] = range(base + 1, base + 13)
        elif case == "widen":
            values[-1] = low + 370
        elif case == "distant":
            values[-1] = high
    elif case == "sparse":
        values = [low + i * 31 for i in range(1024)]
    elif case == "all_null":
        values = [None] * 1024
    elif case == "duplicates":
        values = [low] * 1024
    build = pa.table({"k": pa.array(values, field), "value": range(len(values))})
    probes: list[int | None] = [
        low,
        None,
        high,
        low + 6,
        55,
        low,
        high - 5,
        low + 31,
        0,
        low + 350,
        high - 350,
        low + 370,
        low + 1,
        low + 97,
    ]
    left = pa.table({"k": pa.array(probes, field), "id": range(len(probes))})
    expected: list[tuple[int, int | None]] = []
    for i, key in enumerate(probes):
        matches = [j for j, val in enumerate(values) if key is not None and val == key]
        if matches:
            expected.extend((i, j) for j in matches)
        else:
            expected.append((i, None))
    with Session(
        batch_size=64,
        max_memory_bytes=512 << 10,
        max_state_rows=1023 if case in ("cap", "row_limit") else 1024,
        spill_directory=tmp_path,
        reuse_worker=True,
    ) as session:
        rhs = session.createDataFrame(build.to_reader(max_chunksize=128))
        frame = session.createDataFrame(left).join(rhs, "k", "left")
        result = frame.toArrow().to_pylist()
        assert sorted(((r["id"], r["value"]) for r in result), key=lambda x: x[0]) == expected
        p = frame.profile()
        fits = case in ("dense", "upper", "duplicates", "holes", "near_high", "widen", "added")
        assert p["bufferedLeftJoinRows"] == (len(values) if fits else 0)
        assert (p["spillRuns"] > 0) == (not fits and case != "all_null")
        assert p["peakMemoryBytes"] <= 512 << 10
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
