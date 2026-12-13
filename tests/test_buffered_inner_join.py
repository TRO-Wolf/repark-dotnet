"""Generated spill-enabled inner joins across both planner orientations."""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from qengine import Session


@pytest.mark.parametrize("pair", [False, True])
@pytest.mark.parametrize("day", [False, True])
@pytest.mark.parametrize("case", ["resident", "short_tail", "null", "rows", "scalar", "probe_off"])
def test_scalar_and_pair_right_builds_preserve_payloads_and_duplicates(
    tmp_path: Path, pair: bool, day: bool, case: str
) -> None:
    narrow = -(2**31)
    least = -(2**63)
    # Eight full nine-row pages fit. A four-row final page costs more
    # in Arrow owners than scalar staging and must replay the prefix.
    stop = 61 if case == "short_tail" else 66
    keys: list[int | None] = [narrow, -1, 0, *range(1, stop), narrow, 0, 29, -1]
    if case == "null":
        keys[-3] = None
    secondary: list[int | None] = [least if i % 7 else 0 for i in range(len(keys))]
    if pair and case == "null":
        secondary[37] = None
    probes: list[int | None] = [None, narrow, 0, -1, 29, 0, 0, -1, 1, 88, 37, narrow]
    other: list[int | None] = [least, 0, least, least, least, 0, None, least, 0, 0, least, least]
    costs = pa.array(
        [
            None
            if i % 11 == 0
            else date(1969, 12, 1) + timedelta(days=i)
            if day
            else Decimal((-1) ** i * (10**17 + i)).scaleb(-4)
            for i in range(len(keys))
        ],
        type=pa.date32() if day else pa.decimal128(22, 4),
    )
    lhs = pa.table({"ordinal": range(len(probes)), "k": pa.array(probes, pa.int32())})
    rhs = pa.table({"cost": costs, "k": pa.array(keys, pa.int32())})
    columns = ["k"]
    if pair:
        lhs = lhs.append_column("other", pa.array(other, pa.int64()))
        rhs = rhs.append_column("other", pa.array(secondary, pa.int64()))
        columns = ["other", "k"]
    expected = [
        (p, costs[i].as_py())
        for p, key in enumerate(probes)
        for i, build in enumerate(keys)
        if key is not None and key == build and (not pair or (other[p] is not None and other[p] == secondary[i]))
    ]
    with Session(
        join_strategy="build_right",
        spill_directory=tmp_path,
        max_memory_bytes=8 << 20,
        max_state_rows=19 if case == "rows" else 256,
        arrow_join_spill=case != "scalar",
        batch_join_probe=case != "probe_off",
        batch_size=11,
        reuse_worker=True,
    ) as session:
        left = session.createDataFrame(lhs.to_reader(max_chunksize=4))
        right = session.createDataFrame(rhs.to_reader(max_chunksize=9))
        query = left.join(right, columns)
        result = query.toArrow().sort_by("ordinal")
        assert result["cost"].type == costs.type
        assert list(zip(result["ordinal"].to_pylist(), result["cost"].to_pylist(), strict=True)) == expected
        profile = query.profile()
        (choice,) = profile["spillJoinDecisions"]
        assert not profile["joinDecisions"]
        assert choice["buildSide"] == "right"
        assert choice["buildSpilled"] == (case == "rows")
        assert choice["buildRows"] == sum(
            key is not None and (not pair or secondary[i] is not None) for i, key in enumerate(keys)
        )
        resident = case == "resident" or (case == "probe_off" and not pair)
        assert profile["bufferedInnerJoinRows"] == (len(keys) if resident else 0)
        assert profile["bufferedLeftJoinRows"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        with query.iter_batches() as batches:
            assert next(batches).num_rows
    assert not list(tmp_path.iterdir())


def test_small_left_build_uses_the_selected_orientation(tmp_path: Path) -> None:
    with Session(spill_directory=tmp_path) as session:
        left = session.createDataFrame({"k": [1, 7]})
        right = session.createDataFrame({"k": range(256), "day": [date(2024, 2, 29)] * 256})
        query = left.join(right, "k")
        assert sorted(query.toArrow()["k"].to_pylist()) == [1, 7]
        profile = query.profile()
        (choice,) = profile["spillJoinDecisions"]
        assert choice["buildSide"] == "left" and choice["buildRows"] == 2
        assert profile["bufferedInnerJoinRows"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("width", [32, 64])
@pytest.mark.parametrize("case", ["resident", "null", "capacity", "compact_off", "arrow_off", "probe_off"])
def test_key_only_inner_duplicates_preserve_probe_values(tmp_path: Path, width: int, case: str) -> None:
    field = pa.int32() if width == 32 else pa.int64()
    low, high = -(2 ** (width - 1)), 2 ** (width - 1) - 1
    keys: list[int | None] = [low, 0, high, -1, *range(1, 29)] * 4
    if case == "null":
        keys[-2] = None
    probes: list[int | None] = [low, None, 0, 0, 888, high, -1, 27]
    left = pa.table({"k": pa.array(probes, field), "ordinal": range(len(probes))})
    right = pa.table({"k": pa.array(keys, field)})
    expected = sorted((i, key) for i, key in enumerate(probes) if key is not None for k in keys if k == key)
    with Session(
        batch_size=32,
        max_state_rows=65 if case == "capacity" else 512,
        spill_directory=tmp_path,
        join_strategy="build_right",
        compact_key_join=case != "compact_off",
        arrow_join_spill=case != "arrow_off",
        batch_join_probe=case != "probe_off",
        reuse_worker=True,
    ) as session:
        lhs = session.createDataFrame(left)
        rhs = session.createDataFrame(right.to_reader(max_chunksize=32))
        joined = lhs.join(rhs, "k")
        result = joined.toArrow()
        assert result.column_names == ["k", "ordinal"]
        assert result.schema.field("k").type == field
        assert sorted((row["ordinal"], row["k"]) for row in result.to_pylist()) == expected
        profile = joined.profile()
        (choice,) = profile["spillJoinDecisions"]
        assert choice["buildSide"] == "right" and choice["reason"] != "unique-key"
        assert choice["buildRows"] == len(keys) - keys.count(None)
        assert choice["buildSpilled"] == (case == "capacity")
        assert profile["compactKeyBuildRows"] == 0
        assert profile["bufferedInnerJoinRows"] == (len(keys) if case in ("resident", "probe_off") else 0)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
