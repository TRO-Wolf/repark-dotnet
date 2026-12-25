"""Generated spill-enabled inner joins across both planner orientations."""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session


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


@pytest.mark.parametrize("pair", [False, True])
@pytest.mark.parametrize("runtime_filter", [False, True])
@pytest.mark.parametrize("case", ["direct", "null_key", "scalar", "small_pages"])
def test_spill_from_arrow_prefix_includes_first_and_last_batches(
    tmp_path: Path, pair: bool, runtime_filter: bool, case: str
) -> None:
    minimum = -(2**31)
    # Only the first batch contains the two lowest keys. Only the final
    # batch contains the largest key. A partial runtime filter loses matches.
    keys: list[int | None] = [minimum + 2 + i % 399 for i in range(1536)]
    keys[0], keys[1], keys[-1] = minimum, minimum + 1, 2**31 - 1
    if case == "null_key":
        keys[501] = None
    probes: list[int | None] = [minimum, None, minimum + 1, minimum + 100, 0, minimum + 400, keys[-1], minimum]
    days = [None if i % 13 == 0 else date(2000, 1, 1) + timedelta(days=i) for i in range(len(keys))]
    lhs = pa.table({"k": pa.array(probes, pa.int32()), "ordinal": range(len(probes))})
    rhs = pa.table({"k": pa.array(keys, pa.int32()), "day": pa.array(days, pa.date32())})
    join_keys = ["k"]
    if pair:
        lhs = lhs.append_column("other", pa.array([-(2**63)] * len(probes), pa.int64()))
        rhs = rhs.append_column("other", pa.array([-(2**63)] * len(keys), pa.int64()))
        join_keys.append("other")
    expected = [(i, days[j]) for i, k in enumerate(probes) if k is not None for j, b in enumerate(keys) if k == b]
    with Session(
        join_strategy="build_right",
        spill_directory=tmp_path,
        batch_size=128 if case == "small_pages" else 512,
        max_state_rows=4096,
        max_memory_bytes=1 << 20,
        runtime_join_filters=runtime_filter,
        arrow_join_spill=case != "scalar",
        reuse_worker=True,
    ) as session:
        left = session.createDataFrame(lhs)
        right = session.createDataFrame(rhs.to_reader(max_chunksize=128 if case == "small_pages" else 512))
        query = left.join(right, join_keys)
        result = query.toArrow().to_pylist()
        assert sorted(((r["ordinal"], r["day"]) for r in result), key=lambda x: x[0]) == expected
        p = query.profile()
        (decision,) = p["spillJoinDecisions"]
        usable = len(keys) - keys.count(None)
        assert decision["buildRows"] == usable and decision["buildSpilled"]
        assert p["bufferedInnerJoinRows"] == 0
        assert (p["integerJoinPartitionRows"] >= usable) == (case == "direct")
        assert (p["joinFilterProbeRows"] > 0) == runtime_filter
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
        assert p["peakMemoryBytes"] <= 1 << 20
    assert not list(tmp_path.iterdir())


def test_index_too_large_does_not_require_disk(tmp_path: Path) -> None:
    with Session(
        join_strategy="build_right",
        spill_directory=tmp_path,
        max_memory_bytes=1 << 20,
        max_state_rows=4096,
        batch_size=1024,
        max_spill_bytes=1,
    ) as session:
        lhs = session.createDataFrame({"k": [0, 703, 704]})
        rhs = session.createDataFrame({"k": range(704), "day": pa.array([date(2018, 1, 1)] * 704, pa.date32())})
        joined = lhs.join(rhs, "k")
        assert sorted(joined.toArrow()["k"].to_pylist()) == [0, 703]
        p = joined.profile()
        assert p["bufferedInnerJoinRows"] == 704
        assert p["spillRuns"] == 0
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("rows", [1024, 1500])
def test_direct_staging_requires_more_than_the_full_scalar_allowance(tmp_path: Path, rows: int) -> None:
    # A two-slot reference array, two boxed integer keys, the staging
    # overhead and a null payload. 1,024 rows stay resident; 1,500 rows exceed
    # both the typed hash index and scalar staging allowances and spill directly.
    charge = 40 + 2 * 24 + 96
    with Session(
        join_strategy="build_right",
        spill_directory=tmp_path,
        max_memory_bytes=5 * charge * 1024,
        max_state_rows=4096,
        batch_size=2048,
        max_spill_bytes=1 if rows == 1024 else 1 << 20,
    ) as session:
        left = session.createDataFrame({"k": [0, 1023, 1499]})
        right = session.createDataFrame({"k": range(rows), "day": pa.nulls(rows, pa.date32())})
        query = left.join(right, "k")
        assert sorted(query.toArrow()["k"].to_pylist()) == [k for k in (0, 1023, 1499) if k < rows]
        stats = query.profile()
        (decision,) = stats["spillJoinDecisions"]
        assert decision["buildSpilled"] == (rows > 1024)
        assert (stats["integerJoinPartitionRows"] >= rows) == (rows > 1024)
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("pair", [False, True])
@pytest.mark.parametrize("case", ["index", "late_null", "too_large", "probe_off", "rows"])
def test_large_payload_index_preserves_order_and_limits(tmp_path: Path, pair: bool, case: str) -> None:
    size = 122880 if case == "too_large" else 81920
    low, high = -(2**31), 2**63 - 1
    keys: list[int | None] = [low + i % 8191 for i in range(size)]
    if case == "late_null":
        keys[-1] = None
    probes: list[int | None] = [low, low + 1, None, low + 8189, low, keys[-2], 35]
    typ = pa.decimal128(22, 4) if pair else pa.date32()
    payload = pa.array(
        [
            None if i % 17 == 0 else Decimal(i - 40000).scaleb(-4) if pair else date(1900, 1, 1) + timedelta(days=i)
            for i in range(size)
        ],
        type=typ,
    )
    build = pa.table({"k": pa.array(keys, pa.int32()), "cost": payload})
    probe = pa.table({"k": pa.array(probes, pa.int32()), "ordinal": range(len(probes))})
    columns = ["k"]
    if pair:
        build = build.append_column("other", pa.array([high - i % 3 for i in range(size)], pa.int64()))
        probe = probe.append_column("other", pa.array([high - i % 3 for i in range(len(probes))], pa.int64()))
        columns.append("other")
    expected = [
        (p, payload[i].as_py())
        for p, k in enumerate(probes)
        if k is not None
        for i, b in enumerate(keys)
        if b == k and (not pair or p % 3 == i % 3)
    ]
    with Session(
        join_strategy="build_right",
        batch_size=4096,
        spill_directory=tmp_path,
        max_memory_bytes=64 << 20,
        max_spill_bytes=1 if case == "index" else 64 << 20,
        max_state_rows=80000 if case == "rows" else 150000,
        batch_join_probe=case != "probe_off",
        reuse_worker=True,
    ) as session:
        lhs = session.createDataFrame(probe)
        rhs = session.createDataFrame(build.to_reader(max_chunksize=4096))
        q = lhs.join(rhs, columns)
        result = q.toArrow()
        assert result["cost"].type == typ
        assert sorted(((r["ordinal"], r["cost"]) for r in result.to_pylist()), key=lambda x: x[0]) == expected
        p = q.profile()
        (decision,) = p["spillJoinDecisions"]
        assert decision["buildRows"] == size - keys.count(None)
        resident = case == "index" or (case == "probe_off" and not pair)
        assert decision["buildSpilled"] == (not resident)
        assert p["bufferedInnerJoinRows"] == (size if resident else 0)
        if resident:
            assert p["spillRuns"] == p["integerJoinPartitionRows"] == p["indexedJoinBuildRows"] == 0
        assert p["peakMemoryBytes"] <= 64 << 20
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("case", ["direct", "small", "nullable"])
def test_exact_row_count_never_substitutes_for_eligible_build_keys(tmp_path: Path, case: str) -> None:
    size = 4096
    keys = [i % 2048 if case != "nullable" or i < 1024 else None for i in range(size)]
    amounts = [None if i % 17 == 0 else Decimal(i).scaleb(-2) for i in range(size)]
    right = pa.table({"k": pa.array(keys, pa.int32()), "cost": pa.array(amounts, pa.decimal128(14, 2))})
    probes = list(range(8192))
    left = pa.table({"k": pa.array(probes, pa.int32()), "seq": probes})
    with Session(
        spill_directory=tmp_path,
        max_spill_bytes=1 if case == "nullable" else 1 << 26,
        batch_size=256 if case == "small" else 1024,
        max_state_rows=2048,
        runtime_join_filters=False,
    ) as session:
        joined = session.createDataFrame(left).join(session.createDataFrame(right), "k")
        result = joined.toArrow()
        actual = list(zip(result["seq"].to_pylist(), result["cost"].to_pylist(), strict=True))
        expected = [(k, amounts[i]) for i, k in enumerate(keys) if k is not None]
        assert sorted(actual, key=lambda item: item[0]) == sorted(expected, key=lambda item: item[0])
        profile = joined.profile()
        (decision,) = profile["spillJoinDecisions"]
        assert decision["right"]["exactRows"] and decision["right"]["rows"] == size
        assert decision["buildSide"] == "right"
        assert decision["buildRows"] == len(expected)
        assert decision["buildSpilled"] == (case != "nullable")
        if case == "nullable":
            assert profile["spillBytesWritten"] == 0
        else:
            assert profile["integerJoinPartitionRows"] == len(probes) + size - (2048 if case == "small" else 0)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
