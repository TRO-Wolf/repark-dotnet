"""Arrow probe packing and fixed-width payload replay on disposable runs."""

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("pair", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
def test_spilled_integer_keys_keep_exact_payload_order(tmp_path: Path, pair: bool, enabled: bool) -> None:
    size = 8192
    keys = ["key", "second"] if pair else ["key"]
    integers = [-(2**63), 2**63 - 1, *range(2, size)]
    secondary = [i % 7 - 3 for i in range(size)]
    values = [None if i % 11 == 0 else Decimal(10**35 + i) for i in range(2 * size)]
    right = pa.table(
        {
            "key": pa.array([*integers, None, *integers, 2], pa.int64()),
            "second": pa.array([*secondary, 0, *secondary, None], pa.int32()),
            "amount": pa.array([*values[:size], 999, *values[size:], 777], pa.decimal128(38, 0)),
        }
    )
    left = pa.table(
        {
            "key": pa.array([*integers, None, -1, 0], pa.int64()),
            "second": pa.array([*secondary, 0, 1, None], pa.int32()),
            "position": range(size + 3),
            "text": [None if i % 5 == 0 else f"貨物 {i}" for i in range(size + 3)],
            "keep": [i % 3 == 0 for i in range(size + 3)],
        }
    )
    if not pair:
        left = left.drop(["second"])
        right = right.drop(["second"]).slice(0, 2 * size + 1)
    with Session(
        batch_size=2048,
        max_state_rows=4096,
        max_memory_bytes=32 << 20,
        spill_directory=tmp_path,
        batch_join_probe=enabled,
        join_strategy="build_right",
        reuse_worker=True,
    ) as session:
        lhs = session.createDataFrame(left.to_reader(max_chunksize=31))
        rhs = session.createDataFrame(right)
        query = lhs.join(rhs, keys)
        result = query.toArrow()
        assert result.schema.field("amount").type == pa.decimal128(38, 0)
        # Preserve build order for repeated keys, even across frames. Partition
        # order itself may vary by process for a two-column key.
        rows = sorted(result.to_pylist(), key=lambda row: row["position"])
        assert len(rows) == 2 * size
        for offset, row in enumerate(rows):
            i = offset // 2
            assert row["position"] == i and row["key"] == integers[i]
            assert row["amount"] == values[i + size * (offset % 2)]
            assert row["text"] == (None if i % 5 == 0 else f"貨物 {i}")
            assert row["keep"] == (i % 3 == 0)
        stats = query.profile()
        assert stats["indexedJoinBuildRows"] == (size * 2 if enabled else 0)
        if not enabled:
            assert stats["reusedJoinIndexRows"] == 0
        elif not pair:
            assert 0 < stats["reusedJoinIndexRows"] < stats["indexedJoinBuildRows"]
        assert stats["packedJoinProbeRows"] > 0 and stats["joinProbeBatchesSaved"] > 0
        assert stats["arrowJoinProbeRows"] >= size
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        assert 0 < stats["peakMemoryBytes"] <= 32 << 20
        with query.iter_batches() as stream:
            first = next(stream)
        assert first.num_rows and first.column("amount").type == pa.decimal128(38, 0)
    assert not list(tmp_path.iterdir())


def test_spilled_join_releases_runs_after_disk_quota(tmp_path: Path) -> None:
    with Session(
        batch_size=1024,
        spill_directory=tmp_path,
        join_strategy="build_right",
        max_state_rows=4096,
        max_spill_bytes=1,
        reuse_worker=True,
    ) as session:
        lhs = session.createDataFrame({"k": range(200)})
        rhs = session.createDataFrame({"k": range(10000), "v": range(10000)})
        with pytest.raises(QueryError, match="maxSpillBytes"):
            lhs.join(rhs, "k").collect()
        assert session.sql("SELECT 1 AS ok").collect() == [{"ok": 1}]
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "kind",
    [
        "int32",
        "int64",
        "date32",
        "float32",
        "float64",
        "timestamp",
        "string",
        "two_columns",
        "left",
        "left_disabled",
        "left_date",
        "small_budget",
    ],
)
def test_spill_replay_widths_and_fallbacks(tmp_path: Path, kind: str) -> None:
    size = 8192
    left_join = kind in ("left", "left_disabled", "left_date")
    dtype = {
        "date32": pa.date32(),
        "left_date": pa.date32(),
        "timestamp": pa.timestamp("ns", tz="UTC"),
        "float32": pa.float32(),
        "float64": pa.float64(),
        "int64": pa.int64(),
        "string": pa.string(),
    }.get(kind, pa.int32())
    values = [None if i % 13 == 0 else i - size // 2 for i in range(size)]
    raw = pa.array(values, pa.int64() if kind == "timestamp" else pa.int32()).cast(dtype)
    right = pa.table({"k": pa.array(range(size), pa.int32()), "value": raw})
    if kind == "two_columns":
        right = right.append_column("second", raw)
    left = pa.table({"k": pa.array([*range(1024), size, None], pa.int32())})
    limit = (3 if kind == "small_budget" else 32) << 20
    with Session(
        batch_size=1024,
        max_state_rows=4096,
        max_memory_bytes=limit,
        batch_join_probe=kind != "left_disabled",
        spill_directory=tmp_path,
        join_strategy="build_right",
    ) as session:
        lhs = session.createDataFrame(left.to_reader(max_chunksize=19))
        how = "left" if left_join else "inner"
        query = lhs.join(session.createDataFrame(right), "k", how)
        result = query.toArrow().sort_by("k")
        assert result.schema.field("value").type == dtype
        assert result.num_rows == (1026 if left_join else 1024)
        assert result["value"].slice(0, 1024).combine_chunks().equals(raw.slice(0, 1024))
        if left_join:
            assert result.schema.field("value").nullable
            assert result["value"].slice(1024).null_count == 2
        if kind == "two_columns":
            assert result["second"].equals(result["value"])
        stats = query.profile()
        if kind in ("left_disabled", "left_date", "string", "two_columns"):
            assert stats["indexedJoinBuildRows"] == 0
        elif kind != "small_budget":
            assert stats["indexedJoinBuildRows"] == size
        if left_join:
            assert stats["reusedJoinIndexRows"] == 0
        if left_join or kind == "small_budget":
            assert stats["packedJoinProbeRows"] == stats["joinProbeBatchesSaved"] == 0
        assert stats["spillRuns"] > 0 and stats["peakMemoryBytes"] <= limit
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_single_skewed_key_keeps_block_replay(tmp_path: Path) -> None:
    # A single key still exceeds the original partition admission limit.
    size = 5000
    with Session(
        batch_size=1024,
        max_state_rows=4096,
        max_memory_bytes=16 << 20,
        spill_directory=tmp_path,
        join_strategy="build_right",
    ) as session:
        left = session.createDataFrame({"k": [None, 7, 8], "label": ["null", "hit", "miss"]})
        right = session.createDataFrame({"k": [7] * size, "token": range(size)})
        query = left.join(right, "k")
        result = query.toArrow()
        assert result["token"].to_pylist() == list(range(size))
        assert result["label"].to_pylist() == ["hit"] * size
        stats = query.profile()
        assert stats["indexedJoinBuildRows"] == 0
        assert stats["arrowJoinProbeRows"] == size
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("size", "kind", "memory_mib", "indexed"),
    [
        (65_536, "date", 256, True),
        (65_537, "date", 256, True),
        (131_072, "long", 256, True),
        (131_073, "date", 256, True),
        # Ordinary replay must fit before the typed index is considered.
        (262_144, "date", 256, False),
        (262_144, "date", 512, True),
        (262_145, "date", 512, False),
        (65_537, "int", 256, False),
        (65_537, "disabled", 256, False),
        (65_537, "date", 32, False),
    ],
)
def test_larger_date_replay_respects_partition_and_budget_limits(
    tmp_path: Path, size: int, kind: str, memory_mib: int, indexed: bool
) -> None:
    # The last row has its own partition. The rest share one partition
    # and deliberately repeat keys across page boundaries.
    field = pa.int64() if kind == "long" else pa.int32()
    keys = [(i % 8192) * 8 for i in range(size)] + [1]
    values = [None if i % 13 == 0 else i - 40000 for i in range(size + 1)]
    days = pa.array(values, pa.int32())
    right = pa.table({"k": pa.array(keys, field), "value": days if kind == "int" else days.cast(pa.date32())})
    probes = [0, 8, 0, None, 16, -8, 8 * 8191]
    left = pa.table({"k": pa.array(probes, field), "id": range(len(probes))})
    expected = [(i, value) for i, key in enumerate(probes) for k, value in zip(keys, values, strict=True) if k == key]
    limit = memory_mib << 20
    with Session(
        join_strategy="build_right",
        batch_size=4096,
        max_state_rows=size,
        max_memory_bytes=limit,
        spill_directory=tmp_path,
        batch_join_probe=kind != "disabled",
        reuse_worker=True,
    ) as session:
        query = session.createDataFrame(left).join(session.createDataFrame(right.to_reader(max_chunksize=4096)), "k")
        out = query.toArrow()
        assert out["value"].type == right["value"].type
        actual = zip(out["id"].to_pylist(), out["value"].cast(pa.int32()).to_pylist(), strict=True)
        assert sorted(actual, key=lambda row: row[0]) == expected
        p = query.profile()
        assert p["indexedJoinBuildRows"] == (size if indexed else 0)
        assert p["reusedJoinIndexRows"] == 0
        assert p["spillRuns"] > 0
        assert 0 < p["peakMemoryBytes"] <= limit
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("width", [32, 64])
@pytest.mark.parametrize("case", ["ordinary", "null_key", "skew", "small_pages"])
def test_spilled_key_counts_preserve_duplicates_and_probe_order(tmp_path: Path, width: int, case: str) -> None:
    field = pa.int32() if width == 32 else pa.int64()
    minimum = -(2 ** (width - 1))
    keys: list[int | None] = [minimum + i % 2048 for i in range(8192)]
    if case == "null_key":
        # A null before the row cap forces scalar staging of the prefix.
        keys[1500] = None
    if case == "skew":
        # One indivisible key is larger than the replay limit.
        keys = [minimum] * 3073
    probes = [minimum, None, minimum + 1500, minimum + 7, minimum, 2, minimum + 2047, minimum + 7]
    left = pa.table({"ordinal": range(len(probes)), "k": pa.array(probes, field), "text": ["π", None] * 4})
    right = pa.table({"k": pa.array(keys, field)})
    expected = sorted(i for i, k in enumerate(probes) if k is not None for _ in range(keys.count(k)))
    outputs: list[pa.Table] = []
    for counted in (False, True):
        with Session(
            batch_size=128 if case == "small_pages" else 1024,
            max_state_rows=2048,
            max_memory_bytes=8 << 20,
            runtime_join_filters=False,
            join_strategy="build_right",
            spill_directory=tmp_path,
            compact_join_replay=counted,
        ) as session:
            joined = session.createDataFrame(left).join(session.createDataFrame(right), "k")
            outputs.append(joined.toArrow())
            assert sorted(outputs[-1]["ordinal"].to_pylist()) == expected
            profile = joined.profile()
            assert profile["spillRuns"] > 0
            assert profile["compactReplayBuildRows"] == 0
            if case == "skew" or not counted:
                assert profile["countedReplayBuildRows"] == 0
            else:
                assert profile["countedReplayBuildRows"] >= 512
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
            assert profile["peakMemoryBytes"] <= 8 << 20
        assert not list(tmp_path.iterdir())
    assert outputs[0].equals(outputs[1])
