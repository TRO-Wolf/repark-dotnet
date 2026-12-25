"""Check routing, multiplicity and replay on generated integer joins."""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import Session
from repark_dotnet.iceberg import NativeCatalog


@pytest.mark.parametrize("wide", [False, True])
@pytest.mark.parametrize("shape", ["strided", "concentrated", "late_skew"])
def test_spill_layout_keeps_signed_keys_and_duplicates(tmp_path: Path, wide: bool, shape: str) -> None:
    key_type = pa.int64() if wide else pa.int32()
    least = -(1 << (63 if wide else 31))
    count = 12 * 1024
    # All regular keys share their low five bits. The second batch is
    # where the input first overflows the row limit.
    keys: list[int | None] = [32 * (i % 4096) - 65_535 for i in range(count)]
    if shape == "concentrated":
        keys[1024:2048] = [1] * 1024
    if shape == "late_skew":
        keys[-4096:] = [1] * 4096
    keys[-5:] = [None, least, -least - 1, least, 0]
    payload = pa.array(
        [
            None if i % 23 == 0 else Decimal(i - 5000).scaleb(-2) if wide else date(1960, 1, 1) + timedelta(days=i)
            for i in range(count)
        ],
        type=pa.decimal128(14, 2) if wide else pa.date32(),
    )
    probes: list[int | None] = [None, least, -least - 1, 0, 1, -65_535, 1, 65_505]
    # Make the right side the preferred build, even with both costs known.
    probes.extend(range(300_000, 330_000))
    left = pa.table({"k": pa.array(probes, key_type), "pos": range(len(probes))})
    right = pa.table({"k": pa.array(keys, key_type), "v": payload})
    expected = [
        (pos, payload[i].as_py())
        for pos, key in enumerate(probes[:8])
        for i, other in enumerate(keys)
        if key is not None and key == other
    ]
    with Session(spill_directory=tmp_path, batch_size=1024, max_state_rows=1024, reuse_worker=True) as session:
        query = session.createDataFrame(left).join(session.createDataFrame(right), "k")
        result = query.toArrow()
        assert result.schema.field("v").type == payload.type
        # A stable sort groups the probe rows while retaining build order for each one.
        actual = zip(result["pos"].to_pylist(), result["v"].to_pylist(), strict=True)
        assert sorted(actual, key=lambda pair: pair[0]) == expected
        profile = query.profile()
        (decision,) = profile["spillJoinDecisions"]
        assert decision["buildRows"] == count - 1
        assert decision["spillPartitions"] == (8 if shape == "concentrated" else 16)
        if shape == "late_skew":
            assert profile["indexedJoinBuildRows"] < count - 4096
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("shape", "memory_mib", "max_rows", "partitions"),
    [
        ("balanced", 6, 1_000_000, 8),  # Too little replay space even with sixteen.
        ("balanced", 8, 1_000_000, 16),
        ("balanced", 10, 1_000_000, 16),  # Must include the second key in the charge.
        ("balanced", 12, 1_000_000, 8),
        ("balanced", 32, 5120, 8),  # A row limit alone only expands a single key.
        ("concentrated", 8, 1_000_000, 8),
        ("late_skew", 8, 1_000_000, 16),
    ],
)
def test_compound_keys_expand_only_when_replay_memory_and_sample_allow(
    tmp_path: Path, shape: str, memory_mib: int, max_rows: int, partitions: int
) -> None:
    count = 65_536
    # Only the second key distributes rows across partitions.
    first = [-1] * count
    second: list[int | None] = [i % 8192 for i in range(count)]
    if shape == "concentrated":
        second[: count // 2] = [17] * (count // 2)
    if shape == "late_skew":
        second[-16_384:] = [17] * 16_384
    second[-1] = None
    days = pa.array([None if i % 29 == 0 else i for i in range(count)], type=pa.date32())
    probes = [(-1, 17), (-1, 17), (0, 17), (-1, 0), (-1, None), (-1, 8191)]
    # Give the planner a larger probe input while checking a known set of matches.
    left = pa.table(
        {
            "k": pa.array([a for a, _ in probes] + [0] * 120_000, pa.int32()),
            "j": pa.array([b for _, b in probes] + list(range(120_000)), pa.int64()),
            "pos": range(len(probes) + 120_000),
        }
    )
    right = pa.table({"k": pa.array(first, pa.int32()), "j": pa.array(second, pa.int64()), "v": days})
    expected = [
        (pos, days[i].as_py())
        for pos, (k, j) in enumerate(probes)
        for i, other in enumerate(second)
        if k == -1 and j is not None and j == other
    ]
    with Session(
        spill_directory=tmp_path, batch_size=4096, max_memory_bytes=memory_mib << 20, max_state_rows=max_rows
    ) as session:
        query = session.createDataFrame(left).join(session.createDataFrame(right), ["k", "j"])
        result = query.toArrow()
        assert result.schema.field("v").type == days.type
        assert (
            sorted(zip(result["pos"].to_pylist(), result["v"].to_pylist(), strict=True), key=lambda p: p[0]) == expected
        )
        profile = query.profile()
        (decision,) = profile["spillJoinDecisions"]
        assert decision["buildRows"] == count - 1
        assert decision["spillPartitions"] == partitions
        if shape == "late_skew":
            assert profile["indexedJoinBuildRows"] < count - 16_384
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_spill_keeps_iceberg_snapshot_when_build_count_is_unknown(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path / "warehouse", write_namespaces=["lab"])
    catalog.create_namespace("lab")
    name = "local.lab.orders"
    spill = tmp_path / "spill"
    spill.mkdir()
    count = 65_536
    days = pa.array(range(count), type=pa.date32())
    build = pa.table({"k": [i % 8192 for i in range(count)], "day": days})
    with (
        Session() as writer,
        Session(spill_directory=spill, batch_size=4096, max_memory_bytes=8 << 20) as reader,
    ):
        writer.register_catalog("local", catalog)
        reader.register_catalog("local", catalog)
        start = writer.createDataFrame(build).write.iceberg(
            name, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        probe = reader.createDataFrame({"k": [7, 7, 8192]})
        pinned = probe.join(reader.table(name), "k")
        extra = pa.table({"k": [8192], "day": pa.array([count], type=pa.date32())})
        writer.createDataFrame(extra).write.iceberg(
            name, mode="append", expected_snapshot_id=start.snapshot_id, commit_id=uuid4()
        )
        expected = sorted([days[i].as_py() for i in range(7, count, 8192)] * 2)
        for query, additions in [(pinned, []), (probe.join(reader.table(name), "k"), extra["day"].to_pylist())]:
            assert sorted(query.toArrow()["day"].to_pylist()) == expected + additions
            profile = query.profile()
            (decision,) = profile["spillJoinDecisions"]
            assert decision["right"] is None
            assert decision["buildRows"] == count + len(additions)
            assert decision["spillPartitions"] == 8
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(spill.iterdir())
