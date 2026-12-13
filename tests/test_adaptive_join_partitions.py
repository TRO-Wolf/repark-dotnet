"""Check routing, multiplicity and replay on generated integer joins."""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from qengine import Session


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
