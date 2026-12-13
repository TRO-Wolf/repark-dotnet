"""Generated Arrow inputs for resident left joins and mid-stream fallback."""

from pathlib import Path

import pyarrow as pa
import pytest
from qengine import Session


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
