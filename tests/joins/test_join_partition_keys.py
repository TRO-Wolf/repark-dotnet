"""Spill partway through a batch, then probe keys from both sides of the boundary."""

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session


@pytest.mark.parametrize(
    ("kind", "how"),
    [
        ("int32", "inner"),
        ("int64", "inner"),
        ("pair", "inner"),
        ("pair", "left"),
        ("pair", "left_anti"),
        ("reversed", "left_semi"),
        ("mixed", "inner"),
        ("triple", "inner"),
    ],
)
def test_partition_keys_match_scalar_spill(tmp_path: Path, kind: str, how: str) -> None:
    columns = {
        "int32": ["i"],
        "int64": ["l"],
        "pair": ["i", "l"],
        "reversed": ["l", "i"],
        "mixed": ["i", "s"],
        "triple": ["i", "l", "i2"],
    }[kind]

    def long_key(n: int | None) -> int | None:
        if n is None or n == 9:
            return None
        # 99 is absent. XOR both words to collide with 0 under Int64.GetHashCode.
        if n == 99:
            return 3 ^ ((1 << 32) | 1)
        return (n << 32) ^ 3

    def keys(rows: list[int | None]) -> pa.Table:
        return pa.table(
            {
                "i": pa.array(rows, pa.int32()),
                "l": pa.array([long_key(n) for n in rows], pa.int64()),
                "i2": pa.array(rows, pa.int32()),
                "s": [None if n is None else f"鍵 {n}" for n in rows],
            }
        ).select(columns)

    rows: list[int | None] = [-(1 << 31), -3, -1, 0, 1, 9, 55, 99, -3, None]
    build: list[int | None] = [-(1 << 31), -3, *range(-16, 64), None]
    left = keys(rows).append_column("position", pa.array(range(len(rows))))
    right = keys(build).append_column("payload", pa.array(range(len(build))))

    def run(arrow: bool) -> pa.Table:
        with Session(
            max_state_rows=13,
            batch_size=29,
            join_strategy="build_right",
            arrow_join_spill=arrow,
            spill_directory=tmp_path,
            reuse_worker=True,
        ) as session:
            lhs = session.createDataFrame(left.to_reader(max_chunksize=3))
            rhs = session.createDataFrame(right.to_reader(max_chunksize=23))
            query = lhs.join(rhs, columns, how)
            result = query.toArrow().sort_by("position")
            stats = query.profile()
            assert stats["spillRuns"] > 0
            assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
            assert (stats["arrowJoinPartitionRows"] > 0) is arrow
            typed = arrow and kind not in ("mixed", "triple")
            assert stats["integerJoinPartitionRows"] == (stats["arrowJoinPartitionRows"] if typed else 0)
        assert not list(tmp_path.iterdir())
        return result

    expected = run(False)
    actual = run(True)
    assert actual.num_rows > 0
    assert actual.equals(expected, check_metadata=True)
