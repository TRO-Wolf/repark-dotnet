"""Distinct counts over clustered Arrow inputs with bounded sort buffers."""

from collections import Counter
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session

_QUERY = "SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT v, k FROM events) AS pairs GROUP BY k"


def _pairs() -> list[tuple[int | None, int | None]]:
    # The first group is null. The last group of each full 64-row buffer
    # continues in the next buffer, with duplicate values on both sides.
    return [(k, v) for k in (None, *range(-50, 149)) for v in (None, 2, -1, 0, 2, None, -1)]


def _register(session: Session, pairs: list[tuple[int | None, int | None]]) -> None:
    table = pa.table(
        {
            "k": pa.array([k for k, _ in pairs], pa.int64()),
            "v": pa.array([v for _, v in pairs], pa.int64()),
        }
    )
    session.createDataFrame(table.to_reader(max_chunksize=23)).createOrReplaceTempView("events")


@pytest.mark.parametrize(
    "layout", ["sorted", "wide", "late_null", "widen", "split", "disabled", "direct_off", "sort_off"]
)
def test_replay_verifies_all_groups_before_output(tmp_path: Path, layout: str) -> None:
    pairs = _pairs()
    if layout == "late_null":
        pairs.extend([(None, None), (None, 4), (-41, 3)])
    elif layout == "widen":
        pairs.append(((1 << 63) - 1, -(1 << 63)))
    elif layout == "split":
        pairs.extend((150, i % 101) for i in range(990))
    expected = Counter(key for key, _ in set(pairs))
    with Session(
        spill_directory=tmp_path,
        max_state_rows=64,
        batch_size=13,
        max_memory_bytes=4 << 20,
        execution_parallelism=2,
        clustered_distinct_count=layout != "disabled",
        direct_pair_reduction=layout != "direct_off",
        clustered_pair_sort=layout != "sort_off",
        narrow_pair_spill=layout != "wide",
        reuse_worker=True,
    ) as session:
        _register(session, pairs)
        frame = session.sql(_QUERY)
        result = frame.toArrow()
        assert result.num_rows == len(expected)
        assert result.schema.field("k").type == result.schema.field("n").type == pa.int64()
        assert {row["k"]: row["n"] for row in result.to_pylist()} == expected
        assert all(batch.num_rows <= 13 for batch in result.to_batches())
        profile = frame.profile()
        assert profile["typedDistinctCountRows"] == profile["distinctCountInputRows"] == len(pairs)
        assert profile["distinctCountUniqueRows"] == len(set(pairs))
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        assert 0 < profile["peakMemoryBytes"] <= 4 << 20
        if layout in ("sorted", "wide"):
            assert profile["replayedPairRows"] == len(pairs)
            assert profile["narrowedPairSpillRows"] == (0 if layout == "wide" else len(pairs))
            assert profile["spillRuns"] == 1
        else:
            assert profile["replayedPairRows"] == 0
            assert profile["spillRuns"] >= 2
        with frame.iter_batches() as batches:
            first = next(batches)
        assert first.num_rows and first.column("n").to_pylist()[0] == expected[first.column("k")[0].as_py()]
    assert not list(tmp_path.iterdir())


def test_partial_ipc_run_is_removed_after_quota_error(tmp_path: Path) -> None:
    with Session(
        spill_directory=tmp_path, max_state_rows=64, batch_size=13, max_spill_bytes=4096, reuse_worker=True
    ) as session:
        _register(session, _pairs())
        with pytest.raises(QueryError, match="maxSpillBytes"):
            session.sql(_QUERY).limit(1).collect()
        assert not list(tmp_path.iterdir())
        assert session.sql("SELECT 42 AS n").collect() == [{"n": 42}]


def test_variable_groups_cross_odd_sized_buffers_and_ipc_pages(tmp_path: Path) -> None:
    # Exercise the short and long value sorts. No trailing group is larger
    # than half a buffer. Most keys span several 17-row IPC pages.
    values = (None, -(1 << 63), 0, 7, None, (1 << 63) - 1, 7, -1)
    pairs: list[tuple[int | None, int | None]] = [
        (size - 32, values[(i + size) % len(values)]) for size in range(1, 64) for i in range(size)
    ]
    expected = Counter(key for key, _ in set(pairs))
    with Session(
        spill_directory=tmp_path,
        max_state_rows=127,
        batch_size=17,
        narrow_pair_spill=False,
        reuse_worker=True,
    ) as session:
        for ordered in (True, False):
            # Adding a duplicate of the earliest tuple to the end must force
            # a merge while preserving exactly the same counts.
            _register(session, pairs if ordered else [*pairs, pairs[0]])
            frame = session.sql(_QUERY)
            rows = frame.collect()
            assert len(rows) == len(expected)
            assert {row["k"]: row["n"] for row in rows} == expected
            profile = frame.profile()
            assert profile["replayedPairRows"] == (len(pairs) if ordered else 0)
            assert profile["distinctCountUniqueRows"] == len(set(pairs))
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
