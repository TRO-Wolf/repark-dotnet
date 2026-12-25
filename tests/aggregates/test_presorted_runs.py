"""End-to-end ordering and fallback checks on generated Arrow batches."""

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import Session


@pytest.mark.parametrize("inversion", [None, 21, 63])
def test_mixed_keys_keep_encounter_order_across_spill_runs(tmp_path: Path, inversion: int | None) -> None:
    # Every run overlaps. A tie spanning a spill must preserve encounter order.
    words = ["", "a", "a\0", "aé", "a\ue000", "a𐀀", "a😀", None]
    block = [(word, n) for word in words for n in (3, 3, 2, 1, 1, 0, -1, -2)]
    rows = block * 3
    if inversion is not None:
        # Break only the second run, either at a batch boundary or on its last row.
        rows[64 + inversion] = ("", 100)
    table = pa.table({"id": range(len(rows)), "word": [w for w, _ in rows], "n": [n for _, n in rows]})

    def order(i: int) -> tuple[bool, bytes, int]:
        word, n = rows[i]
        return (word is None, (word or "").encode("utf-8"), -n)

    with Session(batch_size=17, max_state_rows=64, spill_directory=tmp_path) as session:
        session.createDataFrame(table.to_reader(max_chunksize=17)).createOrReplaceTempView("events")
        query = session.sql("SELECT id, word, n FROM events ORDER BY word ASC NULLS LAST, n DESC")
        assert query.toArrow().column("id").to_pylist() == sorted(range(len(rows)), key=order)
        profile = query.profile()
        assert profile["presortedRunRows"] == (192 if inversion is None else 128)
        assert profile["spillRuns"] > 1
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("limit", [None, 23])
def test_mixed_numeric_and_utf8_keys_preserve_ties_and_nulls(tmp_path: Path, limit: int | None) -> None:
    rows = [
        (count, word, size)
        for count in (None, 0, -(2**63), 2**63 - 1)
        for word in ("a😀", "a\ue000", None, "a𐀀", "a", "a😁")
        for size in (2**31 - 1, None, -(2**31), 2**31 - 1)
    ] * 2
    data = pa.table(
        {
            "id": range(len(rows)),
            "n": [n for n, _, _ in rows],
            "word": [w for _, w, _ in rows],
            "size": pa.array([s for _, _, s in rows], type=pa.int32()),
        }
    )

    def order(i: int) -> tuple[bool, int, bool, bytes, bool, int]:
        n, word, size = rows[i]
        return (n is None, -(n or 0), word is not None, (word or "").encode(), size is None, size or 0)

    query = "SELECT id, n, word, size FROM events ORDER BY n DESC NULLS LAST, word NULLS FIRST, size NULLS LAST"
    if limit is not None:
        query += f" LIMIT {limit}"
    for spill in (None, tmp_path):
        with Session(batch_size=13, max_state_rows=37 if spill else 256, spill_directory=spill) as session:
            session.createDataFrame(data).createOrReplaceTempView("events")
            result = session.sql(query)
            assert result.toArrow().column("id").to_pylist() == sorted(range(len(rows)), key=order)[:limit]
            profile = result.profile()
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
            if spill:
                assert profile["spillRuns"] > 1
    assert not list(tmp_path.iterdir())
