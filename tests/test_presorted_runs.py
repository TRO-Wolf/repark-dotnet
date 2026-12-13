"""End-to-end ordering and fallback checks on generated Arrow batches."""

from pathlib import Path

import pyarrow as pa
import pytest
from qengine import Session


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
