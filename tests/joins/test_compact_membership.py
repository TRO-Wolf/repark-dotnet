"""Spill-capable integer membership retains distinct keys across build batches."""

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("how", ["left_semi", "left_anti"])
@pytest.mark.parametrize("wide", [False, True])
@pytest.mark.parametrize("case", ["resident", "spill", "disabled", "empty"])
def test_compact_membership_preserves_nulls_and_probe_multiplicity(
    tmp_path: Path, how: str, wide: bool, case: str
) -> None:
    width = pa.int64() if wide else pa.int32()
    low = -(1 << (width.bit_width - 1))
    high = -low - 1
    # Fill the set exactly. Repeated keys are legal even at the cap.
    keys: list[int | None] = [None, low, 0, -1, high, 0, None, low] * 4
    if case == "spill":
        keys += [0, 1, 1, 2, low, -1, 3, None, 1, 2, 2, high]
    elif case == "empty":
        keys = [None] * 9
    probes: list[int | None] = [0, None, low, high, 1, 2, 3, 4, 5, 0, None, 1, -1, low] * 3
    left = pa.table({"ordinal": range(len(probes)), "k": pa.array(probes, width)})
    right = pa.table({"unused": range(len(keys)), "k": pa.array(keys, width)})
    with Session(
        max_state_rows=4,
        batch_size=7,
        max_memory_bytes=8 << 20,
        spill_directory=tmp_path,
        compact_key_join=case != "disabled",
        reuse_worker=True,
    ) as session:
        lhs = session.createDataFrame(left.to_reader(max_chunksize=5))
        rhs = session.createDataFrame(right.to_reader(max_chunksize=6))
        query = lhs.join(rhs, "k", how)
        result = query.toArrow()
        assert result.column_names == ["k", "ordinal"]
        assert result.schema.field("k").type == width
        expected = [
            {"k": key, "ordinal": index}
            for index, key in enumerate(probes)
            if (key is not None and key in keys) == (how == "left_semi")
        ]
        assert result.sort_by("ordinal").to_pylist() == expected
        stats = query.profile()
        assert stats["compactKeyBuildRows"] == (4 if case == "resident" else 0)
        assert (stats["spillRuns"] > 0) == (case in ("spill", "disabled"))
        if case == "resident":
            assert result.to_pylist() == expected
            assert stats["compactKeyProbeRows"] == len(probes)
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_compact_membership_honors_disk_limit_after_duplicate_prefix(tmp_path: Path) -> None:
    with Session(spill_directory=tmp_path, batch_size=8, max_state_rows=4, max_spill_bytes=1) as session:
        lhs = session.createDataFrame({"k": [1, 1, 8, None]})
        keys = [0, -1, 1, 2] * 12
        assert lhs.join(session.createDataFrame({"k": keys}), "k", "left_semi").count() == 2
        with pytest.raises(QueryError, match="maxSpillBytes") as error:
            lhs.join(session.createDataFrame({"k": [*keys, 8, 1, 8]}), "k", "left_anti").collect()
        assert error.value.code == "resource_limit"
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("how", ["left_semi", "left_anti"])
def test_membership_resumes_with_duplicates_after_memory_refusal(tmp_path: Path, how: str) -> None:
    keys = [*range(5000), 0, 0, 4999, *range(5000, 5200)]
    probes = [None, -1, 0, 0, 1, 4799, 4999, 5050, 5199, 5200]
    expected = [i for i, key in enumerate(probes) if (key is not None and 0 <= key < 5200) == (how == "left_semi")]
    with Session(batch_size=127, max_state_rows=10000, max_memory_bytes=64 << 10, spill_directory=tmp_path) as session:
        lhs = session.createDataFrame({"k": probes, "seq": range(len(probes))})
        rhs = session.createDataFrame({"k": keys})
        query = lhs.join(rhs, "k", how)
        assert sorted(query.toArrow()["seq"].to_pylist()) == expected
        stats = query.profile()
        assert stats["arrowScans"] == 2 and stats["arrowRowsRead"] == len(keys) + len(probes)
        assert stats["compactKeyBuildRows"] == 0 and stats["spillRuns"] > 0
        assert stats["peakMemoryBytes"] <= 64 << 10
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
        with query.iter_batches() as batches:
            assert next(batches).num_rows > 0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("compact", [True, False])
def test_unique_inner_output_respects_the_same_limit(tmp_path: Path, compact: bool) -> None:
    with Session(
        spill_directory=tmp_path,
        max_memory_bytes=128 << 10,
        batch_size=64,
        compact_key_join=compact,
        reuse_worker=True,
    ) as session:
        session.createDataFrame({"k": [1, 1, 2]}).createOrReplaceTempView("r")
        right = session.sql("SELECT DISTINCT k FROM r")
        left = session.createDataFrame({"k": [1, 7, 2], "text": ["界" * 100_000, "miss", "ok"]})
        with pytest.raises(QueryError, match="Join output buffer exceeded maxMemoryBytes") as error:
            left.join(right, "k").profile()
        assert error.value.code == "resource_limit"
        small = session.createDataFrame({"k": [1, 7, 2], "text": ["one", "miss", "two"]})
        query = small.join(right, "k")
        assert query.toArrow()["text"].to_pylist() == ["one", "two"]
        profile = query.profile()
        assert profile["compactKeyBuildRows"] == (2 if compact else 0)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())
