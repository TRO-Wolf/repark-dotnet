"""One-key dimension joins on the installed spill-capable engine."""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session


def dimension(shape: str, null_key: bool) -> pa.Table:
    rows = range(192)
    key = pa.array([None if null_key and i == 175 else i % 32 - 16 for i in rows], pa.int64())
    names = pa.array([None if i % 9 == 0 else f"region-東京-{i}" for i in rows], pa.string())
    codes = pa.array([None if i % 11 == 0 else -(2**31) + i for i in rows], pa.int32())
    if shape == "integer":
        return pa.table({"region": codes, "k": key})
    if shape == "text":
        return pa.table({"k": key, "name": names})
    if shape == "other":
        return pa.table({"k": key, "region": codes, "score": pa.array(rows, pa.float64())})
    return pa.table(
        {
            "name": names,
            "k": key,
            "region": codes,
            "amount": pa.array([Decimal(i - 100).scaleb(-3) for i in rows], pa.decimal128(18, 3)),
            "day": pa.array([date(1969, 12, 1) + timedelta(days=i) for i in rows], pa.date32()),
            "id": pa.array([2**63 - 1 - i for i in rows], pa.int64()),
        }
    )


@pytest.mark.parametrize("shape", ["integer", "text", "mixed", "other"])
@pytest.mark.parametrize("case", ["resident", "null_key", "capacity"])
def test_dimension_matches_staging(tmp_path: Path, shape: str, case: str) -> None:
    right = dimension(shape, case == "null_key")
    left = pa.table({"k": [None, -16, 0, -1, 15, -1, 64], "probe": range(7)})

    def run(enabled: bool) -> pa.Table:
        with Session(
            batch_size=64,
            join_strategy="build_right",
            spill_directory=tmp_path,
            max_state_rows=95 if case == "capacity" else 192,
            max_memory_bytes=8 << 20,
            arrow_join_spill=enabled,
        ) as session:
            a = session.createDataFrame(left)
            b = session.createDataFrame(right.to_reader(max_chunksize=64))
            frame = a.join(b, "k")
            table = frame.toArrow().sort_by("probe")
            metrics = frame.profile()
            (decision,) = metrics["spillJoinDecisions"]
            assert decision["buildRows"] == 192 - int(case == "null_key")
            assert decision["buildSpilled"] == (case == "capacity")
            buffered = enabled and shape != "other" and case == "resident"
            assert metrics["bufferedInnerJoinRows"] == (192 if buffered else 0)
            assert metrics["currentMemoryBytes"] == metrics["currentSpillBytes"] == 0
            return table

    expected = run(False)
    assert len(expected) == 30 - 2 * int(case == "null_key")
    assert run(True).equals(expected)
    assert not list(tmp_path.iterdir())


def test_refused_dimension_spill_cleans_up(tmp_path: Path) -> None:
    with Session(
        batch_size=64, join_strategy="build_right", spill_directory=tmp_path, max_state_rows=95, max_spill_bytes=1
    ) as session:
        a = session.createDataFrame(pa.table({"k": [-1, 0]}))
        b = session.createDataFrame(dimension("mixed", False).to_reader(max_chunksize=64))
        with pytest.raises(QueryError, match="maxSpillBytes"):
            a.join(b, "k").collect()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("cap", [64, 65])
def test_filtered_left_build_can_end_with_one_selected_row(tmp_path: Path, cap: int) -> None:
    # The first two groups yield 32 scattered matches each. The third yields
    # an Arrow slice with a single row, pinning its original batch.
    rows = range(192)
    left = pa.table(
        {
            "id": rows,
            "k": [i % 32 for i in rows],
            "label": [None if i % 7 == 0 else f"東京-{i}" for i in rows],
            "flag": [int(i <= 128 and i % 2 == 0) for i in rows],
        }
    )
    right = pa.table({"k": [i % 32 for i in range(512)], "probe": range(512)})
    pq.write_table(left, tmp_path / "left.parquet", row_group_size=64)
    pq.write_table(right, tmp_path / "right.parquet", row_group_size=64)
    spill = tmp_path / "spill"
    spill.mkdir()

    def run(enabled: bool) -> pa.Table:
        with Session(batch_size=64, max_state_rows=cap, spill_directory=spill, arrow_join_spill=enabled) as session:
            session.read.parquet(tmp_path / "left.parquet").createOrReplaceTempView("items")
            session.read.parquet(tmp_path / "right.parquet").createOrReplaceTempView("facts")
            frame = session.sql(
                "SELECT id, k, label, probe FROM (SELECT id, k, label FROM items WHERE flag = 1) AS i "
                "JOIN facts USING (k)"
            )
            table = frame.toArrow()
            profile = frame.profile()
            (decision,) = profile["spillJoinDecisions"]
            assert decision["buildSide"] == "left"
            assert decision["buildRows"] == 65
            assert decision["buildSpilled"] == (cap < 65)
            assert profile["bufferedInnerJoinRows"] == (65 if enabled and cap == 65 else 0)
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        assert not list(spill.iterdir())
        return table.sort_by([("probe", "ascending"), ("id", "ascending")])

    expected = run(False)
    assert len(expected) == 65 * 16
    assert run(True).equals(expected)
