from __future__ import annotations

import math
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session, Window
from repark_dotnet import functions as F


def test_rows_across_batches_with_ranks_offsets_and_exact_values() -> None:
    with Session(batch_size=2) as session:
        df = session.createDataFrame(
            pa.table(
                {
                    "k": ["b", "a", "a", "a", "a"],
                    "t": [1, 4, 1, 2, 3],
                    "v": pa.array([None, 15, -2, None, 4], pa.decimal128(14, 2)),
                }
            )
        )
        df.createOrReplaceTempView("t")
        order = Window.partitionBy("k").orderBy("t")
        w = order.rowsBetween(-1, 1)
        result = df.select(
            "k",
            "t",
            F.rank().over(order).alias("r"),
            F.lag("v").over(order).alias("prev"),
            F.sum("v").over(w).alias("s"),
            F.avg("v").over(w).alias("a"),
            F.min("v").over(w).alias("lo"),
            F.max("v").over(w).alias("hi"),
            F.count("*").over(w).alias("n"),
            F.count("v").over(w).alias("valid"),
        ).toArrow()
        assert result.column("s").to_pylist() == [Decimal(-2), Decimal(2), Decimal(19), Decimal(19), None]
        assert result.column("a").to_pylist() == [Decimal(-2), Decimal(1), Decimal("9.5"), Decimal("9.5"), None]
        assert result.column("n").to_pylist() == [2, 3, 3, 2, 1]
        assert result.column("valid").to_pylist() == [1, 2, 2, 2, 0]
        assert result.column("lo").to_pylist() == [Decimal(-2), Decimal(-2), Decimal(4), Decimal(4), None]
        assert result.column("hi").to_pylist() == [Decimal(-2), Decimal(4), Decimal(15), Decimal(15), None]
        assert result.column("prev").to_pylist() == [None, Decimal(-2), None, Decimal(4), None]
        assert result.column("r").to_pylist() == [1, 2, 3, 4, 1]
        sql = session.sql(
            "SELECT SUM(v) OVER (PARTITION BY k ORDER BY t ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s FROM t"
        )
        assert sql.toArrow().column("s").equals(result.column("s"))


@pytest.mark.parametrize("desc", [True, False])
@pytest.mark.parametrize("nulls_first", [True, False])
def test_range_peers_nulls_and_extreme_keys(desc: bool, nulls_first: bool) -> None:
    keys = [None, 2**63 - 1, 2, 0, 0, None, -(2**63), -1]
    with Session(batch_size=2) as session:
        df = session.createDataFrame({"k": keys})
        df.createOrReplaceTempView("t")
        direction = "DESC" if desc else "ASC"
        nulls = "NULLS FIRST" if nulls_first else "NULLS LAST"
        order = f"ORDER BY k {direction} {nulls}"
        rows = session.sql(
            f"SELECT k, COUNT(*) OVER ({order} RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) AS n, "
            f"COUNT(*) OVER ({order}) AS cumulative FROM t"
        ).collect()
        for row in rows:
            v = row["k"]
            assert row["cumulative"] == max(i + 1 for i, r in enumerate(rows) if r["k"] == v)
            assert row["n"] == (
                2 if v is None else sum(k is not None and -1 <= (k - v) * (-1 if desc else 1) <= 2 for k in keys)
            )
        w = Window.orderBy("k").rangeBetween(Window.currentRow, Window.unboundedFollowing)
        assert df.select(F.count("*").over(w).alias("n")).collect()[0]["n"] == len(keys)


def test_empty_frames_and_departing_infinities() -> None:
    with Session(batch_size=1) as session:
        df = session.createDataFrame({"k": range(5), "v": [float("inf"), -float("inf"), 1e100, 1.0, 2.0]})
        w = Window.orderBy("k").rowsBetween(-1, 0)
        ahead = Window.orderBy("k").rowsBetween(2, 4)
        rows = df.select(F.sum("v").over(w).alias("s"), F.count("*").over(ahead).alias("n")).collect()
        assert math.isnan(rows[1]["s"])
        assert rows[-1] == {"s": 3.0, "n": 0}
        assert [r["n"] for r in rows] == [3, 2, 1, 0, 0]


def test_window_partition_limits_and_frame_validation(tmp_path: Path) -> None:
    with Session(spill_directory=tmp_path, max_state_rows=4, batch_size=2) as session:
        frame = session.createDataFrame({"k": range(12), "g": [i // 3 for i in range(12)]})
        frame.createOrReplaceTempView("t")
        profile = session.sql("SELECT SUM(k) OVER (PARTITION BY g ORDER BY k) AS s FROM t").profile()
        assert profile["outputRows"] == 12 and profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        with pytest.raises(QueryError, match="Aggregate window"):
            session.sql("SELECT SUM(k) OVER (ORDER BY k) AS s FROM t").collect()
        with pytest.raises(QueryError, match="one integer"):
            session.sql("SELECT AVG(k) OVER (ORDER BY k, g RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t").collect()
        with pytest.raises(ValueError, match="bounds"):
            Window.orderBy("k").rowsBetween(3, -2)
        with pytest.raises(ValueError, match="named column"):
            F.sum(F.col("k") + 1).over(Window.orderBy("k"))
    assert not list(tmp_path.iterdir())


def test_repeated_extrema_split_output_to_fit_budget() -> None:
    text = "a" * 60_000
    with Session(batch_size=120, max_memory_bytes=600_000) as session:
        session.createDataFrame({"k": range(120), "v": [text] + ["z"] * 119}).createOrReplaceTempView("t")
        query = session.sql(
            "SELECT MIN(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS m FROM t"
        )
        with query.iter_batches() as stream:
            batches = list(stream)
        assert len(batches) > 1
        assert max(batch.nbytes for batch in batches) < 600_000
        assert pa.Table.from_batches(batches)["m"].to_pylist() == [text] * 120
        profile = query.profile()
        assert 0 < profile["peakMemoryBytes"] <= 600_000
        assert profile["currentMemoryBytes"] == 0
