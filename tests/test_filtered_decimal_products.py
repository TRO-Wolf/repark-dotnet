"""Exact arithmetic and error behavior for adjusted decimal group arguments."""

from __future__ import annotations

from decimal import Decimal

import pyarrow as pa
import pytest
from qengine import QueryError, Session

QUERY = """
    SELECT k, SUM(amount * (1 - rate)) AS net, SUM(amount * (1 - rate) * (1 + tax)) AS gross,
        AVG(amount * (2 + rate)) AS other, COUNT(*) AS n
    FROM t WHERE flag > 0 GROUP BY k
"""


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("fraction", [0, 2, 9, 10])
def test_adjusted_product_uses_only_selected_positions(nullable: bool, fraction: int) -> None:
    index = range(537)
    field = pa.decimal128(15, 2)
    table = pa.table(
        {
            "k": ["a" if i % 3 else "b" for i in index],
            "amount": pa.array([None if nullable and i % 5 == 1 else i - 231 for i in index], field),
            "rate": pa.array([None if nullable and i % 7 == 1 else Decimal(i % 17).scaleb(-2) for i in index], field),
            "tax": pa.array([None if nullable and i % 11 == 3 else Decimal("-0.03") for i in index], field),
            "flag": [int(i % 10 < fraction) for i in index],
        }
    )
    with Session(batch_size=37, fuse_filtered_aggregate=False) as reference, Session(batch_size=37) as fast:
        for session in (reference, fast):
            session.createDataFrame(table).createOrReplaceTempView("t")
        frame = fast.sql(QUERY)
        assert frame.toArrow().equals(reference.sql(QUERY).toArrow())
        profile = frame.profile()
        selected = sum(table["flag"].to_pylist())
        assert profile["adjustedProductRows"] == 3 * selected
        assert profile["reusedDecimalRows"] == selected
        assert profile["currentMemoryBytes"] == 0


@pytest.mark.parametrize("fused", [True, False])
def test_product_overflow_and_null_order_on_dense_selection(fused: bool) -> None:
    maximum = 10**38 - 1
    sql = "SELECT k, SUM(amount * (1 - rate)) AS total FROM t WHERE flag > 0 GROUP BY k"
    with Session(batch_size=64, fuse_filtered_aggregate=fused) as session:
        for amount, rate in ((maximum, -1), (None, -maximum)):
            data = pa.table(
                {
                    "k": ["x"] * 64,
                    "amount": pa.array([amount if i == 31 else 1 for i in range(64)], pa.decimal128(38, 0)),
                    "rate": pa.array([rate if i == 31 else 0 for i in range(64)], pa.decimal128(38, 0)),
                    "flag": [int(i != 31) for i in range(64)],
                }
            )
            session.createDataFrame(data).createOrReplaceTempView("t")
            assert session.sql(sql).collect() == [{"k": "x", "total": Decimal(63)}]
            with pytest.raises(QueryError, match="exceeds decimal"):
                session.sql(sql.replace("> 0", ">= 0")).collect()
            assert session.sql(sql).profile()["currentMemoryBytes"] == 0


def test_wide_product_and_scale_reduction_match_unfused_arithmetic() -> None:
    sql = "SELECT k, SUM(amount * (2 + rate)) AS total FROM t WHERE flag > 0 GROUP BY k"
    for scale in (0, 9):
        field = pa.decimal128(38, scale)
        data = pa.table(
            {
                "k": ["x", "y"],
                "amount": pa.array([10**21, 1], field),
                "rate": pa.array([0, 10**21], field),
                "flag": [1, 1],
            }
        )
        with Session(fuse_filtered_aggregate=False) as reference, Session() as fast:
            for session in (reference, fast):
                session.createDataFrame(data).createOrReplaceTempView("t")
            frame = fast.sql(sql)
            assert frame.toArrow().equals(reference.sql(sql).toArrow())
            assert frame.profile()["adjustedProductRows"] == (2 if scale == 0 else 0)
