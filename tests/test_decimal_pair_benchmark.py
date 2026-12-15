from decimal import Decimal

import pyarrow as pa
import pytest

from tools.benchmarks.decimal_pair_sum import verify


def test_isolated_pair_sum_oracle_checks_keys_and_exact_decimals() -> None:
    totals = {(1, 2): Decimal("9999999999999999.01"), (1, 3): Decimal("0.00")}
    table = pa.table(
        {
            "part": [1, 1],
            "supplier": [2, 3],
            "shipped": pa.array(list(totals.values()), pa.decimal128(25, 2)),
        }
    )
    verify(table.take([1, 0]), totals)
    for invalid in (
        table.slice(1),
        table.take([0, 0]),
        table.set_column(1, "supplier", pa.array([2, 4])),
        table.set_column(2, "shipped", pa.array([1.0, 0.0])),
        table.set_column(2, "shipped", pa.array([Decimal("9999999999999999.00"), Decimal("0.00")])),
    ):
        with pytest.raises(ValueError):
            verify(invalid, totals)
