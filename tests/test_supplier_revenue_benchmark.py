from decimal import Decimal

import pyarrow as pa
import pytest

from tools.benchmarks.supplier_revenue import verify


def test_supplier_revenue_checks_keys_and_exact_decimals_without_requiring_order() -> None:
    expected = {3: Decimal("98765432109876.5432"), 7: Decimal("0.0000")}
    table = pa.table(
        {
            "l_suppkey": [3, 7],
            "revenue": pa.array(list(expected.values()), pa.decimal128(20, 4)),
        }
    )
    verify(table.take([1, 0]), expected)
    for invalid in (
        table.slice(1),
        table.take([0, 0]),
        table.set_column(0, "l_suppkey", pa.array([3.0, 7.0])),
        table.set_column(1, "revenue", pa.array([1.0, 0.0])),
        table.set_column(1, "revenue", pa.array([Decimal("98765432109876.5431"), Decimal(0)])),
    ):
        with pytest.raises(ValueError):
            verify(invalid, expected)
