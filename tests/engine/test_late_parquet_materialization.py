"""Selective native payload reads and conservative footer predicate pushdown."""

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session


def test_late_control_requires_boolean() -> None:
    with pytest.raises(ValueError, match="late_parquet_materialization"):
        Session(late_parquet_materialization=1)  # type: ignore[arg-type]


@pytest.mark.parametrize("precision", [9, 18, 38])
def test_sparse_payload_preserves_decimal_physical_encodings(tmp_path: Path, precision: int) -> None:
    rows = 2048
    table = pa.table(
        {
            "k": [(i * 17) % rows for i in range(rows)],
            "amount": pa.array(
                [None if i % 7 == 0 else Decimal(i - 1000) / 100 for i in range(rows)], pa.decimal128(precision, 2)
            ),
            "label": [None if i % 5 == 0 else f"r{i}-π-世界" for i in range(rows)],
        }
    )
    path = tmp_path / "sparse.parquet"
    pq.write_table(table, path, row_group_size=513, store_decimal_as_integer=True)
    expected = table.select(["amount", "label"]).take(pa.array([i for i in range(rows) if i * 17 % rows < 8]))
    for enabled in (False, True):
        with Session(batch_size=67, late_parquet_materialization=enabled) as session:
            frame = session.read.parquet(path)
            query = frame.filter(frame["k"] < 8).select("amount", "label")
            assert query.toArrow().equals(expected)
            profile = query.profile()
            assert profile["parquetLatePredicateRows"] == (rows if enabled else 0)
            assert profile["parquetLateMaterializedValues"] == (16 if enabled else 0)
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


def test_total_unsupported_conjunct_keeps_necessary_footer_pushdown(tmp_path: Path) -> None:
    table = pa.table({"k": range(128), "amount": pa.array([Decimal("1.00")] * 128, pa.decimal128(9, 2))})
    path = tmp_path / "prune.parquet"
    pq.write_table(table, path, row_group_size=32)
    with Session() as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        query = session.sql("SELECT k FROM t WHERE k >= 100 AND amount > 0BD")
        assert query.collect() == [{"k": i} for i in range(100, 128)]
        profile = query.profile()
        assert profile["parquetRowGroupsSkipped"] == 3
        assert profile["parquetRowGroupsRead"] == 1
