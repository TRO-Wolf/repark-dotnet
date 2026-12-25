"""Completed filtered decimal sums are reusable within one execution."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session


def _write(path: Path, multiplier: int = 1) -> None:
    amount = [Decimal("1.25"), None, Decimal("-0.50"), Decimal("6.25"), Decimal("4"), None, Decimal("100")]
    pq.write_table(
        pa.table(
            {
                "k": pa.array([1, 2, 1, None, 3, 2, 1], type=pa.int32()),
                "amount": pa.array(
                    [v * multiplier if v is not None else None for v in amount], type=pa.decimal128(38, 2)
                ),
                "keep": [1, 1, 1, 1, 1, 1, 0],
            }
        ),
        path,
        row_group_size=4,
    )


SUM = "SELECT k, sum(amount * 2) AS revenue FROM t WHERE keep > 0 GROUP BY k"


@pytest.mark.parametrize("batch", [2, 16])
@pytest.mark.parametrize("pages,filters", [(True, True), (False, True), (True, False)])
def test_completed_sum_preserves_schema_and_is_local_to_one_action(
    tmp_path: Path, batch: int, pages: bool, filters: bool
) -> None:
    path = tmp_path / "sums.parquet"
    _write(path)
    with Session(
        batch_size=batch,
        spill_directory=tmp_path,
        parquet_parallelism=2,
        reuse_parquet_pages=pages,
        reuse_parquet_filters=filters,
    ) as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        sums = session.sql(SUM)
        repeated = sums.unionAll(sums).unionAll(sums)
        for multiplier in (1, 3):
            if multiplier > 1:
                _write(path, multiplier)
            expected = sums.toArrow()
            assert pa.types.is_decimal128(expected.schema.field("revenue").type)
            assert dict(zip(expected.column(0).to_pylist(), expected.column(1).to_pylist(), strict=True)) == {
                None: Decimal("12.50") * multiplier,
                1: Decimal("1.50") * multiplier,
                2: None,
                3: Decimal("8.00") * multiplier,
            }
            assert repeated.toArrow().equals(pa.concat_tables([expected] * 3))
            profile = repeated.profile()
            assert profile["parquetAggregateReuseRows"] == (8 if pages and filters else 0)
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


@pytest.mark.parametrize(
    "other",
    [
        SUM.replace("* 2", "* 3"),
        SUM.replace("keep > 0", "keep >= 0"),
        SUM.replace("sum(", "max("),
    ],
)
def test_different_inputs_and_reductions_keep_separate_results(tmp_path: Path, other: str) -> None:
    path = tmp_path / "sums.parquet"
    _write(path)
    with Session(spill_directory=tmp_path) as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        left, right = session.sql(SUM), session.sql(other)
        repeated = left.unionAll(right).unionAll(left)
        assert repeated.collect() == left.collect() + right.collect() + left.collect()
        profile = repeated.profile()
        assert profile["parquetAggregateReuseRows"] == (4 if "keep >= 0" in other else 0)
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


def test_early_limit_cannot_publish_a_partial_sum(tmp_path: Path) -> None:
    path = tmp_path / "sums.parquet"
    _write(path)
    with Session(spill_directory=tmp_path, batch_size=2) as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        sums = session.sql(SUM)
        combined = sums.limit(1).unionAll(sums)
        expected = sums.collect()
        assert combined.collect() == expected[:1] + expected
        profile = combined.profile()
        assert profile["parquetAggregateReuseRows"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


@pytest.mark.parametrize("minimum", [3, 7])
def test_pruned_and_empty_scans_cannot_seed_replay(tmp_path: Path, minimum: int) -> None:
    path = tmp_path / "groups.parquet"
    pq.write_table(
        pa.table({"k": [0, 1] * 4, "keep": range(8), "amount": [Decimal("2.50")] * 8}),
        path,
        row_group_size=4,
    )
    with Session(spill_directory=tmp_path) as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        sums = session.sql(SUM.replace("keep > 0", f"keep > {minimum}"))
        combined = sums.unionAll(sums)
        expected = [] if minimum == 7 else [{"k": i, "revenue": Decimal("10")} for i in range(2)]
        assert combined.collect() == expected * 2
        profile = combined.profile()
        assert profile["parquetRowGroupsSkipped"] >= 2
        assert profile["parquetAggregateReuseRows"] == 0
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
