"""Bounded two-key decimal sums over generated Arrow batches."""

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F

_SQL = "SELECT a, b, SUM(v) AS total FROM events GROUP BY a, b"


@pytest.mark.parametrize("adaptive", [False, True])
@pytest.mark.parametrize("wide_a,wide_b", [(False, False), (False, True), (True, False), (True, True)])
def test_pair_sums_across_sliced_batches(tmp_path: Path, adaptive: bool, wide_a: bool, wide_b: bool) -> None:
    least = -(1 << (63 if wide_a else 31))
    greatest = (1 << (63 if wide_b else 31)) - 1
    a: list[int | None] = [None, least, *range(-8, 14)]
    b: list[int | None] = [None, greatest, *range(-4, 8)]
    keys = [(a[(i // 2) % len(a)], b[(i // 6) % len(b)]) for i in range(3079)]
    values = [None if x is None or i % 11 == 0 else Decimal(i - 1301).scaleb(-3) for i, (x, _) in enumerate(keys)]
    expected: dict[tuple[int | None, int | None], Decimal | None] = {}
    for key, value in zip(keys, values, strict=True):
        prior = expected.setdefault(key, None)
        if value is not None:
            expected[key] = value if prior is None else prior + value
    # Reverse the physical key positions and keep the SUM argument first.
    table = pa.table(
        {
            "v": pa.array(values, pa.decimal128(18, 3)),
            "unused": range(len(keys)),
            "b": pa.array([y for _, y in keys], pa.int64() if wide_b else pa.int32()),
            "a": pa.array([x for x, _ in keys], pa.int64() if wide_a else pa.int32()),
        }
    )
    with Session(
        spill_directory=tmp_path,
        max_state_rows=128,
        max_memory_bytes=4 << 20,
        batch_size=19,
        adaptive_aggregation=adaptive,
        reuse_worker=True,
    ) as session:
        events = session.createDataFrame(table.to_reader(max_chunksize=47))
        events.createOrReplaceTempView("events")
        for query in (session.sql(_SQL), events.groupBy("a", "b").agg(F.sum("v").alias("total"))):
            out = query.toArrow()
            assert out.schema.field("a").type == table.schema.field("a").type
            assert out.schema.field("b").type == table.schema.field("b").type
            assert out.schema.field("total").type == pa.decimal128(28, 3)
            assert out.num_rows == len(expected)
            assert {(r["a"], r["b"]): r["total"] for r in out.to_pylist()} == expected
            assert all(batch.num_rows <= 19 for batch in out.to_batches())
            profile = query.profile()
            assert profile["spillRuns"] > 8
            assert profile["orderedPairDecimalRows"] + profile["aggregateResidentRows"] == len(keys)
            assert (profile["aggregateResidentRows"] > 0) == adaptive
            assert profile["pairDecimalCombinedRows"] > 0
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_memory_limited_runs_and_early_close(tmp_path: Path) -> None:
    n = 30000
    data = pa.table({"a": range(n), "b": [None, -1] * (n // 2), "v": pa.array(range(n), pa.decimal128(16, 0))})
    with Session(
        spill_directory=tmp_path, max_memory_bytes=2 << 20, max_state_rows=100000, adaptive_aggregation=False
    ) as session:
        session.createDataFrame(data).createOrReplaceTempView("events")
        query = session.sql(_SQL)
        profile = query.profile()
        assert profile["orderedPairDecimalRows"] == n
        assert profile["pairDecimalCombinedRows"] == 0
        assert profile["spillRuns"] > 1 and 0 < profile["peakMemoryBytes"] <= 2 << 20
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        with query.iter_batches() as batches:
            first = next(batches)
        assert first.column("total").to_pylist() == list(range(first.num_rows))
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("disabled,rows,memory", [(True, 64, 4 << 20), (False, 63, 4 << 20), (False, 64, 512 << 10)])
def test_unsupported_limits_and_opt_out_use_general_sort(
    tmp_path: Path, disabled: bool, rows: int, memory: int
) -> None:
    with Session(
        spill_directory=tmp_path,
        batch_decimal_expressions=not disabled,
        max_memory_bytes=memory,
        max_state_rows=rows,
        adaptive_aggregation=False,
    ) as session:
        data = pa.table({"a": [2] * 256, "b": [None, 3] * 128, "v": pa.array([1] * 256, pa.decimal128(12, 1))})
        session.createDataFrame(data).createOrReplaceTempView("events")
        query = session.sql(_SQL)
        assert {r["b"]: r["total"] for r in query.collect()} == {None: 128, 3: 128}
        assert query.profile()["orderedPairDecimalRows"] == 0
    assert not list(tmp_path.iterdir())


def test_spill_quota_cleanup_and_worker_recovery(tmp_path: Path) -> None:
    with Session(
        spill_directory=tmp_path, max_state_rows=64, max_spill_bytes=4096, adaptive_aggregation=False, reuse_worker=True
    ) as session:
        table = pa.table({"a": range(2048), "b": range(2048), "v": pa.array(range(2048), pa.decimal128(14, 0))})
        session.createDataFrame(table).createOrReplaceTempView("events")
        with pytest.raises(QueryError, match="maxSpillBytes"):
            session.sql(_SQL).limit(1).collect()
        assert not list(tmp_path.iterdir())
        assert session.sql("SELECT 1 AS ok").collect() == [{"ok": 1}]
