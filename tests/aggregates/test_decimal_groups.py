from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("wide", [False, True])
@pytest.mark.parametrize("workers", [1, 4])
def test_ordered_decimal_groups_late_disorder_and_parallel_merge(wide: bool, workers: int) -> None:
    maximum = int("9" * 38)
    keys = [i // 8 for i in range(8192)] + [3, None, 0, 3, None, 0, -1, -1]
    values = [maximum, maximum, -maximum, -maximum, 1, 0, 0, 0] * 1024 + [2, None, 1, 3, None, None, -2, None]
    data = pa.table(
        {
            "k": pa.array(keys, pa.int64() if wide else pa.int32()),
            "v": pa.array(values, pa.decimal128(38, 0)),
        }
    )
    with Session(batch_size=8192, execution_parallelism=workers) as session:
        session.createDataFrame(data).createOrReplaceTempView("t")
        query = session.sql("SELECT k, SUM(v) AS total FROM t GROUP BY k")
        rows = query.collect()
        assert [row["k"] for row in rows] == [*range(1024), None, -1]
        expected = [Decimal(1)] * 1024
        expected[0], expected[3] = Decimal(2), Decimal(6)
        assert [row["total"] for row in rows] == [*expected, None, Decimal(-2)]
        profile = query.profile()
        assert profile["parallelAggregateRows"] == (8192 if workers > 1 else 0)
        assert profile["currentMemoryBytes"] == 0


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize("wide", [False, True])
def test_adjacent_dimension_runs_check_every_key_and_keep_decimal_precision(
    tmp_path: Path, spill: bool, wide: bool
) -> None:
    maximum = 10**38 - 1
    size = 2052
    data = pa.table(
        {
            "id": pa.array([7] * (size + 6) + [8, None, None], pa.int64() if wide else pa.int32()),
            "label": ["café"] * (size + 1) + ["cafe", "cafe", None, None, "café", "café", "a", "a"],
            "balance": pa.array([3] * size + [4, 4, 4, 4, 4, 3, 3, 3, 3], pa.decimal128(12, 2)),
            "amount": pa.array(
                [maximum, maximum, -maximum, -maximum] * (size // 4) + [3, 4, None, 5, None, 6, 7, None, None],
                pa.decimal128(38, 0),
            ),
        }
    )
    results = []
    for compact in (False, True):
        with Session(
            batch_size=2049,
            compact_string_groups=compact,
            spill_directory=tmp_path if spill else None,
        ) as session:
            session.createDataFrame(data).createOrReplaceTempView("t")
            query = session.sql("SELECT id, label, balance, SUM(amount) AS total FROM t GROUP BY id, label, balance")
            results.append(query.toArrow())
            profile = query.profile()
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert results[0].equals(results[1])
    assert results[1].column("total").to_pylist() == [6, 3, 4, 5, 7, None]


def test_decimal_groups_respect_memory_rows_and_final_precision() -> None:
    data = pa.table({"k": [0, 1], "v": pa.array([1, 2], pa.decimal128(18, 2))})
    for rows, memory in ((1, 4096), (2, 1)):
        with Session(max_state_rows=rows, max_memory_bytes=memory) as session:
            session.createDataFrame(data).createOrReplaceTempView("t")
            with pytest.raises(QueryError, match="Hash aggregate"):
                session.sql("SELECT k, SUM(v) AS total FROM t GROUP BY k").collect()
    with Session() as session:
        table = pa.table({"k": [0, 0], "v": pa.array([10**38 - 1, 1], pa.decimal128(38, 0))})
        session.createDataFrame(table).createOrReplaceTempView("t")
        with pytest.raises(QueryError, match="exceeds decimal"):
            session.sql("SELECT k, SUM(v) AS total FROM t GROUP BY k").collect()


@pytest.mark.parametrize("wide", [False, True])
@pytest.mark.parametrize("fn", ["MIN", "MAX"])
def test_grouped_decimal_extrema_keep_original_scale_and_order(wide: bool, fn: str) -> None:
    high = Decimal("9" * 34 + ".9999")
    low = high.copy_negate()
    data = pa.table(
        {
            "k": pa.array([1, 2, 3, 4, 3, None, 1, None, 1, 2, 5], pa.int64() if wide else pa.int32()),
            "v": pa.array([low, high, None, None, high, None, high, low, None, low, None], pa.decimal128(38, 4)),
        }
    )
    for enabled in (True, False):
        with Session(batch_size=3, batch_decimal_expressions=enabled) as session:
            session.createDataFrame(data).createOrReplaceTempView("t")
            query = session.sql(f"SELECT k, {fn}(v) AS v FROM t GROUP BY k")
            result = query.toArrow()
            assert result.schema.types == data.schema.types
            assert result["k"].to_pylist() == [1, 2, 3, 4, None, 5]
            extreme = low if fn == "MIN" else high
            assert result["v"].to_pylist() == [extreme, extreme, high, None, low, None]
            assert query.profile()["currentMemoryBytes"] == 0


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("counts_first", [False, True])
def test_decimal_sum_count_share_only_the_same_validity(workers: int, counts_first: bool) -> None:
    maximum = 10**38 - 1
    keys = [i // 8 for i in range(8192)] + [None, 1, 1, None, 2, -1]
    values = [maximum, maximum, -maximum, -maximum, 1, 0, 0, 0] * 1024 + [None, -2, None, None, 4, None]
    data = pa.table(
        {"k": pa.array(keys, pa.int32()), "v": pa.array(values, pa.decimal128(38, 0)), "other": [1] * len(keys)}
    )
    metrics = ["SUM(v) AS total", "COUNT(v) AS n"]
    if counts_first:
        metrics.reverse()
    with Session(batch_size=8192, execution_parallelism=workers, reuse_worker=True) as session:
        session.createDataFrame(data).createOrReplaceTempView("t")
        query = session.sql(f"SELECT k, {', '.join(metrics)} FROM t GROUP BY k")
        result = query.toArrow()
        assert result.column_names == (["k", "n", "total"] if counts_first else ["k", "total", "n"])
        assert result["k"].to_pylist() == [*range(1024), None, -1]
        assert result["n"].to_pylist() == [8, 9, 9, *([8] * 1021), 0, 0]
        assert result["total"].to_pylist() == [Decimal(1), Decimal(-1), Decimal(5), *([Decimal(1)] * 1021), None, None]
        profile = query.profile()
        assert profile["currentMemoryBytes"] == 0
        assert profile["parallelAggregateRows"] == (8192 if workers > 1 else 0)
        for other in ("COUNT(other)", "COUNT(*)"):
            different = session.sql(f"SELECT k, SUM(v) AS total, {other} AS n FROM t GROUP BY k")
            assert different.collect()[-2:] == [{"k": None, "total": None, "n": 2}, {"k": -1, "total": None, "n": 1}]


def test_decimal_sum_count_enforces_state_and_precision_limits() -> None:
    data = pa.table({"k": [1, 1, 2], "v": pa.array([10**38 - 1, 1, None], pa.decimal128(38, 0))})
    for budget, rows, error in ((1, 5, "maxMemoryBytes"), (4096, 1, "maxStateRows"), (4096, 5, "exceeds decimal")):
        with Session(max_state_rows=rows, max_memory_bytes=budget, reuse_worker=True) as session:
            session.createDataFrame(data).createOrReplaceTempView("t")
            with pytest.raises(QueryError, match=error):
                session.sql("SELECT k, SUM(v) AS total, COUNT(v) AS n FROM t GROUP BY k").collect()
            assert session.sql("SELECT k FROM t LIMIT 1").collect() == [{"k": 1}]


@pytest.mark.parametrize("mode", ["typed", "generic", "spill"])
def test_integer_pair_decimal_dispatch_and_fallback(mode: str, tmp_path: Path) -> None:
    data = pa.table(
        {
            "i": pa.array([None, 2, 0, 2, None], pa.int32()),
            "j": pa.array([0, None, 0, None, 0], pa.int64()),
            "v": pa.array([1, -3, None, 7, 1], pa.decimal128(18, 2)),
        }
    )
    with Session(
        batch_size=2,
        batch_decimal_expressions=mode != "generic",
        spill_directory=tmp_path if mode == "spill" else None,
    ) as session:
        session.createDataFrame(data).createOrReplaceTempView("t")
        query = session.sql("SELECT i, j, SUM(v) AS total FROM t GROUP BY i, j")
        result = query.toArrow()
        assert result.schema.types == [pa.int32(), pa.int64(), pa.decimal128(28, 2)]
        assert result.to_pylist() == [
            {"i": None, "j": 0, "total": Decimal("2.00")},
            {"i": 2, "j": None, "total": Decimal("4.00")},
            {"i": 0, "j": 0, "total": None},
        ]
        profile = query.profile()
        assert profile["pairDecimalGroupRows"] == (5 if mode == "typed" else 0)
        assert profile["currentMemoryBytes"] == 0
        mixed = session.sql("SELECT i, j, SUM(v) AS total, COUNT(*) AS n FROM t GROUP BY i, j")
        assert mixed.profile()["pairDecimalGroupRows"] == 0
        assert mixed.toArrow().drop(["n"]).equals(result)


@pytest.mark.parametrize("pair", [False, True])
def test_group_pages_late_disorder_and_partial_output_match_general_path(pair: bool) -> None:
    maximum = 10**38 - 1
    keys: list[int | None] = []
    values: list[int | None] = []
    for key in range(2051):
        length = (4, 7, 31, 32, 33)[key % 5]
        keys.extend([key] * length)
        values.extend([maximum, maximum, -maximum, -maximum] + [1] * (length - 4))
    # Revisit both sides of page boundaries after switching to hashed lookup.
    keys.extend([2048, 511, 512, 1023, 1024, 2047, 0, None, None, -1])
    values.extend([2, -1, 3, 4, None, 6, -5, None, None, -7])
    table = pa.table(
        {
            "i": pa.array(keys, pa.int32()),
            "j": pa.array([None if k is None else 2**40 - k for k in keys], pa.int64()),
            "v": pa.array(values, pa.decimal128(38, 0)),
        }
    )
    group_by = "i, j" if pair else "i"
    results = []
    for enabled in (False, True):
        with Session(batch_size=733, execution_parallelism=1, batch_decimal_expressions=enabled) as session:
            session.createDataFrame(table).createOrReplaceTempView("t")
            query = session.sql(f"SELECT {group_by}, SUM(v) AS total FROM t GROUP BY {group_by}")
            results.append(query.toArrow())
            profile = query.profile()
            assert profile["currentMemoryBytes"] == 0
            assert profile["pairDecimalGroupRows"] == (len(keys) if pair and enabled else 0)
    assert results[1].equals(results[0])
    assert results[1]["i"].to_pylist() == [*range(2051), None, -1]
    assert results[1]["total"].to_pylist()[-2:] == [None, Decimal("-7")]


@pytest.mark.parametrize("pair", [False, True])
def test_null_before_hash_promotion_and_full_width_keys(pair: bool) -> None:
    low, high = -(2**63), 2**63 - 1
    values = pa.table(
        {
            "i": pa.array([None, 0, high, low, None, 0, None, 0, low, high], pa.int64()),
            "j": pa.array([None, None, low, high, 0, 0, None, None, high, low], pa.int64()),
            "v": pa.array(range(10), pa.decimal128(18, 0)),
        }
    )
    groups = "i, j" if pair else "i"
    with Session(batch_size=3) as session:
        session.createDataFrame(values).createOrReplaceTempView("keys_view")
        result = session.sql(f"SELECT {groups}, SUM(v) AS n FROM keys_view GROUP BY {groups}").toArrow()
        assert result["i"].to_pylist() == [None, 0, high, low] + ([None, 0] if pair else [])
        if pair:
            assert result["j"].to_pylist() == [None, None, low, high, 0, 0]
        assert result["n"].to_pylist() == ([6, 8, 11, 11, 4, 5] if pair else [10, 13, 11, 11])


@pytest.mark.parametrize("wide", [False, True])
def test_decimal_sum_count_can_switch_reducers_between_batches(wide: bool) -> None:
    maximum = 10**38 - 1
    # Each group exceeds signed 128-bit range before the second batch cancels it.
    cycle = [-(2**63) if wide else -(2**31), 4, 2, -1]
    keys = cycle * 1024 + [k for k in reversed(cycle) for _ in range(1024)] + [4, None, 2]
    values = [maximum] * 4096 + [-maximum] * 4096 + [None, None, 1]
    data = pa.table(
        {"k": pa.array(keys, pa.int64() if wide else pa.int32()), "v": pa.array(values, pa.decimal128(38, 0))}
    )
    with Session(batch_size=4096, execution_parallelism=4, reuse_worker=True) as session:
        session.createDataFrame(data.to_reader(max_chunksize=4096)).createOrReplaceTempView("t")
        query = session.sql("SELECT k, COUNT(v) AS n, SUM(v) AS total FROM t GROUP BY k")
        result = query.toArrow()
        assert result.schema.types == [data.schema.field("k").type, pa.int64(), pa.decimal128(38, 0)]
        assert result["k"].to_pylist() == [*cycle, None]
        assert result["n"].to_pylist() == [2048, 2048, 2049, 2048, 0]
        assert result["total"].to_pylist() == [Decimal(0), Decimal(0), Decimal(1), Decimal(0), None]
        profile = query.profile()
        assert profile["parallelAggregateRows"] == 4096
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
