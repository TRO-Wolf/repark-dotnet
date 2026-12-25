"""Resident grouping controls preserve nulls, admission order, duplicates and budgets."""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("narrow", [True, False])
@pytest.mark.parametrize("reverse", [True, False])
@pytest.mark.parametrize("clustered", [True, False])
def test_distinct_count_after_late_key_regression(narrow: bool, reverse: bool, clustered: bool) -> None:
    pairs: list[tuple[int | None, int | None]] = [(None, None), (None, 0)]
    pairs.extend((key, value) for key in range(400) for value in range(1 + key % 30))
    pairs.extend([(20, None), (None, None), (1, -2), (20, 1), (1, -2), (0, 3)] * 500)
    expected: defaultdict[int | None, set[int | None]] = defaultdict(set)
    for key, value in pairs:
        expected[key].add(value)
    fields = "v, k" if reverse else "k, v"
    with Session(batch_size=257, clustered_distinct_count=clustered) as s:
        data = pa.table(
            {
                "k": pa.array([key for key, _ in pairs], pa.int32() if narrow else pa.int64()),
                "v": [value for _, value in pairs],
            }
        )
        s.createDataFrame(data).createOrReplaceTempView("t")
        query = s.sql(f"SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT {fields} FROM t) AS d GROUP BY k")
        assert query.collect() == [{"k": k, "n": len(values)} for k, values in expected.items()]
        profile = query.profile()
        assert profile["currentMemoryBytes"] == 0
        assert profile["distinctCountUniqueRows"] == sum(map(len, expected.values()))
        assert profile["typedDistinctCountRows"] == len(pairs)


def test_distinct_count_duplicate_heavy_group_and_quota() -> None:
    with Session(max_state_rows=17) as s:
        s.createDataFrame({"k": [1] * 1700, "v": list(range(17)) * 100}).createOrReplaceTempView("t")
        sql = "SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT k, v FROM t) AS d GROUP BY k"
        assert s.sql(sql).collect() == [{"k": 1, "n": 17}]
        s.createDataFrame({"k": [1] * 18, "v": range(18)}).createOrReplaceTempView("t")
        with pytest.raises(QueryError, match="maxStateRows"):
            s.sql(sql).collect()


@pytest.mark.parametrize("enabled", [True, False])
def test_resident_short_string_group_cache(enabled: bool) -> None:
    keys = ["", None, "α", "longer-than-eight", "z"] * 200
    data = pa.table({"k": keys, "zone": ["x"] * len(keys), "v": pa.array([1] * len(keys), pa.decimal128(12, 2))})
    with Session(batch_size=200, compact_string_groups=enabled) as s:
        s.createDataFrame(data).createOrReplaceTempView("t")
        query = s.sql("SELECT k, zone, SUM(v) AS total, COUNT(*) AS n FROM t GROUP BY k, zone")
        assert query.collect() == [{"k": k, "zone": "x", "total": Decimal(200), "n": 200} for k in keys[:5]]
        assert (query.profile()["compactStringGroupHits"] > 0) is enabled


@pytest.mark.parametrize("budget", [40_000, 80_000])
def test_repeated_group_aliases_bound_arrow_output(budget: int) -> None:
    names = ", ".join(f"k{i}" for i in range(100))
    columns = ", ".join(f"a AS k{i}" for i in range(100))
    with Session(batch_size=100, max_memory_bytes=budget) as session:
        session.createDataFrame({"a": range(100), "b": range(100)}).createOrReplaceTempView("t")
        query = session.sql(
            f"SELECT {names}, COUNT(*) AS n FROM (SELECT {columns} FROM "
            f"(SELECT DISTINCT a, b FROM t) AS d) AS p GROUP BY {names}"
        )
        if budget == 40_000:
            with pytest.raises(QueryError, match="maxMemoryBytes"):
                query.collect()
            return
        with query.iter_batches() as stream:
            batches = list(stream)
        assert len(batches) > 1 and max(batch.nbytes for batch in batches) < budget
        assert pa.Table.from_batches(batches)["k99"].to_pylist() == list(range(100))
        assert query.profile()["currentMemoryBytes"] == 0


def test_decimal_string_group_batch_changes_share_exact_accumulators() -> None:
    maximum = 10**38 - 1
    # The first batch ends with a widened subtotal. The nullable second
    # batch must cancel it before the null-free fast path resumes.
    keys = ["a"] * 128 + [None, "longer-than-eight"] * 32
    values = [0] * 62 + [maximum, maximum, -maximum, -maximum, None] + [1] * 61 + [2] * 64
    data = pa.table({"k": keys, "v": pa.array(values, pa.decimal128(38, 0))})
    with Session(batch_size=64) as session:
        session.createDataFrame(data).createOrReplaceTempView("t")
        query = session.sql("SELECT k, SUM(v) AS s, AVG(v) AS a, COUNT(v) AS n, COUNT(*) AS m FROM t GROUP BY k")
        assert query.collect() == [
            {"k": "a", "s": Decimal(61), "a": Decimal("0.4803"), "n": 127, "m": 128},
            {"k": None, "s": Decimal(64), "a": Decimal(2), "n": 32, "m": 32},
            {"k": "longer-than-eight", "s": Decimal(64), "a": Decimal(2), "n": 32, "m": 32},
        ]
        assert query.profile()["currentMemoryBytes"] == 0


def test_distinct_pages_survive_late_disorder_and_promotion() -> None:
    pairs: list[tuple[int | None, int | None]] = [(k, k) for k in range(5000)]
    pairs += [(2047, v) for v in range(18)] + [(2048, None), (4096, 4096), (2048, None), (None, -1), (0, 0)]
    expected: defaultdict[int | None, set[int | None]] = defaultdict(set)
    for k, v in pairs:
        expected[k].add(v)
    with Session(batch_size=512, reuse_worker=True) as session:
        session.createDataFrame({"k": [k for k, _ in pairs], "v": [v for _, v in pairs]}).createOrReplaceTempView("t")
        query = session.sql("SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k")
        assert query.collect() == [{"k": k, "n": len(values)} for k, values in expected.items()]
        profile = query.profile()
        assert profile["distinctCountUniqueRows"] == sum(map(len, expected.values()))
        assert profile["currentMemoryBytes"] == profile["clusteredDistinctCountRows"] == 0


def test_distinct_promotion_charges_earlier_values_before_allocating() -> None:
    with Session(max_memory_bytes=2000, reuse_worker=True) as session:
        for length in (16, 17, 16):
            session.createDataFrame({"k": [1] * length, "v": range(length)}).createOrReplaceTempView("t")
            query = session.sql("SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k")
            if length == 17:
                with pytest.raises(QueryError, match="maxMemoryBytes"):
                    query.collect()
            else:
                assert query.collect() == [{"k": 1, "n": 16}]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("width", [32, 64])
def test_short_run_distinct_values_survive_revisit_and_quota(reverse: bool, width: int) -> None:
    low, high = -(2 ** (width - 1)), 2 ** (width - 1) - 1
    # Start with two null-free pages. The first key crosses the 16-value
    # promotion boundary only when revisited after a later disordered page.
    pairs: list[tuple[int, int | None]] = [(1, i) for i in range(14)] + [(1, low), (1, high)]
    pairs += [(2, i % 4) for i in range(16)] + [(1, low), (1, None), (2, None), (1, high), (1, None)]
    data = pa.table(
        {
            "k": pa.array([k for k, _ in pairs], pa.int64() if width == 32 else pa.int32()),
            "v": pa.array([v for _, v in pairs], pa.int32() if width == 32 else pa.int64()),
        }
    )
    fields = "v,k" if reverse else "k,v"
    query = f"SELECT k, COUNT(*) AS n FROM (SELECT DISTINCT {fields} FROM t) AS d GROUP BY k"
    with Session(batch_size=16, max_state_rows=22) as session:
        session.createDataFrame(data).createOrReplaceTempView("t")
        assert session.sql(query).collect() == [{"k": 1, "n": 17}, {"k": 2, "n": 5}]
        assert session.sql(query).profile()["distinctCountUniqueRows"] == 22
    with Session(batch_size=16, max_state_rows=15) as limited:
        limited.createDataFrame(data).createOrReplaceTempView("t")
        with pytest.raises(QueryError, match="maxStateRows"):
            limited.sql(query).collect()
        assert limited.sql("SELECT k FROM t LIMIT 1").collect() == [{"k": 1}]
