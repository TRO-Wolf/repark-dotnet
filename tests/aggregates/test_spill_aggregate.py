from __future__ import annotations

import math
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F

if TYPE_CHECKING:
    from repark_dotnet import DataFrame


def summarize(session: Session, table: pa.Table) -> DataFrame:
    frame = session.createDataFrame(table)
    return frame.groupBy("k", "region").agg(
        F.count().alias("n"),
        F.count("i").alias("known"),
        F.sum("i").alias("sum_i"),
        F.sum("v").alias("sum_v"),
        F.avg("v").alias("avg_v"),
        F.min("s").alias("min_s"),
        F.max("v").alias("max_v"),
        F.max("s").alias("max_s"),
    )


def normalized(row: dict[str, Any]) -> tuple[Any, ...]:
    # All NaNs belong to one SQL group and compare equal for expected-result checks.
    return tuple("NaN" if isinstance(v, float) and math.isnan(v) else v for v in row.values())


def test_spill_matches_hash_aggregate_under_skew_and_high_cardinality(tmp_path: Path) -> None:
    n = 1901
    data = pa.table(
        {
            "k": [
                None if i % 83 == 0 else math.nan if i % 29 == 0 else 0.0 if i % 3 else float(i % 211) for i in range(n)
            ],
            "region": [None if i % 17 == 0 else ["east", "west", "界"][i % 3] for i in range(n)],
            "i": pa.array([None if i % 7 == 0 else i - 100 for i in range(n)], type=pa.int32()),
            "v": [
                None if i % 19 == 0 else math.nan if i % 23 == 0 else [1e16, 1.0, -1e16, 3.0][i % 4] for i in range(n)
            ],
            "s": [None if i % 7 == 0 else str((i * 47) % 29) for i in range(n)],
            "unused": ["payload" * 80] * n,
        }
    )
    with Session() as session:
        expected = summarize(session, data).toArrow()
    with Session(batch_size=17, max_state_rows=23, max_memory_bytes=64 * 1024, spill_directory=tmp_path) as session:
        query = summarize(session, data)
        stats = query.profile()
        actual = query.toArrow()
        assert actual.schema == expected.schema
        assert len(actual) == len(expected) > 200
        assert {normalized(r) for r in actual.to_pylist()} == {normalized(r) for r in expected.to_pylist()}
        assert stats["spillRuns"] > 1
        assert 0 < stats["peakMemoryBytes"] <= 64 * 1024
        assert stats["currentMemoryBytes"] == stats["currentSpillBytes"] == 0
    assert not list(tmp_path.iterdir())


def test_single_hot_group_keeps_checked_and_floating_sum_order(tmp_path: Path) -> None:
    # Input spans many runs and has both a fully occupied binary merge level and a tail.
    triples = 29
    with Session(batch_size=5, max_state_rows=7, max_memory_bytes=32 * 1024, spill_directory=tmp_path) as session:
        data = session.createDataFrame(
            {
                "k": ["hot"] * (triples * 3),
                "v": [1e16, -1e16, 1.0] * triples,
                "i": [2**63 - 1, -(2**63 - 1), 0] * triples,
            }
        )
        result = data.groupBy("k").agg(F.sum("v").alias("v"), F.sum("i").alias("i"))
        assert result.collect() == [{"k": "hot", "v": 1.0, "i": 0}]
        assert result.profile()["spillRuns"] > 1

        fail = session.createDataFrame({"k": [1] * 30, "i": [0] * 27 + [2**63 - 1, 1, -1]})
        with pytest.raises(QueryError) as exc:
            fail.groupBy("k").agg(F.sum("i")).collect()
        assert exc.value.code == "numeric_overflow"
    assert not list(tmp_path.iterdir())


def test_spill_distinct_empty_nulls_and_small_input_fast_path(tmp_path: Path) -> None:
    with Session(max_state_rows=7, batch_size=4, max_memory_bytes=32 * 1024, spill_directory=tmp_path) as session:
        empty = session.createDataFrame(pa.table({"k": pa.array([], type=pa.int32())})).distinct()
        assert empty.toArrow().schema == pa.schema([("k", pa.int32())])
        assert empty.collect() == []
        small = session.createDataFrame({"k": [1, None, None]}).distinct()
        assert small.profile()["spillRuns"] == 0
        assert {r["k"] for r in small.collect()} == {1, None}
        distinct = session.createDataFrame({"k": [i % 31 for i in range(200)], "b": [None] * 200}).distinct()
        assert {tuple(r.values()) for r in distinct.collect()} == {(i, None) for i in range(31)}
        assert distinct.profile()["spillRuns"] > 1
    assert not list(tmp_path.iterdir())


def test_grouping_disk_limit_and_early_stop_cleanup(tmp_path: Path) -> None:
    with Session(max_state_rows=7, batch_size=5, spill_directory=tmp_path, max_spill_bytes=256) as session:
        query = session.createDataFrame({"k": list(range(200))}).groupBy("k").count()
        with pytest.raises(QueryError) as exc:
            query.collect()
        assert exc.value.code == "resource_limit"
        assert "maxSpillBytes" in str(exc.value)
    assert not list(tmp_path.iterdir())

    with Session(max_state_rows=11, batch_size=4, spill_directory=tmp_path) as session:
        query = session.createDataFrame({"k": list(range(411))}).distinct()
        with query.iter_batches() as stream:
            assert next(stream).num_rows > 0
        assert not list(tmp_path.iterdir())


def test_spilled_aggregate_skips_unused_wide_columns(tmp_path: Path) -> None:
    # The unrelated payload alone exceeds the memory budget. Only keys/metrics enter sort runs.
    with Session(max_state_rows=4, batch_size=2, max_memory_bytes=16 * 1024, spill_directory=tmp_path) as session:
        frame = session.createDataFrame({"junk": ["w" * 64000] * 32, "k": [i % 5 for i in range(32)]})
        result = frame.groupBy("k").count().collect()
        assert {r["k"]: r["count"] for r in result} == {0: 7, 1: 7, 2: 6, 3: 6, 4: 6}
